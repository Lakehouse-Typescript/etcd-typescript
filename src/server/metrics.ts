import { Histogram } from "../core/metrics.js";
import type { EtcdState } from "../core/state.js";
import type { Raft } from "../raft/node.js";
import { getHeapSpaceStatistics } from "node:v8";

type GrpcType = "unary" | "server_stream" | "client_stream" | "bidi_stream";
interface GrpcSeries {
  service: string;
  method: string;
  type: GrpcType;
  started: number;
  received: number;
  sent: number;
  handled: Map<number, number>;
  handling?: Histogram;
}
export interface GrpcObservation {
  received(): void;
  sent(): void;
  finish(code: number): void;
}

const statusNames = [
  "OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded", "NotFound", "AlreadyExists",
  "PermissionDenied", "ResourceExhausted", "FailedPrecondition", "Aborted", "OutOfRange",
  "Unimplemented", "Internal", "Unavailable", "DataLoss", "Unauthenticated",
];
const processStart = Date.now() / 1000 - process.uptime();

function labels(values: Record<string, string>): string {
  const entries = Object.entries(values);
  return entries.length ? "{" + entries.map(([key, value]) => key + "=" + JSON.stringify(value)).join(",") + "}" : "";
}

function scalar(name: string, type: "counter" | "gauge", value: number | string): string {
  return "# TYPE " + name + " " + type + "\n" + name + " " + value + "\n";
}

function histogram(name: string, value: Histogram): string {
  let output = "# TYPE " + name + " histogram\n";
  for (const [index, bound] of value.bounds.entries()) {
    output += name + "_bucket" + labels({ le: String(bound) }) + " " + value.counts[index] + "\n";
  }
  return output + name + '_bucket{le="+Inf"} ' + value.count + "\n" +
    name + "_sum " + value.sum + "\n" + name + "_count " + value.count + "\n";
}

export class ServerMetrics {
  watchStreams = 0;
  watchers = 0;
  pendingEvents = 0;
  events = 0;
  healthSuccess = 0;
  healthFailures = 0;
  private readonly calls = new Map<string, GrpcSeries>();

  constructor(private readonly extensive = false) {}

  grpc(path: string, requestStream: boolean, responseStream: boolean): GrpcObservation {
    const [, service = "", method = ""] = path.split("/");
    const type: GrpcType = requestStream ? responseStream ? "bidi_stream" : "client_stream" : responseStream ? "server_stream" : "unary";
    const key = [service, method, type].join("/");
    let series = this.calls.get(key);
    if (!series) {
      series = { service, method, type, started: 0, received: 0, sent: 0, handled: new Map(),
        ...(this.extensive ? { handling: new Histogram([0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]) } : {}) };
      this.calls.set(key, series);
    }
    const current = series;
    const started = this.extensive ? performance.now() : 0;
    current.started++;
    let finished = false;
    return {
      received: () => { current.received++; },
      sent: () => { current.sent++; },
      finish: (code) => {
        if (finished) return;
        finished = true;
        const status = Number.isInteger(code) && code >= 0 && code < statusNames.length ? code : 2;
        current.handled.set(status, (current.handled.get(status) ?? 0) + 1);
        current.handling?.observe((performance.now() - started) / 1000);
      },
    };
  }

  render(state: EtcdState, raft?: Raft): string {
    const mvcc = state.mvcc, counts = mvcc.metrics, leases = state.leases.metrics;
    const counters: Array<[string, number]> = [
      ["etcd_mvcc_range_total", counts.ranges], ["etcd_mvcc_put_total", counts.puts],
      ["etcd_mvcc_delete_total", counts.deletes], ["etcd_mvcc_txn_total", counts.transactions],
      ["etcd_debugging_mvcc_events_total", this.events],
      ["etcd_debugging_lease_granted_total", leases.granted], ["etcd_debugging_lease_revoked_total", leases.revoked],
      ["etcd_debugging_lease_renewed_total", leases.renewed], ["etcd_server_health_success", this.healthSuccess],
      ["etcd_server_health_failures", this.healthFailures],
    ];
    const gauges: Array<[string, number | string]> = [
      ["etcd_debugging_mvcc_keys_total", mvcc.keyCount],
      ["etcd_debugging_mvcc_current_revision", mvcc.revision.toString()],
      ["etcd_debugging_mvcc_compact_revision", mvcc.compactRevision.toString()],
      ["etcd_debugging_mvcc_total_put_size_in_bytes", counts.putBytes],
      ["etcd_debugging_mvcc_watch_stream_total", this.watchStreams],
      ["etcd_debugging_mvcc_watcher_total", this.watchers],
      ["etcd_debugging_mvcc_slow_watcher_total", 0],
      ["etcd_debugging_mvcc_pending_events_total", this.pendingEvents],
    ];
    let output = counters.map(([name, value]) => scalar(name, "counter", value)).join("") +
      gauges.map(([name, value]) => scalar(name, "gauge", value)).join("") + histogram("etcd_debugging_lease_ttl_total", leases.ttl);
    if (raft) {
      const disk = raft.diskMetrics;
      output += histogram("etcd_disk_wal_fsync_duration_seconds", disk.walFsync) +
        histogram("etcd_disk_backend_commit_duration_seconds", disk.backendCommit) +
        scalar("etcd_server_leader_changes_seen_total", "counter", raft.metrics.leaderChanges) +
        scalar("etcd_server_proposals_failed_total", "counter", raft.metrics.proposalsFailed) +
        scalar("etcd_server_proposals_committed_total", "gauge", raft.commitIndex) +
        scalar("etcd_server_proposals_applied_total", "gauge", raft.appliedIndex) +
        scalar("etcd_server_has_leader", "gauge", raft.leaderId ? 1 : 0) +
        scalar("etcd_server_is_leader", "gauge", raft.isLeader ? 1 : 0);
    }
    const cpu = process.cpuUsage(), memory = process.memoryUsage();
    output += [
      ["process_cpu_user_seconds_total", cpu.user / 1e6], ["process_cpu_system_seconds_total", cpu.system / 1e6],
      ["process_cpu_seconds_total", (cpu.user + cpu.system) / 1e6],
    ].map(([name, value]) => scalar(String(name), "counter", value!)).join("");
    output += [
      ["process_start_time_seconds", processStart], ["process_resident_memory_bytes", memory.rss],
      ["nodejs_heap_size_total_bytes", memory.heapTotal], ["nodejs_heap_size_used_bytes", memory.heapUsed],
      ["nodejs_external_memory_bytes", memory.external],
    ].map(([name, value]) => scalar(String(name), "gauge", value!)).join("");
    output += '# TYPE nodejs_version_info gauge\nnodejs_version_info' + labels({ version: process.version }) + " 1\n";
    const spaces = getHeapSpaceStatistics();
    for (const [name, select] of [
      ["nodejs_heap_space_size_total_bytes", (space: ReturnType<typeof getHeapSpaceStatistics>[number]) => space.space_size],
      ["nodejs_heap_space_size_used_bytes", (space: ReturnType<typeof getHeapSpaceStatistics>[number]) => space.space_used_size],
      ["nodejs_heap_space_size_available_bytes", (space: ReturnType<typeof getHeapSpaceStatistics>[number]) => space.space_available_size],
    ] as const) {
      output += "# TYPE " + name + " gauge\n";
      for (const space of spaces) output += name + labels({ space: space.space_name }) + " " + select(space) + "\n";
    }
    for (const [name, field] of [
      ["grpc_server_started_total", "started"], ["grpc_server_msg_received_total", "received"],
      ["grpc_server_msg_sent_total", "sent"], ["grpc_server_handled_total", "handled"],
    ] as const) {
      let lines = "";
      for (const call of this.calls.values()) {
        const common = { grpc_method: call.method, grpc_service: call.service, grpc_type: call.type };
        if (field === "handled") {
          for (const [code, count] of call.handled) {
            lines += name + labels({ grpc_code: statusNames[code]!, ...common }) + " " + count + "\n";
          }
        } else if (call[field]) lines += name + labels(common) + " " + call[field] + "\n";
      }
      if (lines) output += "# TYPE " + name + " counter\n" + lines;
    }
    if (this.extensive && this.calls.size) {
      const name = "grpc_server_handling_seconds";
      output += "# TYPE " + name + " histogram\n";
      for (const call of this.calls.values()) {
        if (!call.handling) continue;
        const common = { grpc_type: call.type, grpc_service: call.service, grpc_method: call.method };
        for (const [index, bound] of call.handling.bounds.entries()) {
          output += name + "_bucket" + labels({ ...common, le: String(bound) }) + " " + call.handling.counts[index] + "\n";
        }
        output += name + "_bucket" + labels({ ...common, le: "+Inf" }) + " " + call.handling.count + "\n" +
          name + "_sum" + labels(common) + " " + call.handling.sum + "\n" +
          name + "_count" + labels(common) + " " + call.handling.count + "\n";
      }
    }
    return output;
  }
}
