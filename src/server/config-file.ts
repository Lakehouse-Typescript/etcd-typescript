import { readFile } from "node:fs/promises";
import { parse } from "yaml";

export type OptionTypes = Readonly<Record<string, { type: "string" | "boolean" }>>;

export function booleanValue(value: string): boolean {
  if (/^(?:1|t|T|true|TRUE|True)$/.test(value)) return true;
  if (/^(?:0|f|F|false|FALSE|False)$/.test(value)) return false;
  throw new Error("Invalid boolean value: " + value);
}

function optionArgument(name: string, value: unknown, types: OptionTypes): string[] {
  const option = Object.hasOwn(types, name) ? types[name] : undefined;
  if (!option || ["config-file", "help", "version"].includes(name)) throw new Error("Unsupported configuration option: " + name);
  if (option.type === "boolean") {
    const enabled = typeof value === "boolean" ? value : booleanValue(String(value));
    return ["--" + (enabled ? "" : "no-") + name];
  }
  if (Array.isArray(value)) {
    if (value.some((part) => typeof part !== "string")) throw new Error("Invalid configuration option: " + name);
    return ["--" + name + "=" + value.join(",")];
  }
  if (!["string", "number", "boolean"].includes(typeof value)) throw new Error("Invalid configuration option: " + name);
  return ["--" + name + "=" + String(value)];
}

const clientSecurity: Record<string, string> = {
  "cert-file": "cert-file", "key-file": "key-file", "client-cert-file": "client-cert-file", "client-key-file": "client-key-file",
  "client-cert-auth": "client-cert-auth", "trusted-ca-file": "trusted-ca-file", "auto-tls": "auto-tls",
  "allowed-cn": "client-cert-allowed-cn", "allowed-hostname": "client-cert-allowed-hostname",
};
const peerSecurity: Record<string, string> = {
  "cert-file": "peer-cert-file", "key-file": "peer-key-file", "client-cert-file": "peer-client-cert-file",
  "client-key-file": "peer-client-key-file", "client-cert-auth": "peer-client-cert-auth", "trusted-ca-file": "peer-trusted-ca-file",
  "auto-tls": "peer-auto-tls", "allowed-cn": "peer-cert-allowed-cn", "allowed-hostname": "peer-cert-allowed-hostname",
  "skip-client-san-verification": "peer-skip-client-san-verification",
};

const durationOptions = new Set([
  "backend-batch-interval", "corrupt-check-time", "compact-hash-check-time", "watch-progress-notify-interval",
  "grpc-keepalive-interval", "grpc-keepalive-timeout",
  "grpc-keepalive-min-time",
  "downgrade-check-time",
  "raft-read-timeout", "raft-write-timeout",
  "compaction-sleep-interval",
  "warning-apply-duration", "warning-unary-request-duration",
]);

function isMapping(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export async function configFileArguments(path: string, types: OptionTypes): Promise<string[]> {
  const config: unknown = parse(await readFile(path, "utf8"), { intAsBigInt: true });
  if (!isMapping(config)) throw new Error("The server configuration must be a mapping");
  const args: string[] = [];
  for (const [name, value] of Object.entries(config)) {
    if (value === null || value === undefined || value === "") continue;
    if (name === "discovery-fallback" && (value === "exit" || value === "proxy") ||
      name === "discovery-proxy" ||
      ["proxy-failure-wait", "proxy-refresh-interval", "proxy-dial-timeout", "proxy-write-timeout", "proxy-read-timeout"].includes(name) &&
        (config.proxy === undefined || config.proxy === "off")) continue;
    if (durationOptions.has(name) && typeof value === "bigint") {
      if (value < -(1n << 63n) || value >= 1n << 63n) throw new Error("Invalid configuration duration: " + name);
      args.push(...optionArgument(name, value.toString() + "ns", types));
    } else if (name === "client-transport-security" || name === "peer-transport-security") {
      if (!isMapping(value)) throw new Error("Invalid configuration option: " + name);
      const mapping = name === "client-transport-security" ? clientSecurity : peerSecurity;
      for (const [field, setting] of Object.entries(value)) {
        if (setting === null || setting === undefined || setting === "" || Array.isArray(setting) && !setting.length) continue;
        const flag = mapping[field];
        if (!flag) throw new Error("Unsupported configuration option: " + name + "." + field);
        args.push(...optionArgument(flag, setting, types));
      }
    } else if (name === "socket-options") {
      if (!isMapping(value)) throw new Error("Invalid configuration option: " + name);
      for (const [field, setting] of Object.entries(value)) {
        if (field !== "reuse-port" && field !== "reuse-address") throw new Error("Unsupported configuration option: " + name + "." + field);
        args.push(...optionArgument("socket-" + field, setting, types));
      }
    } else if (name === "log-level" && (value === "info" || value === "debug")) {
      if (value === "debug") args.push("--debug");
    } else if (name === "logger" && value === "zap" || name === "log-format" && value === "json" ||
      name === "log-outputs" && Array.isArray(value) && value.length === 1 && value[0] === "stderr" ||
      name === "tls-min-version" && value === "TLS1.2" || name === "tls-max-version" && value === "TLS1.3" ||
      name === "proxy" && value === "off" || ["force-new-cluster", "unsafe-no-fsync"].includes(name) && value === false) {
      continue;
    } else {
      args.push(...optionArgument(name, typeof value === "bigint" ? value.toString() : value, types));
    }
  }
  return args;
}

export function environmentArguments(types: OptionTypes, explicit: ReadonlySet<string>, env: NodeJS.ProcessEnv): string[] {
  const args: string[] = [];
  for (const name of Object.keys(types)) {
    if (["config-file", "help", "version"].includes(name)) continue;
    const key = "ETCD_" + name.toUpperCase().replace(/-/g, "_");
    const value = env[key];
    if (value === undefined || value === "") continue;
    if (explicit.has(name)) throw new Error("Conflicting environment variable: " + key);
    args.push(...optionArgument(name, value, types));
  }
  return args;
}
