import { EtcdServerError } from "../core/errors.js";
import { isIP } from "node:net";

export const featureDefaults = {
  CompactHashCheck: false,
  FastLeaseKeepAlive: true,
  InitialCorruptCheck: false,
  LeaseCheckpoint: false,
  LeaseCheckpointPersist: false,
  PriorityRequest: false,
  SetMemberLocalAddr: false,
  StopGRPCServiceOnDefrag: false,
  TxnModeWriteWithSharedBuffer: true,
};

/** The features of etcd 3.7 and whether they are on. */
export type FeatureGates = typeof featureDefaults;
/** Features to turn on or off. */
export type FeatureOverrides = Partial<FeatureGates>;
type Feature = keyof FeatureGates;

const beta = new Set<Feature>(["FastLeaseKeepAlive", "TxnModeWriteWithSharedBuffer"]);

export function featureGates(value: string): FeatureOverrides {
  const entries = new Map<string, boolean>();
  for (const part of value.split(",")) {
    if (!part.trim()) continue;
    const [name, raw, ...rest] = part.split("=");
    const key = name?.trim(), text = raw?.trim();
    if (!key || !text || rest.length || !/^(?:1|0|t|f|T|F|true|false|TRUE|FALSE|True|False)$/.test(text)) {
      throw new EtcdServerError("INVALID_OPTIONS", "Invalid feature gate");
    }
    if (key !== "AllAlpha" && key !== "AllBeta" && !Object.hasOwn(featureDefaults, key)) {
      throw new EtcdServerError("INVALID_OPTIONS", "Unrecognized feature gate: " + key);
    }
    entries.set(key, /^(?:1|t|T|true|TRUE|True)$/.test(text));
  }
  const result: FeatureOverrides = {};
  for (const key of Object.keys(featureDefaults) as Feature[]) {
    const group = beta.has(key) ? "AllBeta" : "AllAlpha";
    if (entries.has(group)) result[key] = entries.get(group)!;
    if (entries.has(key)) result[key] = entries.get(key)!;
  }
  return result;
}

export function resolveFeatures(overrides: FeatureOverrides = {}): FeatureGates {
  for (const [key, value] of Object.entries(overrides)) {
    if (!Object.hasOwn(featureDefaults, key) || typeof value !== "boolean") throw new EtcdServerError("INVALID_OPTIONS", "Invalid feature gate");
  }
  const gates = { ...featureDefaults, ...overrides };
  if (gates.LeaseCheckpointPersist && !gates.LeaseCheckpoint) {
    throw new EtcdServerError("INVALID_OPTIONS", "LeaseCheckpointPersist requires LeaseCheckpoint");
  }
  return gates;
}

export function memberLocalAddress(urls: readonly string[]): string | undefined {
  for (const address of urls) {
    const host = new URL(address).hostname.replace(/^\[|\]$/g, "");
    const version = isIP(host);
    if (version === 4 && !host.startsWith("127.") && host !== "0.0.0.0") return host;
    if (version === 6 && host !== "::" && host !== "::1") return host;
  }
  return undefined;
}
