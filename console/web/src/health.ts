// The cluster's health in words: one state for the top bar badge and a
// headline for the Overview, worst problem first.

import { toNumber } from "./format";
import { statusColour } from "./status";
import type { ClusterStatusResponse } from "./types";

export type HealthTone = "alive" | "suspect" | "dead";

export interface Health {
  tone: HealthTone;
  /** A word or two for the badge, e.g. "Healthy". */
  label: string;
  /** A sentence that says what is true of the data right now. */
  headline: string;
  colour: string;
}

function plural(n: number, one: string, many: string): string {
  return `${n.toLocaleString()} ${n === 1 ? one : many}`;
}

function make(tone: HealthTone, label: string, headline: string): Health {
  return { tone, label, headline, colour: statusColour(tone) };
}

/** Summarises the cluster's health, reporting the most serious problem. */
export function clusterHealth(c: ClusterStatusResponse, backendAvailable: boolean): Health {
  if (!backendAvailable) {
    return make("suspect", "Metadata unreachable", "The metadata service is unreachable.");
  }
  if (!c.raft?.leader_id) {
    return make("dead", "No leader", "The metadata cluster has no leader.");
  }
  const lost = toNumber(c.chunk_health?.lost);
  if (lost > 0) {
    return make("dead", "Data loss", `${plural(lost, "chunk has", "chunks have")} no live replica.`);
  }
  const nodes = c.storage_nodes;
  if (nodes.length === 0) {
    return make("suspect", "No storage nodes", "No storage nodes have joined yet.");
  }
  const under = toNumber(c.chunk_health?.under_replicated);
  if (under > 0) {
    return make(
      "suspect",
      "Re-replicating",
      `${plural(under, "chunk is", "chunks are")} below ${c.replication_factor} replicas.`,
    );
  }
  const down = nodes.filter((n) => n.status === "suspect" || n.status === "dead");
  if (down.length === 1) {
    return make("suspect", "Degraded", `${down[0].node_id} is not responding.`);
  }
  if (down.length > 1) {
    return make("suspect", "Degraded", `${plural(down.length, "storage node", "storage nodes")} are not responding.`);
  }
  const healthy = toNumber(c.chunk_health?.healthy);
  if (healthy === 0) {
    return make("alive", "Healthy", "The cluster is ready for files.");
  }
  return make("alive", "Healthy", `Every chunk has ${c.replication_factor} replicas.`);
}
