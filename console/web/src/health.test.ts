import { describe, expect, it } from "vitest";
import { clusterHealth } from "./health";
import type { ClusterStatusResponse, StorageNodeStatus } from "./types";

function node(id: string, status: string): StorageNodeStatus {
  return { node_id: id, status, address: `${id}:4000` } as StorageNodeStatus;
}

function cluster(over: Partial<ClusterStatusResponse> = {}): ClusterStatusResponse {
  return {
    raft: { leader_id: "meta-1", term: "2", commit_index: "1", applied_index: "1" },
    metadata_nodes: [],
    storage_nodes: [node("s1", "alive"), node("s2", "alive"), node("s3", "alive")],
    chunk_health: { healthy: "12", under_replicated: "0", lost: "0", allocated: "0", deleting: "0" },
    replication_factor: 3,
    min_write_replicas: 2,
    generated_at_unix_ms: "0",
    ...over,
  } as ClusterStatusResponse;
}

const health = (c: ClusterStatusResponse, up = true) => clusterHealth(c, up);

describe("clusterHealth", () => {
  it("reports a healthy cluster", () => {
    expect(health(cluster())).toMatchObject({
      tone: "alive",
      label: "Healthy",
      headline: "Every chunk has 3 replicas.",
    });
  });

  it("reports an empty healthy cluster as ready", () => {
    const c = cluster({ chunk_health: null });
    expect(health(c)).toMatchObject({ tone: "alive", headline: "The cluster is ready for files." });
  });

  it("names a single node that stopped responding", () => {
    const c = cluster({ storage_nodes: [node("s1", "alive"), node("s2", "suspect")] });
    expect(health(c)).toMatchObject({ tone: "suspect", label: "Degraded", headline: "s2 is not responding." });
  });

  it("counts several nodes that stopped responding", () => {
    const c = cluster({ storage_nodes: [node("s1", "alive"), node("s2", "suspect"), node("s3", "dead")] });
    expect(health(c)).toMatchObject({ tone: "suspect", headline: "2 storage nodes are not responding." });
  });

  it("reports under-replicated chunks, singular and plural", () => {
    const one = cluster({
      chunk_health: { healthy: "5", under_replicated: "1", lost: "0", allocated: "0", deleting: "0" },
    });
    expect(health(one)).toMatchObject({ tone: "suspect", headline: "1 chunk is below 3 replicas." });
    const many = cluster({
      chunk_health: { healthy: "5", under_replicated: "4", lost: "0", allocated: "0", deleting: "0" },
    });
    expect(health(many).headline).toBe("4 chunks are below 3 replicas.");
  });

  it("puts lost data above every other problem but an unreachable backend", () => {
    const c = cluster({
      storage_nodes: [node("s1", "dead")],
      chunk_health: { healthy: "0", under_replicated: "3", lost: "2", allocated: "0", deleting: "0" },
    });
    expect(health(c)).toMatchObject({ tone: "dead", label: "Data loss", headline: "2 chunks have no live replica." });
    expect(health(c, false)).toMatchObject({ tone: "suspect", label: "Metadata unreachable" });
  });

  it("reports a missing leader", () => {
    expect(health(cluster({ raft: null }))).toMatchObject({ tone: "dead", label: "No leader" });
  });

  it("reports a cluster with no storage nodes", () => {
    expect(health(cluster({ storage_nodes: [] }))).toMatchObject({ label: "No storage nodes" });
  });
});
