import { describe, expect, it } from "vitest";
import type {
  ClusterStatusResponse,
  FileLayoutResponse,
  Location,
  MetadataPeer,
  RepairJobInfo,
  StorageNodeStatus,
} from "../types";
import { chainArcs, pins, repairArcs } from "./geo";

function loc(lat?: number, lon?: number): Location {
  return { zone: "z", region: "r", geo: lat === undefined || lon === undefined ? null : { lat, lon } };
}

function storage(id: string, location: Location | null, status = "alive"): StorageNodeStatus {
  return {
    node_id: id,
    address: `${id}:9000`,
    status,
    free_space: "0",
    chunk_count: "0",
    location,
    last_heartbeat_unix_ms: "0",
  };
}

function meta(id: string, location: Location | null, leader = false): MetadataPeer {
  return { node_id: id, raft_addr: "", grpc_addr: "", leader, suffrage: "Voter", location };
}

function cluster(s: StorageNodeStatus[], m: MetadataPeer[] = [], leaderId = ""): ClusterStatusResponse {
  return {
    raft: { leader_id: leaderId, term: "1", commit_index: "0", applied_index: "0" },
    metadata_nodes: m,
    storage_nodes: s,
    chunk_health: null,
    replication_factor: 3,
    min_write_replicas: 2,
    generated_at_unix_ms: "0",
  };
}

function layout(chains: string[][]): FileLayoutResponse {
  return {
    file: null,
    chunks: chains.map((ids, index) => ({
      chunk_id: `c${index}`,
      index,
      size: "1",
      status: "healthy",
      replicas: ids.map((id) => ({ node_id: id, address: "", node_status: "alive", location: null })),
    })),
  };
}

function job(id: string, status: string, from: string, to: string): RepairJobInfo {
  return {
    job_id: id,
    chunk_id: "c",
    source_node_id: from,
    target_node_id: to,
    status,
    attempts: "0",
    error: "",
    created_at_unix_ms: "0",
    updated_at_unix_ms: "0",
  };
}

describe("geo", () => {
  it("pins splits placed and unplaced", () => {
    const c = cluster(
      [storage("s1", loc(10, 20), "dead"), storage("s2", loc()), storage("s3", null)],
      [meta("m1", loc(-5, 30)), meta("m2", null)],
    );
    const got = pins(c);
    expect(got.placed).toEqual([
      { id: "s1", kind: "storage", status: "dead", leader: false, lon: 20, lat: 10 },
      { id: "m1", kind: "metadata", status: "metadata", leader: false, lon: 30, lat: -5 },
    ]);
    expect(got.unplaced).toEqual([
      { id: "s2", kind: "storage" },
      { id: "s3", kind: "storage" },
      { id: "m2", kind: "metadata" },
    ]);
  });

  it("pins marks the leader", () => {
    const c = cluster([], [meta("m1", loc(1, 1), true), meta("m2", loc(2, 2)), meta("m3", loc(3, 3))], "m3");
    const leaders = pins(c)
      .placed.filter((p) => p.leader)
      .map((p) => p.id)
      .sort();
    // The leader flag and raft.leader_id both count, so a stale flag in
    // one still shows the leader.
    expect(leaders).toEqual(["m1", "m3"]);
  });

  it("chainArcs follows replica order", () => {
    const c = cluster([storage("a", loc(0, 0)), storage("b", loc(10, 10)), storage("c", loc(20, 20))]);
    const l = layout([["a"], ["c", "a", "b"]]);
    expect(chainArcs(l, c, 1)).toEqual([
      [
        [20, 20],
        [0, 0],
      ],
      [
        [0, 0],
        [10, 10],
      ],
    ]);
    expect(chainArcs(l, c, 0)).toEqual([]);
    expect(chainArcs(l, c, 5)).toEqual([]);
  });

  it("chainArcs skips nodes without geo", () => {
    const c = cluster([storage("a", loc(0, 0)), storage("b", loc()), storage("c", loc(20, 20))]);
    // a→b and b→c both touch the unplaced b; "gone" is not in the cluster.
    expect(chainArcs(layout([["a", "b", "c", "gone"]]), c, 0)).toEqual([]);
    expect(chainArcs(layout([["b", "a", "c"]]), c, 0)).toEqual([
      [
        [0, 0],
        [20, 20],
      ],
    ]);
  });

  it("repairArcs only in-progress", () => {
    const c = cluster([storage("a", loc(0, 0)), storage("b", loc(10, 10)), storage("x", null)]);
    const jobs = [
      job("j1", "in-progress", "a", "b"),
      job("j2", "pending", "a", "b"),
      job("j3", "done", "a", "b"),
      job("j4", "in-progress", "a", "x"),
      job("j5", "in-progress", "missing", "b"),
    ];
    expect(repairArcs(jobs, c)).toEqual([{ jobId: "j1", from: [0, 0], to: [10, 10] }]);
  });
});
