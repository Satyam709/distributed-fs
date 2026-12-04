import { describe, expect, it } from "vitest";
import { initialState, reduce, RECENT_EVENTS_CAP, type ClusterState } from "./store";
import type {
  ClusterEvent,
  ClusterStatusResponse,
  RepairJobInfo,
  Snapshot,
  StorageNodeStatus,
} from "./types";

function node(id: string, status: string): StorageNodeStatus {
  return {
    node_id: id,
    address: `${id}:9000`,
    status,
    free_space: "1000",
    chunk_count: "3",
    location: null,
    last_heartbeat_unix_ms: "0",
  };
}

function cluster(over: Partial<ClusterStatusResponse> = {}): ClusterStatusResponse {
  return {
    raft: { leader_id: "m1", term: "2", commit_index: "10", applied_index: "10" },
    metadata_nodes: [
      { node_id: "m1", raft_addr: "", grpc_addr: "", leader: true, suffrage: "Voter", location: null },
      { node_id: "m2", raft_addr: "", grpc_addr: "", leader: false, suffrage: "Voter", location: null },
    ],
    storage_nodes: [node("s1", "alive"), node("s2", "alive")],
    chunk_health: { healthy: "5", under_replicated: "0", lost: "0", allocated: "1", deleting: "0" },
    replication_factor: 3,
    min_write_replicas: 2,
    generated_at_unix_ms: "1700000000000",
    ...over,
  };
}

function job(id: string, status: string): RepairJobInfo {
  return {
    job_id: id,
    chunk_id: "c1",
    source_node_id: "s1",
    target_node_id: "s2",
    status,
    attempts: "1",
    error: "",
    created_at_unix_ms: "1",
    updated_at_unix_ms: "1",
  };
}

/** A snapshot frame; backend_available defaults to true. */
function frame(cluster: ClusterStatusResponse | null, repairs: RepairJobInfo[], backend_available = true): Snapshot {
  return { cluster, repairs, backend_available };
}

function withSnapshot(snapshot: Snapshot): ClusterState {
  return reduce(initialState, { type: "snapshot", snapshot });
}

const at = 1700000001000;

describe("reduce", () => {
  it("snapshot replaces state", () => {
    const first = withSnapshot(frame(cluster(), [job("j1", "done")]));
    const ev: ClusterEvent = { type: "node_added", at_unix_ms: at, data: { node_id: "s3" } };
    const withEvent = reduce(first, ev);

    const next = cluster({ storage_nodes: [node("s9", "dead")] });
    const got = reduce(withEvent, { type: "snapshot", snapshot: frame(next, []) });

    expect(got.cluster).toEqual(next);
    expect(got.repairs).toEqual([]);
    // The event log is not part of a snapshot; it survives a reconnect.
    expect(got.recentEvents).toEqual([ev]);
  });

  it("snapshot with a null cluster keeps the state empty", () => {
    const got = withSnapshot(frame(null, []));
    expect(got.cluster).toBeNull();
    expect(got.repairs).toEqual([]);
  });

  it("cluster installs a fetched cluster status", () => {
    const empty = withSnapshot(frame(null, [job("j1", "done")]));
    const c = cluster();
    const got = reduce(empty, { type: "cluster", cluster: c });
    expect(got.cluster).toEqual(c);
    expect(got.repairs).toEqual([job("j1", "done")]);
    expect(got.recentEvents).toEqual([]);
  });

  it("node_status_changed updates one node", () => {
    const s = withSnapshot(frame(cluster(), []));
    const got = reduce(s, {
      type: "node_status_changed",
      at_unix_ms: at,
      data: { node_id: "s2", from: "alive", to: "suspect" },
    });
    expect(got.cluster?.storage_nodes.map((n) => [n.node_id, n.status])).toEqual([
      ["s1", "alive"],
      ["s2", "suspect"],
    ]);
    // Pure: the input state is untouched.
    expect(s.cluster?.storage_nodes[1].status).toBe("alive");
  });

  it("node_removed drops the node", () => {
    const s = withSnapshot(frame(cluster(), []));
    const got = reduce(s, { type: "node_removed", at_unix_ms: at, data: { node_id: "s1" } });
    expect(got.cluster?.storage_nodes.map((n) => n.node_id)).toEqual(["s2"]);
  });

  it("leader_changed sets leader and term", () => {
    const s = withSnapshot(frame(cluster(), []));
    const got = reduce(s, {
      type: "leader_changed",
      at_unix_ms: at,
      data: { from: "m1", to: "m2", term: 3 },
    });
    expect(got.cluster?.raft?.leader_id).toBe("m2");
    expect(got.cluster?.raft?.term).toBe("3");
    expect(got.cluster?.metadata_nodes.map((m) => [m.node_id, m.leader])).toEqual([
      ["m1", false],
      ["m2", true],
    ]);
    expect(s.cluster?.raft?.leader_id).toBe("m1");
  });

  it("repair events upsert by job_id", () => {
    const s = withSnapshot(frame(cluster(), [job("j1", "in-progress")]));
    const data = { job_id: "j2", chunk_id: "c7", source_node_id: "s1", target_node_id: "s2" };

    const started = reduce(s, { type: "repair_started", at_unix_ms: at, data });
    expect(started.repairs.map((j) => [j.job_id, j.status])).toEqual([
      ["j2", "in-progress"],
      ["j1", "in-progress"],
    ]);
    expect(started.repairs[0]).toMatchObject({
      chunk_id: "c7",
      created_at_unix_ms: String(at),
      updated_at_unix_ms: String(at),
    });

    const finished = reduce(started, {
      type: "repair_finished",
      at_unix_ms: at + 5,
      data: { ...data, status: "done" },
    });
    expect(finished.repairs.map((j) => [j.job_id, j.status])).toEqual([
      ["j2", "done"],
      ["j1", "in-progress"],
    ]);
    expect(finished.repairs[0].created_at_unix_ms).toBe(String(at));
    expect(finished.repairs[0].updated_at_unix_ms).toBe(String(at + 5));

    const j1Abandoned = reduce(finished, {
      type: "repair_finished",
      at_unix_ms: at + 9,
      data: { job_id: "j1", chunk_id: "c1", source_node_id: "s1", target_node_id: "s2", status: "abandoned" },
    });
    expect(j1Abandoned.repairs.map((j) => [j.job_id, j.status])).toEqual([
      ["j2", "done"],
      ["j1", "abandoned"],
    ]);
  });

  it("health_changed replaces the counts", () => {
    const s = withSnapshot(frame(cluster(), []));
    const got = reduce(s, {
      type: "health_changed",
      at_unix_ms: at,
      data: { healthy: 4, under_replicated: 1, lost: 2 },
    });
    expect(got.cluster?.chunk_health).toEqual({
      healthy: "4",
      under_replicated: "1",
      lost: "2",
      allocated: "1",
      deleting: "0",
    });
  });

  it("backend events toggle backendAvailable", () => {
    const s = withSnapshot(frame(cluster(), []));
    expect(s.backendAvailable).toBe(true);
    const down = reduce(s, { type: "backend_unavailable", at_unix_ms: at, data: {} });
    expect(down.backendAvailable).toBe(false);
    expect(down.cluster).toEqual(s.cluster);
    const up = reduce(down, { type: "backend_recovered", at_unix_ms: at + 1, data: {} });
    expect(up.backendAvailable).toBe(true);
    expect(up.recentEvents.map((e) => e.type)).toEqual(["backend_unavailable", "backend_recovered"]);
  });

  it("a snapshot sets backendAvailable from backend_available", () => {
    // A reconnect after an outage misses backend_recovered (the hub sends
    // it once and replays nothing), and a reconnect during one keeps the
    // last good cluster: only the frame's flag tells them apart.
    const s = withSnapshot(frame(cluster(), []));
    const down = reduce(s, { type: "backend_unavailable", at_unix_ms: at, data: {} });

    const recovered = reduce(down, { type: "snapshot", snapshot: frame(cluster(), [], true) });
    expect(recovered.backendAvailable).toBe(true);

    const stillDown = reduce(s, { type: "snapshot", snapshot: frame(cluster(), [], false) });
    expect(stillDown.backendAvailable).toBe(false);
    expect(stillDown.cluster).toEqual(cluster());

    const neverUp = withSnapshot(frame(null, [], false));
    expect(neverUp.backendAvailable).toBe(false);
  });

  it("a cluster frame refreshes cluster and repairs without logging an event", () => {
    const s = withSnapshot(frame(cluster(), [job("j1", "in-progress")]));
    const logged = reduce(s, { type: "node_added", at_unix_ms: at, data: { node_id: "s3" } });

    const fresh = cluster({
      storage_nodes: [{ ...node("s1", "alive"), last_heartbeat_unix_ms: "1700000002000" }, node("s2", "alive")],
    });
    const got = reduce(logged, {
      type: "cluster",
      cluster: fresh,
      repairs: [job("j1", "pending")],
      backendAvailable: true,
    });
    expect(got.cluster?.storage_nodes[0].last_heartbeat_unix_ms).toBe("1700000002000");
    expect(got.repairs).toEqual([job("j1", "pending")]);
    expect(got.recentEvents).toBe(logged.recentEvents);
  });

  it("a cluster frame marks the backend available", () => {
    const s = withSnapshot(frame(cluster(), []));
    const down = reduce(s, { type: "backend_unavailable", at_unix_ms: at, data: {} });
    const got = reduce(down, { type: "cluster", cluster: cluster(), repairs: [], backendAvailable: true });
    expect(got.backendAvailable).toBe(true);
  });

  it("events before the first cluster are only logged", () => {
    const s = withSnapshot(frame(null, []));
    const got = reduce(s, {
      type: "node_status_changed",
      at_unix_ms: at,
      data: { node_id: "s1", from: "alive", to: "dead" },
    });
    expect(got.cluster).toBeNull();
    expect(got.recentEvents).toHaveLength(1);
  });

  it("recentEvents capped at 50", () => {
    expect(RECENT_EVENTS_CAP).toBe(50);
    let s = withSnapshot(frame(cluster(), []));
    for (let i = 0; i < 60; i++) {
      s = reduce(s, { type: "node_added", at_unix_ms: i, data: { node_id: `n${i}` } });
    }
    expect(s.recentEvents).toHaveLength(50);
    expect(s.recentEvents[0].at_unix_ms).toBe(10);
    expect(s.recentEvents[49].at_unix_ms).toBe(59);
  });
});
