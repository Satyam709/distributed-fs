// Live cluster state: a pure reducer over the /api/events stream and the
// hook that feeds it.

import { createContext, useContext, useEffect, useReducer } from "react";
import { checkSession, getCluster } from "./api";
import {
  EVENT_TYPES,
  type ClusterEvent,
  type ClusterStatusResponse,
  type RepairJobInfo,
  type Snapshot,
} from "./types";

/** How many events recentEvents keeps (the newest). */
export const RECENT_EVENTS_CAP = 50;

/** How many repair jobs the state keeps, newest first; the server's poll
 * fetches the same number. */
const REPAIRS_CAP = 200;

/** Delay before reopening an event stream the browser gave up on. */
const RECONNECT_DELAY_MS = 3000;

export interface ClusterState {
  /** null until the first snapshot or fetch carries a cluster status. */
  cluster: ClusterStatusResponse | null;
  /** Repair jobs, most recently started first. */
  repairs: RepairJobInfo[];
  /** The last RECENT_EVENTS_CAP events, oldest first. */
  recentEvents: ClusterEvent[];
  /** false between backend_unavailable and backend_recovered. */
  backendAvailable: boolean;
}

export type ClusterMessage =
  | { type: "snapshot"; snapshot: Snapshot }
  | {
      type: "cluster";
      cluster: ClusterStatusResponse;
      /** Set by a `cluster` frame; absent for a GET /api/cluster fetch. */
      repairs?: RepairJobInfo[];
      backendAvailable?: boolean;
    }
  | ClusterEvent;

export const initialState: ClusterState = {
  cluster: null,
  repairs: [],
  recentEvents: [],
  backendAvailable: true,
};

/**
 * Applies one message to the state. It is pure: the input is never
 * mutated.
 *
 * A snapshot replaces the cluster, the repair jobs and backendAvailable;
 * the event log is kept, so it survives the stream reconnecting. A cluster
 * message installs a status fetched from GET /api/cluster, or, from a
 * `cluster` frame, the whole polled state (cluster, repairs and backend
 * availability); it is not an event and is not logged. Every event is
 * appended to recentEvents; events that need a cluster status are only
 * logged until one arrives.
 */
export function reduce(state: ClusterState, msg: ClusterMessage): ClusterState {
  switch (msg.type) {
    case "snapshot":
      return {
        ...state,
        cluster: msg.snapshot.cluster,
        repairs: msg.snapshot.repairs,
        // The hub sends backend_recovered/backend_unavailable once and
        // replays nothing, so a reopened stream learns the state here.
        backendAvailable: msg.snapshot.backend_available,
      };
    case "cluster":
      return {
        ...state,
        cluster: msg.cluster,
        repairs: msg.repairs ?? state.repairs,
        backendAvailable: msg.backendAvailable ?? state.backendAvailable,
      };
    default: {
      const next = applyEvent(state, msg);
      return { ...next, recentEvents: [...state.recentEvents, msg].slice(-RECENT_EVENTS_CAP) };
    }
  }
}

function applyEvent(state: ClusterState, ev: ClusterEvent): ClusterState {
  const c = state.cluster;
  switch (ev.type) {
    case "node_added":
      // The event carries only the ID; useCluster refetches the cluster.
      return state;
    case "node_removed":
      return c
        ? { ...state, cluster: { ...c, storage_nodes: c.storage_nodes.filter((n) => n.node_id !== ev.data.node_id) } }
        : state;
    case "node_status_changed":
      return c
        ? {
            ...state,
            cluster: {
              ...c,
              storage_nodes: c.storage_nodes.map((n) =>
                n.node_id === ev.data.node_id ? { ...n, status: ev.data.to } : n,
              ),
            },
          }
        : state;
    case "leader_changed":
      return c
        ? {
            ...state,
            cluster: {
              ...c,
              raft: {
                commit_index: "0",
                applied_index: "0",
                ...c.raft,
                leader_id: ev.data.to,
                term: String(ev.data.term),
              },
              metadata_nodes: c.metadata_nodes.map((m) => ({ ...m, leader: m.node_id === ev.data.to })),
            },
          }
        : state;
    case "repair_started":
    case "repair_finished":
      return { ...state, repairs: upsertRepair(state.repairs, ev) };
    case "health_changed":
      return c
        ? {
            ...state,
            cluster: {
              ...c,
              chunk_health: {
                allocated: "0",
                deleting: "0",
                ...c.chunk_health,
                healthy: String(ev.data.healthy),
                under_replicated: String(ev.data.under_replicated),
                lost: String(ev.data.lost),
              },
            },
          }
        : state;
    case "backend_unavailable":
      return { ...state, backendAvailable: false };
    case "backend_recovered":
      return { ...state, backendAvailable: true };
  }
}

/** Updates the job in place, or adds it at the front. */
function upsertRepair(
  jobs: RepairJobInfo[],
  ev: Extract<ClusterEvent, { type: "repair_started" | "repair_finished" }>,
): RepairJobInfo[] {
  const status = ev.type === "repair_started" ? "in-progress" : ev.data.status;
  const at = String(ev.at_unix_ms);
  const fields = {
    chunk_id: ev.data.chunk_id,
    source_node_id: ev.data.source_node_id,
    target_node_id: ev.data.target_node_id,
    status,
    updated_at_unix_ms: at,
  };
  const i = jobs.findIndex((j) => j.job_id === ev.data.job_id);
  if (i >= 0) {
    return jobs.map((j, k) => (k === i ? { ...j, ...fields } : j));
  }
  const job: RepairJobInfo = {
    job_id: ev.data.job_id,
    attempts: "0",
    error: "",
    created_at_unix_ms: at,
    ...fields,
  };
  return [job, ...jobs].slice(0, REPAIRS_CAP);
}

/**
 * Subscribes to GET /api/events and returns the live cluster state. Call
 * it once, high in the tree, and share the result through ClusterContext.
 *
 * Each `cluster` frame (sent whenever a poll changes anything) installs the
 * full polled state. The cluster status is also fetched from GET
 * /api/cluster when the snapshot has none yet, when the backend recovers,
 * and when a node is added (the event carries no node details). If the browser gives up on the stream,
 * the session is checked (a 401 routes to /login) and the stream reopened.
 */
export function useCluster(): ClusterState {
  const [state, dispatch] = useReducer(reduce, initialState);

  useEffect(() => {
    let es: EventSource | null = null;
    let retry: ReturnType<typeof setTimeout> | undefined;
    let closed = false;

    const fetchCluster = () => {
      getCluster()
        .then((cluster) => {
          if (!closed) dispatch({ type: "cluster", cluster });
        })
        .catch(() => {
          // Unavailable now; backend_recovered triggers another fetch.
        });
    };

    const open = () => {
      es = new EventSource("/api/events");
      es.addEventListener("snapshot", (e) => {
        const snapshot = JSON.parse((e as MessageEvent<string>).data) as Snapshot;
        dispatch({ type: "snapshot", snapshot });
        if (snapshot.cluster === null) fetchCluster();
      });
      es.addEventListener("cluster", (e) => {
        const f = JSON.parse((e as MessageEvent<string>).data) as Snapshot;
        if (f.cluster === null) return;
        dispatch({ type: "cluster", cluster: f.cluster, repairs: f.repairs, backendAvailable: f.backend_available });
      });
      for (const type of EVENT_TYPES) {
        es.addEventListener(type, (e) => {
          const ev = JSON.parse((e as MessageEvent<string>).data) as ClusterEvent;
          dispatch(ev);
          if (ev.type === "backend_recovered" || ev.type === "node_added") fetchCluster();
        });
      }
      es.onerror = () => {
        // EventSource retries a dropped stream itself; it closes for good
        // on an HTTP error such as an expired session's 401.
        if (es?.readyState !== EventSource.CLOSED) return;
        checkSession()
          .then(() => {
            if (!closed) retry = setTimeout(open, RECONNECT_DELAY_MS);
          })
          .catch(() => {
            // 401 already routed to /login; anything else: try again.
            if (!closed) retry = setTimeout(open, RECONNECT_DELAY_MS);
          });
      };
    };

    open();
    return () => {
      closed = true;
      clearTimeout(retry);
      es?.close();
    };
  }, []);

  return state;
}

/** The live cluster state, provided by the app shell. */
export const ClusterContext = createContext<ClusterState>(initialState);

export function useClusterState(): ClusterState {
  return useContext(ClusterContext);
}
