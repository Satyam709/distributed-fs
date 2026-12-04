// Wire types of the console's HTTP API. Cluster, repair and file shapes
// mirror the protojson encoding the server uses (UseProtoNames +
// EmitUnpopulated): field names are the proto's snake_case names, unset
// message fields arrive as null, and 64-bit integers arrive as decimal
// strings (see Int64). Convert them with toNumber from format.ts.

/** A protojson int64/uint64: a decimal string such as "1024". */
export type Int64 = string;

export interface GeoPoint {
  lat: number;
  lon: number;
}

export interface Location {
  zone: string;
  region: string;
  geo: GeoPoint | null;
}

export interface RaftStatus {
  leader_id: string;
  term: Int64;
  commit_index: Int64;
  applied_index: Int64;
}

export interface MetadataPeer {
  node_id: string;
  raft_addr: string;
  grpc_addr: string;
  leader: boolean;
  suffrage: string; // Voter, Nonvoter or Staging
  location: Location | null;
}

export type NodeStatus = "alive" | "suspect" | "dead" | "draining";

export interface StorageNodeStatus {
  node_id: string;
  address: string;
  status: NodeStatus | string;
  free_space: Int64;
  chunk_count: Int64;
  location: Location | null;
  last_heartbeat_unix_ms: Int64; // "0" when the leader has not seen one
}

export interface ChunkHealth {
  healthy: Int64;
  under_replicated: Int64;
  lost: Int64;
  allocated: Int64;
  deleting: Int64;
}

export interface ClusterStatusResponse {
  raft: RaftStatus | null;
  metadata_nodes: MetadataPeer[];
  storage_nodes: StorageNodeStatus[];
  chunk_health: ChunkHealth | null;
  replication_factor: number;
  min_write_replicas: number;
  generated_at_unix_ms: Int64;
}

export type RepairStatus = "pending" | "in-progress" | "done" | "failed" | "abandoned";

export interface RepairJobInfo {
  job_id: string;
  chunk_id: string;
  source_node_id: string;
  target_node_id: string;
  status: RepairStatus | string;
  attempts: Int64;
  error: string;
  created_at_unix_ms: Int64;
  updated_at_unix_ms: Int64;
}

export interface ListRepairJobsResponse {
  jobs: RepairJobInfo[];
}

export interface FileInfo {
  file_id: string;
  file_name: string;
  file_size: Int64;
  chunk_size: Int64;
  chunk_ids: string[];
  status: string; // creating, complete or deleted
  created_at: Int64;
  updated_at: Int64;
}

export interface ListFilesResponse {
  files: FileInfo[];
  next_page_token: string;
}

export interface ReplicaInfo {
  node_id: string;
  address: string;
  node_status: string;
  location: Location | null;
}

export interface ChunkLayout {
  chunk_id: string;
  index: number;
  size: Int64;
  status: string;
  replicas: ReplicaInfo[];
}

export interface FileLayoutResponse {
  file: FileInfo | null;
  chunks: ChunkLayout[];
}

/** POST /api/files result (encoding/json, so plain numbers). */
export interface UploadResult {
  file_id: string;
  file_name: string;
  total_size: number;
  chunks_total: number;
  chunks_done: number;
  chunks_failed: number;
}

/** The first frame of GET /api/events, and the data of each later
 * `cluster` frame. cluster is null before the console's first successful
 * poll of the metadata service. backend_available is false while the
 * console cannot reach the metadata service (always true in a `cluster`
 * frame, which only a successful poll sends). */
export interface Snapshot {
  cluster: ClusterStatusResponse | null;
  repairs: RepairJobInfo[];
  backend_available: boolean;
}

// Events of GET /api/events. They are encoded with encoding/json, so their
// numbers are plain JSON numbers, unlike the protojson snapshot.

interface EventBase<T extends string, D> {
  type: T;
  at_unix_ms: number;
  data: D;
}

interface RepairEventData {
  job_id: string;
  chunk_id: string;
  source_node_id: string;
  target_node_id: string;
}

export type NodeAddedEvent = EventBase<"node_added", { node_id: string }>;
export type NodeRemovedEvent = EventBase<"node_removed", { node_id: string }>;
export type NodeStatusChangedEvent = EventBase<
  "node_status_changed",
  { node_id: string; from: string; to: string }
>;
export type LeaderChangedEvent = EventBase<
  "leader_changed",
  { from: string; to: string; term: number }
>;
export type RepairStartedEvent = EventBase<"repair_started", RepairEventData>;
export type RepairFinishedEvent = EventBase<
  "repair_finished",
  // failed is not terminal: the job is retried, and the retry sends
  // repair_started again.
  RepairEventData & { status: "done" | "abandoned" }
>;
export type HealthChangedEvent = EventBase<
  "health_changed",
  { healthy: number; under_replicated: number; lost: number }
>;
export type BackendUnavailableEvent = EventBase<"backend_unavailable", Record<string, never>>;
export type BackendRecoveredEvent = EventBase<"backend_recovered", Record<string, never>>;

export type ClusterEvent =
  | NodeAddedEvent
  | NodeRemovedEvent
  | NodeStatusChangedEvent
  | LeaderChangedEvent
  | RepairStartedEvent
  | RepairFinishedEvent
  | HealthChangedEvent
  | BackendUnavailableEvent
  | BackendRecoveredEvent;

export type EventType = ClusterEvent["type"];

/** Every event type the server sends, for EventSource listeners. */
export const EVENT_TYPES: readonly EventType[] = [
  "node_added",
  "node_removed",
  "node_status_changed",
  "leader_changed",
  "repair_started",
  "repair_finished",
  "health_changed",
  "backend_unavailable",
  "backend_recovered",
];
