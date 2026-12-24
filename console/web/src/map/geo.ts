// Pure geometry for the map page: which nodes have a place on the globe,
// and the [lon, lat] endpoints of chunk replica chains and repair arcs.
// Nodes without geo are "unplaced": they are listed, never drawn.

import type { ClusterStatusResponse, FileLayoutResponse, Location, RepairJobInfo } from "../types";

/** A [lon, lat] point, the order d3-geo and GeoJSON use. */
export type LonLat = [number, number];

export type Pin = {
  id: string;
  kind: "storage" | "metadata";
  /** The storage node's status; "metadata" for a metadata peer. */
  status: string;
  leader: boolean;
  lon: number;
  lat: number;
};

/** The location's point, or null when it has no (valid) geo. */
export function lonLat(location: Location | null | undefined): LonLat | null {
  const geo = location?.geo;
  if (!geo || !Number.isFinite(geo.lat) || !Number.isFinite(geo.lon)) {
    return null;
  }
  return [geo.lon, geo.lat];
}

/** Splits every storage node and metadata peer into placed pins and
 * unplaced IDs. A peer is the leader when it says so or when raft names
 * it; either alone is enough while the two catch up after an election. */
export function pins(c: ClusterStatusResponse): {
  placed: Pin[];
  unplaced: { id: string; kind: string }[];
} {
  const placed: Pin[] = [];
  const unplaced: { id: string; kind: string }[] = [];
  const leaderId = c.raft?.leader_id ?? "";

  for (const n of c.storage_nodes) {
    const p = lonLat(n.location);
    if (p) {
      placed.push({ id: n.node_id, kind: "storage", status: n.status, leader: false, lon: p[0], lat: p[1] });
    } else {
      unplaced.push({ id: n.node_id, kind: "storage" });
    }
  }
  for (const m of c.metadata_nodes) {
    const p = lonLat(m.location);
    const leader = m.leader || (leaderId !== "" && m.node_id === leaderId);
    if (p) {
      placed.push({ id: m.node_id, kind: "metadata", status: "metadata", leader, lon: p[0], lat: p[1] });
    } else {
      unplaced.push({ id: m.node_id, kind: "metadata" });
    }
  }
  return { placed, unplaced };
}

/** Storage node points by ID, from the live cluster status. */
function storagePoints(c: ClusterStatusResponse): Map<string, LonLat> {
  const m = new Map<string, LonLat>();
  for (const n of c.storage_nodes) {
    const p = lonLat(n.location);
    if (p) m.set(n.node_id, p);
  }
  return m;
}

/** The hops of one chunk's replica chain, in chain order, as [from, to]
 * points. A replica's point comes from the live cluster status, else from
 * the layout's own location; a hop with an endpoint lacking geo is
 * skipped. An unknown chunk index gives no hops. */
export function chainArcs(
  layout: FileLayoutResponse,
  c: ClusterStatusResponse,
  chunkIndex: number,
): Array<[LonLat, LonLat]> {
  const chunk = layout.chunks.find((ch) => ch.index === chunkIndex);
  if (!chunk) return [];
  const live = storagePoints(c);
  const points = chunk.replicas.map((r) => live.get(r.node_id) ?? lonLat(r.location));
  const arcs: Array<[LonLat, LonLat]> = [];
  for (let i = 1; i < points.length; i++) {
    const from = points[i - 1];
    const to = points[i];
    if (from && to) arcs.push([from, to]);
  }
  return arcs;
}

/** Source-to-target arcs of the in-progress repair jobs whose two nodes
 * both have geo. */
export function repairArcs(
  jobs: RepairJobInfo[],
  c: ClusterStatusResponse,
): Array<{ jobId: string; from: LonLat; to: LonLat }> {
  const live = storagePoints(c);
  const arcs: Array<{ jobId: string; from: LonLat; to: LonLat }> = [];
  for (const j of jobs) {
    if (j.status !== "in-progress") continue;
    const from = live.get(j.source_node_id);
    const to = live.get(j.target_node_id);
    if (from && to) arcs.push({ jobId: j.job_id, from, to });
  }
  return arcs;
}
