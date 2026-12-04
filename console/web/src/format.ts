// Display helpers shared by the pages.

import type { ClusterEvent, Int64 } from "./types";

/** Converts a protojson int64 string (or a plain number) to a number. */
export function toNumber(v: Int64 | number | null | undefined): number {
  if (v === null || v === undefined || v === "") {
    return 0;
  }
  const n = typeof v === "number" ? v : Number(v);
  return Number.isFinite(n) ? n : 0;
}

const BYTE_UNITS = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];

/** Formats a byte count with binary units, e.g. 1536 -> "1.5 KiB". */
export function formatBytes(v: Int64 | number): string {
  let n = toNumber(v);
  let unit = 0;
  while (n >= 1024 && unit < BYTE_UNITS.length - 1) {
    n /= 1024;
    unit++;
  }
  const digits = unit === 0 || n >= 100 ? 0 : 1;
  return `${n.toFixed(digits)} ${BYTE_UNITS[unit]}`;
}

/** Formats a count with thousands separators. */
export function formatCount(v: Int64 | number): string {
  return toNumber(v).toLocaleString();
}

/** Formats a Unix-millisecond timestamp as a local time; "—" for 0. */
export function formatTime(ms: Int64 | number): string {
  const n = toNumber(ms);
  return n === 0 ? "—" : new Date(n).toLocaleTimeString();
}

/** A one-line, human description of a cluster event. */
export function describeEvent(ev: ClusterEvent): string {
  switch (ev.type) {
    case "node_added":
      return `Storage node ${ev.data.node_id} joined`;
    case "node_removed":
      return `Storage node ${ev.data.node_id} left`;
    case "node_status_changed":
      return `Storage node ${ev.data.node_id}: ${ev.data.from} → ${ev.data.to}`;
    case "leader_changed":
      return `Leader changed to ${ev.data.to || "none"} (term ${ev.data.term})`;
    case "repair_started":
      return `Repair of chunk ${ev.data.chunk_id} started: ${ev.data.source_node_id} → ${ev.data.target_node_id}`;
    case "repair_finished":
      return `Repair of chunk ${ev.data.chunk_id} ${ev.data.status}`;
    case "health_changed":
      return `Chunk health: ${ev.data.healthy} healthy, ${ev.data.under_replicated} under-replicated, ${ev.data.lost} lost`;
    case "backend_unavailable":
      return "Metadata service unreachable";
    case "backend_recovered":
      return "Metadata service reachable again";
  }
}
