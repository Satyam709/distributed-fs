import { useEffect, useMemo, useState } from "react";
import { listRepairs } from "../api";
import { ago, toNumber } from "../format";
import { repairColour } from "../status";
import StatusPill from "../StatusPill";
import { useClusterState } from "../store";
import type { RepairJobInfo, RepairStatus } from "../types";
import { useNow } from "../useNow";

const STATUSES: RepairStatus[] = ["pending", "in-progress", "done", "failed", "abandoned"];

/** How many jobs a filtered fetch asks the server for. */
const FETCH_LIMIT = 200;

export default function Repairs() {
  const { repairs: live } = useClusterState();
  const now = useNow();
  const [status, setStatus] = useState("");
  const [fetched, setFetched] = useState<RepairJobInfo[]>([]);
  const [error, setError] = useState("");

  // The live store holds only the newest jobs; a filtered view also
  // fetches the server's jobs of that status, then the store's updates
  // win over them.
  useEffect(() => {
    setFetched([]);
    setError("");
    if (!status) return;
    let cancelled = false;
    listRepairs({ status, limit: FETCH_LIMIT })
      .then((res) => {
        if (!cancelled) setFetched(res.jobs);
      })
      .catch((err: unknown) => {
        if (!cancelled) setError(err instanceof Error ? err.message : "Cannot list repair jobs.");
      });
    return () => {
      cancelled = true;
    };
  }, [status]);

  const jobs = useMemo(() => {
    const byId = new Map<string, RepairJobInfo>();
    for (const j of fetched) byId.set(j.job_id, j);
    for (const j of live) byId.set(j.job_id, j);
    return [...byId.values()]
      .filter((j) => !status || j.status === status)
      .sort(
        (a, b) =>
          toNumber(b.created_at_unix_ms) - toNumber(a.created_at_unix_ms) ||
          toNumber(b.updated_at_unix_ms) - toNumber(a.updated_at_unix_ms),
      );
  }, [fetched, live, status]);

  return (
    <>
      <div className="page-head">
        <h1 className="page-title">Repairs</h1>
        <p className="page-sub">
          When a node stops responding, its chunks are copied from a surviving replica to a healthy node.
        </p>
      </div>
      <div className="toolbar">
        <label className="muted" htmlFor="repair-status">
          Status
        </label>
        <select
          id="repair-status"
          className="input"
          value={status}
          onChange={(e) => setStatus(e.target.value)}
        >
          <option value="">All</option>
          {STATUSES.map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
      </div>
      {error && (
        <div className="panel notice error" role="alert">
          {error}
        </div>
      )}
      <section className="panel flush">
        {jobs.length === 0 ? (
          <div className="empty">
            {status ? `No ${status} repair jobs.` : "No repair jobs right now. They appear here when a node stops responding."}
          </div>
        ) : (
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Job</th>
                  <th>Chunk</th>
                  <th>From → to</th>
                  <th>Status</th>
                  <th className="right">Attempts</th>
                  <th>Created</th>
                  <th>Updated</th>
                  <th>Error</th>
                </tr>
              </thead>
              <tbody>
                {jobs.map((j) => (
                  <tr key={j.job_id}>
                    <td className="mono" title={j.job_id}>
                      {short(j.job_id)}
                    </td>
                    <td className="mono" title={j.chunk_id}>
                      {short(j.chunk_id)}
                    </td>
                    <td>
                      {j.source_node_id || "—"} → {j.target_node_id || "—"}
                    </td>
                    <td>
                      <StatusPill status={j.status} colour={repairColour(j.status)} />
                    </td>
                    <td className="right num">{toNumber(j.attempts)}</td>
                    <td className="num muted">{ago(toNumber(j.created_at_unix_ms), now)}</td>
                    <td className="num muted">{ago(toNumber(j.updated_at_unix_ms), now)}</td>
                    <td className="wrap error-text">{j.error}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </>
  );
}

/** The first 8 characters of a long ID; the full ID is in the title. */
function short(id: string): string {
  return id.length > 12 ? `${id.slice(0, 8)}…` : id;
}
