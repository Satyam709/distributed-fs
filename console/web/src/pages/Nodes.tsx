import { useState } from "react";
import { drainNode } from "../api";
import { ago, bytes, toNumber } from "../format";
import { statusColour } from "../status";
import StatusPill from "../StatusPill";
import { useClusterState } from "../store";
import type { StorageNodeStatus } from "../types";
import { useNow } from "../useNow";

export default function Nodes() {
  const { cluster } = useClusterState();
  const now = useNow();
  const [busyId, setBusyId] = useState("");
  const [error, setError] = useState("");

  if (!cluster) {
    return (
      <>
        <h1 className="page-title">Storage nodes</h1>
        <div className="panel muted">Connecting to the cluster…</div>
      </>
    );
  }

  const nodes = [...cluster.storage_nodes].sort((a, b) => a.node_id.localeCompare(b.node_id));

  const onDrain = (n: StorageNodeStatus) => {
    if (
      !window.confirm(
        `Drain ${n.node_id}? It is deregistered and its chunks are re-replicated to other nodes.`,
      )
    ) {
      return;
    }
    setBusyId(n.node_id);
    setError("");
    drainNode(n.node_id)
      .catch((err: unknown) =>
        setError(
          err instanceof Error ? `Cannot drain ${n.node_id}: ${err.message}` : "Cannot drain the node.",
        ),
      )
      .finally(() => setBusyId(""));
  };

  return (
    <>
      <div className="page-head">
        <h1 className="page-title">Storage nodes</h1>
        <p className="page-sub">
          Draining a node moves its chunks to other nodes, then removes it from the cluster.
        </p>
      </div>
      {error && (
        <div className="panel notice error" role="alert">
          {error}
        </div>
      )}
      <section className="panel flush">
        {nodes.length === 0 ? (
          <div className="empty">No storage nodes have joined the cluster yet.</div>
        ) : (
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Node</th>
                  <th>Status</th>
                  <th>Address</th>
                  <th>Location</th>
                  <th className="right">Free space</th>
                  <th className="right">Chunks</th>
                  <th>Last heartbeat</th>
                  <th aria-label="Actions" />
                </tr>
              </thead>
              <tbody>
                {nodes.map((n) => {
                  const free = toNumber(n.free_space);
                  return (
                    <tr key={n.node_id}>
                      <td className="wrap replica-node">{n.node_id}</td>
                      <td>
                        <StatusPill status={n.status} colour={statusColour(n.status)} />
                      </td>
                      <td className="mono">{n.address}</td>
                      <td>{zoneRegion(n)}</td>
                      <td className="right">
                        {free === 0 ? (
                          <span className="muted">Not reported</span>
                        ) : (
                          <span className="num">{bytes(free)}</span>
                        )}
                      </td>
                      <td className="right num">{toNumber(n.chunk_count).toLocaleString()}</td>
                      <td className="num muted">{ago(toNumber(n.last_heartbeat_unix_ms), now)}</td>
                      <td className="right">
                        <div className="actions">
                          <button
                            type="button"
                            className="button danger"
                            disabled={busyId === n.node_id || n.status === "draining"}
                            onClick={() => onDrain(n)}
                          >
                            {n.status === "draining" ? "Draining" : "Drain"}
                          </button>
                        </div>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </>
  );
}

function zoneRegion(n: StorageNodeStatus): string {
  const parts = [n.location?.zone, n.location?.region].filter(Boolean);
  return parts.length === 0 ? "—" : parts.join(" / ");
}
