import type { ReactNode } from "react";
import { describeEvent, formatBytes, formatCount, formatTime, toNumber } from "../format";
import { useClusterState } from "../store";

function Tile({
  label,
  value,
  sub,
  tone,
}: {
  label: string;
  value: ReactNode;
  sub?: ReactNode;
  tone?: "alive" | "suspect" | "dead" | "metadata";
}) {
  return (
    <div className={tone ? `tile ${tone}` : "tile"}>
      <div className="tile-label">{label}</div>
      <div className="tile-value">{value}</div>
      {sub !== undefined && <div className="tile-sub">{sub}</div>}
    </div>
  );
}

export default function Overview() {
  const { cluster, recentEvents } = useClusterState();

  if (!cluster) {
    return (
      <>
        <h1 className="page-title">Overview</h1>
        <div className="panel muted">Waiting for the first cluster status…</div>
      </>
    );
  }

  const nodes = cluster.storage_nodes;
  const freeSpace = nodes.reduce((sum, n) => sum + toNumber(n.free_space), 0);
  const alive = nodes.filter((n) => n.status === "alive").length;
  const health = cluster.chunk_health;
  const underReplicated = toNumber(health?.under_replicated);
  const lost = toNumber(health?.lost);
  const leader = cluster.raft?.leader_id ?? "";

  return (
    <>
      <h1 className="page-title">Overview</h1>
      <div className="tiles">
        <Tile
          label="Leader"
          tone="metadata"
          value={leader || "none"}
          sub={`term ${formatCount(cluster.raft?.term ?? "0")}`}
        />
        <Tile
          label="Capacity free"
          value={formatBytes(freeSpace)}
          sub={`${alive} of ${nodes.length} storage nodes alive`}
        />
        <Tile label="Healthy chunks" tone="alive" value={formatCount(health?.healthy ?? "0")} />
        <Tile
          label="Under-replicated"
          tone={underReplicated > 0 ? "suspect" : undefined}
          value={formatCount(underReplicated)}
        />
        <Tile label="Lost chunks" tone={lost > 0 ? "dead" : undefined} value={formatCount(lost)} />
        <Tile
          label="Replication"
          value={`RF ${cluster.replication_factor}`}
          sub={`W ${cluster.min_write_replicas}`}
        />
      </div>

      <section className="panel">
        <h2>Recent events</h2>
        {recentEvents.length === 0 ? (
          <div className="muted">No events since this page opened.</div>
        ) : (
          <ul className="events">
            {recentEvents
              .map((ev, i) => (
                <li key={i}>
                  <time className="num">{formatTime(ev.at_unix_ms)}</time>
                  <span>{describeEvent(ev)}</span>
                </li>
              ))
              .reverse()}
          </ul>
        )}
      </section>
    </>
  );
}
