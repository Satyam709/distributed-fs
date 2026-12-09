import { useMemo, type ReactNode } from "react";
import { Link } from "react-router";
import { bytes, describeEvent, formatCount, formatTime, toNumber } from "../format";
import { clusterHealth } from "../health";
import { pins, repairArcs } from "../map/geo";
import WorldMap from "../map/WorldMap";
import { useClusterState } from "../store";

function Vital({ label, value, sub, tone }: { label: string; value: ReactNode; sub?: ReactNode; tone?: string }) {
  return (
    <div className={tone ? `vital ${tone}` : "vital"}>
      <dt>{label}</dt>
      <dd>
        {value}
        {sub !== undefined && <small>{sub}</small>}
      </dd>
    </div>
  );
}

export default function Overview() {
  const { cluster, repairs, recentEvents, backendAvailable } = useClusterState();

  const placement = useMemo(() => (cluster ? pins(cluster) : { placed: [], unplaced: [] }), [cluster]);
  const repairLines = useMemo(() => (cluster ? repairArcs(repairs, cluster) : []), [cluster, repairs]);

  if (!cluster) {
    return (
      <section className="health">
        <h1 className="health-headline">Connecting to the cluster…</h1>
        <p className="health-sub">The first status arrives within a few seconds.</p>
      </section>
    );
  }

  const health = clusterHealth(cluster, backendAvailable);
  const nodes = cluster.storage_nodes;
  const online = nodes.filter((n) => n.status === "alive");
  const alive = online.length;
  // Only online nodes' space can take new chunks.
  const freeSpace = online.reduce((sum, n) => sum + toNumber(n.free_space), 0);
  const chunks = cluster.chunk_health;
  const underReplicated = toNumber(chunks?.under_replicated);
  const lost = toNumber(chunks?.lost);
  const leader = cluster.raft?.leader_id ?? "";
  const metaCount = cluster.metadata_nodes.length;

  return (
    <>
      <section className="health" aria-live="polite">
        <p className="health-state" style={{ color: health.colour }}>
          <span className="dot ring" style={{ background: health.colour }} aria-hidden="true" />
          {health.label}
        </p>
        <h1 className="health-headline">{health.headline}</h1>
        <p className="health-sub">
          {alive} of {nodes.length} storage nodes are online with {bytes(freeSpace)} free.{" "}
          {leader
            ? `${leader} leads the ${metaCount}-node metadata cluster.`
            : "The metadata cluster is electing a leader."}
        </p>
      </section>

      <dl className="vitals">
        <Vital label="Leader" value={leader || "none"} sub={`term ${formatCount(cluster.raft?.term ?? "0")}`} />
        <Vital label="Storage nodes" value={`${alive} / ${nodes.length}`} sub="online" />
        <Vital label="Free space" value={bytes(freeSpace)} sub="on online nodes" />
        <Vital label="Healthy chunks" value={formatCount(chunks?.healthy ?? "0")} />
        <Vital
          label="Under-replicated"
          value={formatCount(underReplicated)}
          tone={underReplicated > 0 ? "suspect" : undefined}
        />
        <Vital label="Lost" value={formatCount(lost)} tone={lost > 0 ? "dead" : undefined} />
        <Vital
          label="Replication"
          value={`${cluster.replication_factor}×`}
          sub={`writes need ${cluster.min_write_replicas}`}
        />
      </dl>

      <div className="overview-grid">
        <section className="panel map-canvas" aria-label="Node locations">
          <WorldMap cluster={cluster} pins={placement.placed} chain={[]} repairs={repairLines} />
          <div className="map-legend">
            <span>
              {placement.placed.length} nodes placed. <Link to="/map">Trace a file's replicas on the map</Link>
            </span>
          </div>
        </section>

        <section className="panel flush events-panel">
          <h2>Recent events</h2>
          {recentEvents.length === 0 ? (
            <p className="events-empty">Node, leader and repair changes appear here as they happen.</p>
          ) : (
            <ul className="events">
              {recentEvents
                .map((ev, i) => (
                  <li key={i}>
                    <time>{formatTime(ev.at_unix_ms)}</time>
                    <span>{describeEvent(ev)}</span>
                  </li>
                ))
                .reverse()}
            </ul>
          )}
        </section>
      </div>
    </>
  );
}
