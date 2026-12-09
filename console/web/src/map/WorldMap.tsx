// The world map: land, chunk replica chains, in-progress repairs and node
// pins, drawn as one SVG. The land shapes are bundled with the app (the
// JSON is imported as a module), so nothing is fetched at runtime.

import { geoGraticule10, geoNaturalEarth1, geoPath } from "d3-geo";
import type { GeometryCollection, Topology } from "topojson-specification";
import { feature, mesh } from "topojson-client";
import { useState } from "react";
import countries from "world-atlas/countries-110m.json";
import { formatTime } from "../format";
import { statusColour } from "../status";
import type { ClusterStatusResponse } from "../types";
import type { LonLat, Pin } from "./geo";

const WIDTH = 960;
const HEIGHT = 500;
const PAD = 8;

const world = countries as unknown as Topology<{
  countries: GeometryCollection;
  land: GeometryCollection;
}>;

const projection = geoNaturalEarth1().fitExtent(
  [
    [PAD, PAD],
    [WIDTH - PAD, HEIGHT - PAD],
  ],
  { type: "Sphere" },
);
const path = geoPath(projection);

// The static layers never change, so their path strings are built once.
const SPHERE_D = path({ type: "Sphere" }) ?? "";
const GRATICULE_D = path(geoGraticule10()) ?? "";
const LAND_D = path(feature(world, world.objects.land)) ?? "";
const BORDERS_D = path(mesh(world, world.objects.countries, (a, b) => a !== b)) ?? "";

/** The great-circle path between two points. */
function arcPath(from: LonLat, to: LonLat): string {
  return path({ type: "LineString", coordinates: [from, to] }) ?? "";
}

export interface RepairArc {
  jobId: string;
  from: LonLat;
  to: LonLat;
}

interface Props {
  cluster: ClusterStatusResponse;
  pins: Pin[];
  chain: Array<[LonLat, LonLat]>;
  repairs: RepairArc[];
}

interface Hover {
  pin: Pin;
  x: number;
  y: number;
}

export default function WorldMap({ cluster, pins, chain, repairs }: Props) {
  const [hover, setHover] = useState<Hover | null>(null);

  return (
    <div className="worldmap">
      <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label="World map of cluster nodes">
        <defs>
          <marker
            id="chain-arrow"
            viewBox="0 0 10 10"
            refX="9"
            refY="5"
            markerWidth="7"
            markerHeight="7"
            orient="auto-start-reverse"
          >
            <path d="M0 0 10 5 0 10z" className="chain-arrowhead" />
          </marker>
        </defs>
        <path d={SPHERE_D} className="map-sphere" />
        <path d={GRATICULE_D} className="map-graticule" />
        <path d={LAND_D} className="map-land" />
        <path d={BORDERS_D} className="map-borders" />

        {repairs.map((r) => (
          <path key={r.jobId} d={arcPath(r.from, r.to)} className="arc-repair" />
        ))}
        {chain.map(([from, to], i) => (
          <path key={i} d={arcPath(from, to)} className="arc-chain" markerEnd="url(#chain-arrow)" />
        ))}

        {pins.map((p) => {
          const xy = projection([p.lon, p.lat]);
          if (!xy) return null;
          const [x, y] = xy;
          const show = () => setHover({ pin: p, x, y });
          const hide = () => setHover((h) => (h?.pin.id === p.id ? null : h));
          return (
            <g
              key={`${p.kind}:${p.id}`}
              className="pin"
              transform={`translate(${x} ${y})`}
              tabIndex={0}
              aria-label={`${p.kind} node ${p.id}, ${p.status}${p.leader ? ", leader" : ""}`}
              onMouseEnter={show}
              onMouseLeave={hide}
              onFocus={show}
              onBlur={hide}
            >
              {p.status === "dead" && <circle r="6" className="pin-pulse" fill={statusColour("dead")} />}
              {p.leader && <circle r="11" className="pin-leader-ring" />}
              {p.kind === "metadata" ? (
                <path d="M0 -8 8 0 0 8 -8 0z" className="pin-glyph" fill={statusColour("metadata")} />
              ) : (
                <circle r="6" className="pin-glyph" fill={statusColour(p.status)} />
              )}
            </g>
          );
        })}
      </svg>
      {hover && <Tooltip cluster={cluster} hover={hover} />}
    </div>
  );
}

/** The hovered pin's details, placed over the SVG in viewBox percentages
 * so it tracks the pin at any rendered size. */
function Tooltip({ cluster, hover }: { cluster: ClusterStatusResponse; hover: Hover }) {
  const { pin } = hover;
  let address = "";
  let location = null;
  let heartbeat = "—";
  if (pin.kind === "storage") {
    const n = cluster.storage_nodes.find((s) => s.node_id === pin.id);
    address = n?.address ?? "";
    location = n?.location ?? null;
    heartbeat = formatTime(n?.last_heartbeat_unix_ms ?? "0");
  } else {
    const m = cluster.metadata_nodes.find((s) => s.node_id === pin.id);
    address = m?.grpc_addr ?? "";
    location = m?.location ?? null;
  }
  const place = [location?.zone, location?.region].filter(Boolean).join(" / ") || "—";
  const style = {
    left: `${(hover.x / WIDTH) * 100}%`,
    top: `${(hover.y / HEIGHT) * 100}%`,
  };
  return (
    <div className="map-tooltip" style={style} role="tooltip">
      <div className="map-tooltip-title">
        {pin.id}
        {pin.leader && <span className="map-tooltip-tag">leader</span>}
      </div>
      <dl>
        <dt>Kind</dt>
        <dd>{pin.kind}</dd>
        <dt>Address</dt>
        <dd>{address || "—"}</dd>
        <dt>Zone / region</dt>
        <dd>{place}</dd>
        <dt>Status</dt>
        <dd>{pin.kind === "storage" ? pin.status : pin.leader ? "leader" : "follower"}</dd>
        <dt>Last heartbeat</dt>
        <dd className="num">{heartbeat}</dd>
      </dl>
    </div>
  );
}
