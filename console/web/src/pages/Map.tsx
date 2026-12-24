import { useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router";
import { getFileLayout, listFiles } from "../api";
import { bytes, toNumber } from "../format";
import { chainArcs, pins, repairArcs } from "../map/geo";
import WorldMap from "../map/WorldMap";
import { statusColour } from "../status";
import { useClusterState } from "../store";
import type { FileInfo, FileLayoutResponse } from "../types";

/** How many files the picker lists per search. */
const SEARCH_LIMIT = 20;
/** Typing pause before the picker searches. */
const SEARCH_DEBOUNCE_MS = 250;

const LEGEND: { label: string; status: string }[] = [
  { label: "Alive", status: "alive" },
  { label: "Suspect", status: "suspect" },
  { label: "Dead", status: "dead" },
  { label: "Draining", status: "draining" },
  { label: "Metadata", status: "metadata" },
];

export default function MapPage() {
  const { cluster, repairs } = useClusterState();
  const [params, setParams] = useSearchParams();
  const fileId = params.get("file") ?? "";

  const [layout, setLayout] = useState<FileLayoutResponse | null>(null);
  const [layoutError, setLayoutError] = useState("");
  const [chunkPos, setChunkPos] = useState(0);

  useEffect(() => {
    setLayout(null);
    setLayoutError("");
    setChunkPos(0);
    if (!fileId) return;
    let cancelled = false;
    getFileLayout(fileId)
      .then((l) => {
        if (!cancelled) setLayout(l);
      })
      .catch((err: unknown) => {
        if (!cancelled) setLayoutError(err instanceof Error ? err.message : "Cannot load the file layout.");
      });
    return () => {
      cancelled = true;
    };
  }, [fileId]);

  const chunks = useMemo(
    () => (layout ? [...layout.chunks].sort((a, b) => a.index - b.index) : []),
    [layout],
  );
  const chunk = chunks[chunkPos];

  const placement = useMemo(() => (cluster ? pins(cluster) : { placed: [], unplaced: [] }), [cluster]);
  const chain = useMemo(
    () => (cluster && layout && chunk ? chainArcs(layout, cluster, chunk.index) : []),
    [cluster, layout, chunk],
  );
  const repairLines = useMemo(() => (cluster ? repairArcs(repairs, cluster) : []), [cluster, repairs]);

  const selectFile = (id: string) => {
    setParams(id ? { file: id } : {});
  };

  return (
    <>
      <div className="page-head">
        <h1 className="page-title">Map</h1>
        <p className="page-sub">Pick a file to trace where each of its chunks is stored.</p>
      </div>
      <div className="map-page">
        <section className="panel map-canvas">
          {cluster ? (
            <WorldMap cluster={cluster} pins={placement.placed} chain={chain} repairs={repairLines} />
          ) : (
            <div className="muted">Connecting to the cluster…</div>
          )}
          <ul className="map-legend" aria-label="Legend">
            {LEGEND.map((l) => (
              <li key={l.status}>
                <span
                  className={l.status === "metadata" ? "legend-swatch diamond" : "legend-swatch"}
                  style={{ background: statusColour(l.status) }}
                />
                {l.label}
              </li>
            ))}
            <li>
              <span className="legend-line chain" />
              Replica chain
            </li>
            <li>
              <span className="legend-line repair" />
              Repair in progress
            </li>
          </ul>
        </section>

        <aside className="map-side">
          <section className="panel">
            <h2>File</h2>
            <FilePicker selected={fileId} onSelect={selectFile} />
            {fileId && (
              <div className="map-file">
                {layoutError ? (
                  <div className="error">{layoutError}</div>
                ) : !layout ? (
                  <div className="muted">Loading layout…</div>
                ) : (
                  <>
                    <div className="map-file-name">{layout.file?.file_name || fileId}</div>
                    {chunks.length === 0 ? (
                      <div className="muted">This file has no chunks.</div>
                    ) : (
                      <>
                        <div className="stepper">
                          <button
                            type="button"
                            onClick={() => setChunkPos((p) => p - 1)}
                            disabled={chunkPos === 0}
                            aria-label="Previous chunk"
                          >
                            ‹
                          </button>
                          <span className="num">
                            Chunk {chunkPos + 1} of {chunks.length}
                          </span>
                          <button
                            type="button"
                            onClick={() => setChunkPos((p) => p + 1)}
                            disabled={chunkPos >= chunks.length - 1}
                            aria-label="Next chunk"
                          >
                            ›
                          </button>
                        </div>
                        {chunk && (
                          <>
                            <div className="muted num">
                              {bytes(toNumber(chunk.size))}, {chunk.status}
                            </div>
                            <ol className="chain-list">
                              {chunk.replicas.map((r) => (
                                <li key={r.node_id}>
                                  <span
                                    className="legend-swatch"
                                    style={{ background: statusColour(r.node_status) }}
                                  />
                                  {r.node_id}
                                </li>
                              ))}
                            </ol>
                          </>
                        )}
                      </>
                    )}
                  </>
                )}
                <button type="button" className="link-button" onClick={() => selectFile("")}>
                  Clear
                </button>
              </div>
            )}
          </section>

          <section className="panel">
            <h2>Unplaced nodes</h2>
            {placement.unplaced.length === 0 ? (
              <div className="muted">Every node has a location.</div>
            ) : (
              <ul className="unplaced">
                {placement.unplaced.map((n) => (
                  <li key={`${n.kind}:${n.id}`}>
                    <span>{n.id}</span>
                    <span className="muted">{n.kind}</span>
                  </li>
                ))}
              </ul>
            )}
          </section>
        </aside>
      </div>
    </>
  );
}

/** A prefix search over GET /api/files; picking a result selects it. */
function FilePicker({ selected, onSelect }: { selected: string; onSelect: (id: string) => void }) {
  const [prefix, setPrefix] = useState("");
  const [files, setFiles] = useState<FileInfo[]>([]);
  const [error, setError] = useState("");

  useEffect(() => {
    let cancelled = false;
    const t = setTimeout(() => {
      listFiles({ prefix, limit: SEARCH_LIMIT })
        .then((res) => {
          if (cancelled) return;
          setFiles(res.files);
          setError("");
        })
        .catch((err: unknown) => {
          if (!cancelled) setError(err instanceof Error ? err.message : "Cannot search files.");
        });
    }, SEARCH_DEBOUNCE_MS);
    return () => {
      cancelled = true;
      clearTimeout(t);
    };
  }, [prefix]);

  return (
    <div className="file-picker">
      <input
        type="search"
        placeholder="Search by name prefix"
        aria-label="Search files by name prefix"
        value={prefix}
        onChange={(e) => setPrefix(e.target.value)}
      />
      {error ? (
        <div className="error">{error}</div>
      ) : files.length === 0 ? (
        <div className="muted">No files match.</div>
      ) : (
        <ul className="file-results">
          {files.map((f) => (
            <li key={f.file_id}>
              <button
                type="button"
                className={f.file_id === selected ? "selected" : undefined}
                onClick={() => onSelect(f.file_id)}
              >
                <span>{f.file_name}</span>
                <span className="muted num">{bytes(toNumber(f.file_size))}</span>
              </button>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
