import { useEffect, useMemo, useState } from "react";
import { Link, useParams } from "react-router";
import { downloadUrl, getFileLayout } from "../api";
import { bytes, toNumber } from "../format";
import { statusColour } from "../status";
import type { FileLayoutResponse } from "../types";

/** One file's chunks and where each replica lives: a chunk × replica grid
 * whose columns are the write chain's hops. */
export default function FileDetail() {
  const { id = "" } = useParams();
  const [layout, setLayout] = useState<FileLayoutResponse | null>(null);
  const [error, setError] = useState("");

  useEffect(() => {
    setLayout(null);
    setError("");
    let cancelled = false;
    getFileLayout(id)
      .then((l) => {
        if (!cancelled) setLayout(l);
      })
      .catch((err: unknown) => {
        if (!cancelled) setError(err instanceof Error ? err.message : "Cannot load the file layout.");
      });
    return () => {
      cancelled = true;
    };
  }, [id]);

  const chunks = useMemo(
    () => (layout ? [...layout.chunks].sort((a, b) => a.index - b.index) : []),
    [layout],
  );
  // Chunks may have differing replica counts: one column per hop of the
  // longest chain.
  const hops = chunks.reduce((max, c) => Math.max(max, c.replicas.length), 0);
  const file = layout?.file;

  return (
    <>
      <p className="crumbs">
        <Link to="/files">Files</Link>
      </p>
      <div className="page-head">
        <h1 className="page-title wrap">{file?.file_name || id}</h1>
        {layout && (
          <div className="actions">
            <Link className="button" to={`/map?file=${encodeURIComponent(id)}`}>
              Show on map
            </Link>
            <a className="button primary" href={downloadUrl(id)} download={file?.file_name || undefined}>
              Download
            </a>
          </div>
        )}
      </div>

      {error && (
        <div className="panel notice error" role="alert">
          {error}
        </div>
      )}
      {!layout && !error && <div className="panel muted">Loading…</div>}

      {layout && (
        <>
          <ul className="meta num">
            <li>
              <strong>{bytes(toNumber(file?.file_size))}</strong>
            </li>
            <li>
              <strong>{chunks.length}</strong> chunk{chunks.length === 1 ? "" : "s"} of{" "}
              {bytes(toNumber(file?.chunk_size))}
            </li>
            {file?.status && <li>{file.status}</li>}
            <li className="mono wrap">{id}</li>
          </ul>

          <section className="panel flush">
            {chunks.length === 0 ? (
              <div className="empty">This file has no chunks.</div>
            ) : (
              <div className="table-wrap">
                <table className="table grid">
                  <thead>
                    <tr>
                      <th>Chunk</th>
                      <th className="right">Size</th>
                      <th>Status</th>
                      {Array.from({ length: hops }, (_, i) => (
                        <th key={i}>{i === 0 ? "Primary" : `Replica ${i + 1}`}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {chunks.map((c) => (
                      <tr key={c.chunk_id}>
                        <td className="num replica-node" title={c.chunk_id}>
                          {c.index + 1}
                        </td>
                        <td className="right num">{bytes(toNumber(c.size))}</td>
                        <td className="muted">{c.status}</td>
                        {Array.from({ length: hops }, (_, i) => {
                          const r = c.replicas[i];
                          if (!r) {
                            return (
                              <td key={i} className="muted">
                                —
                              </td>
                            );
                          }
                          return (
                            <td
                              key={i}
                              className="replica"
                              title={`${r.node_id} (${r.node_status || "unknown"}) ${r.address}`}
                            >
                              <div className="replica-cell">
                                <span
                                  className="dot"
                                  style={{ background: statusColour(r.node_status) }}
                                  aria-label={r.node_status || "unknown"}
                                />
                                <div>
                                  <div className="replica-node">{r.node_id}</div>
                                  <div className="replica-zone">{r.location?.zone || "No zone"}</div>
                                </div>
                              </div>
                            </td>
                          );
                        })}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        </>
      )}
    </>
  );
}
