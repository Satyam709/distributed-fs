import { useEffect, useRef, useState, type ChangeEvent } from "react";
import { Link } from "react-router";
import { ApiError, deleteFile, downloadUrl, listFiles, uploadFile } from "../api";
import { bytes, toNumber } from "../format";
import type { FileInfo } from "../types";

/** Rows per page. */
const PAGE_SIZE = 50;
/** Typing pause before the prefix search runs. */
const SEARCH_DEBOUNCE_MS = 250;

type Upload =
  | { state: "idle" }
  | { state: "sending"; name: string; sent: number; total: number }
  | { state: "done"; message: string }
  | { state: "error"; message: string };

export default function Files() {
  const [prefixInput, setPrefixInput] = useState("");
  const [prefix, setPrefix] = useState("");
  // The `after` token of every page visited so far; the last is the
  // current page. The first page's token is "".
  const [tokens, setTokens] = useState<string[]>([""]);
  const [files, setFiles] = useState<FileInfo[]>([]);
  const [nextToken, setNextToken] = useState("");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [reload, setReload] = useState(0);
  const [upload, setUpload] = useState<Upload>({ state: "idle" });
  const [busyId, setBusyId] = useState("");
  const fileInput = useRef<HTMLInputElement>(null);

  const after = tokens[tokens.length - 1];

  useEffect(() => {
    const t = setTimeout(() => {
      setPrefix(prefixInput);
      setTokens([""]);
    }, SEARCH_DEBOUNCE_MS);
    return () => clearTimeout(t);
  }, [prefixInput]);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    listFiles({ prefix, after, limit: PAGE_SIZE })
      .then((res) => {
        if (cancelled) return;
        setFiles(res.files);
        setNextToken(res.next_page_token);
        setError("");
      })
      .catch((err: unknown) => {
        if (!cancelled) setError(err instanceof Error ? err.message : "Cannot list files.");
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [prefix, after, reload]);

  // A delete can empty the last page: step back to the previous one.
  useEffect(() => {
    if (!loading && !error && files.length === 0 && tokens.length > 1) {
      setTokens((t) => t.slice(0, -1));
    }
  }, [loading, error, files, tokens]);

  const onPick = (e: ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    e.target.value = "";
    if (!file) return;
    setUpload({ state: "sending", name: file.name, sent: 0, total: file.size });
    uploadFile(file, undefined, (sent, total) =>
      setUpload({ state: "sending", name: file.name, sent, total }),
    )
      .then((res) => {
        setUpload({
          state: "done",
          message: `Uploaded ${res.file_name} (${bytes(res.total_size)}, ${res.chunks_total} chunk${res.chunks_total === 1 ? "" : "s"}).`,
        });
        setReload((n) => n + 1);
      })
      .catch((err: unknown) => setUpload({ state: "error", message: uploadErrorMessage(err, file.name) }));
  };

  const onDelete = (f: FileInfo) => {
    if (!window.confirm(`Delete "${f.file_name}"? This cannot be undone.`)) return;
    setBusyId(f.file_id);
    deleteFile(f.file_id)
      .then(() => setReload((n) => n + 1))
      .catch((err: unknown) => setError(err instanceof Error ? err.message : "Cannot delete the file."))
      .finally(() => setBusyId(""));
  };

  const sending = upload.state === "sending";

  return (
    <>
      <div className="page-head">
        <h1 className="page-title">Files</h1>
      </div>
      <div className="toolbar">
        <input
          type="search"
          className="input"
          placeholder="Search by name prefix"
          aria-label="Search files by name prefix"
          value={prefixInput}
          onChange={(e) => setPrefixInput(e.target.value)}
        />
        <input ref={fileInput} type="file" hidden onChange={onPick} />
        <button
          type="button"
          className="button primary"
          disabled={sending}
          onClick={() => fileInput.current?.click()}
        >
          Upload file
        </button>
      </div>

      {upload.state === "sending" && (
        <div className="panel notice upload" role="status">
          <div className="upload-label">
            <span>Uploading {upload.name}</span>
            <span className="num muted">
              {bytes(upload.sent)} / {bytes(upload.total)}
            </span>
          </div>
          <progress max={Math.max(upload.total, 1)} value={upload.sent} />
          {upload.total > 0 && upload.sent >= upload.total && (
            <div className="muted">Storing chunks in the cluster…</div>
          )}
        </div>
      )}
      {upload.state === "done" && (
        <div className="panel notice upload done" role="status">
          {upload.message}
        </div>
      )}
      {upload.state === "error" && (
        <div className="panel notice upload error" role="alert">
          {upload.message}
        </div>
      )}

      {error && (
        <div className="panel notice error" role="alert">
          {error}
        </div>
      )}

      <section className="panel flush">
        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>Name</th>
                <th className="right">Size</th>
                <th className="right">Chunks</th>
                <th>Status</th>
                <th>Created</th>
                <th aria-label="Actions" />
              </tr>
            </thead>
            <tbody>
              {files.map((f) => (
                <tr key={f.file_id}>
                  <td className="wrap">
                    <Link to={`/files/${encodeURIComponent(f.file_id)}`}>{f.file_name}</Link>
                  </td>
                  <td className="right num">{bytes(toNumber(f.file_size))}</td>
                  <td className="right num">{f.chunk_ids.length}</td>
                  <td className="muted">{f.status}</td>
                  <td className="num muted">{createdAt(f.created_at)}</td>
                  <td className="right">
                    <div className="actions">
                      <a className="button quiet" href={downloadUrl(f.file_id)} download={f.file_name}>
                        Download
                      </a>
                      <button
                        type="button"
                        className="button quiet danger"
                        disabled={busyId === f.file_id}
                        onClick={() => onDelete(f)}
                      >
                        Delete
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {!loading && files.length === 0 && !error && (
          <div className="empty">
            {prefix ? `No files start with "${prefix}".` : "No files yet. Upload one to see how it is chunked and replicated."}
          </div>
        )}
        <div className="pager">
          <button
            type="button"
            className="button"
            disabled={tokens.length <= 1 || loading}
            onClick={() => setTokens((t) => t.slice(0, -1))}
          >
            Previous
          </button>
          <span className="muted num">Page {tokens.length}</span>
          <button
            type="button"
            className="button"
            disabled={nextToken === "" || loading}
            onClick={() => setTokens((t) => [...t, nextToken])}
          >
            Next
          </button>
        </div>
      </section>
    </>
  );
}

/** FileInfo.created_at is in Unix seconds; 0 when unknown. */
function createdAt(v: string): string {
  const s = toNumber(v);
  return s === 0 ? "—" : new Date(s * 1000).toLocaleString();
}

function uploadErrorMessage(err: unknown, name: string): string {
  if (err instanceof ApiError) {
    if (err.status === 413) return `${name} is larger than the console's upload limit (${err.message}).`;
    if (err.status === 409) return `A file named ${name} already exists.`;
  }
  return err instanceof Error ? `Upload of ${name} failed: ${err.message}` : `Upload of ${name} failed.`;
}
