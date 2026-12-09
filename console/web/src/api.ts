// Fetch wrappers for the console's HTTP API. Every request sends the
// session cookie (credentials: "same-origin"); every mutation also sends
// the X-DFS-Console header the server requires as its CSRF defence. Any
// 401 means the session is gone: the unauthorized handler runs (it routes
// to /login) and the call rejects with an ApiError.

import type {
  ClusterStatusResponse,
  FileLayoutResponse,
  ListFilesResponse,
  ListRepairJobsResponse,
  UploadResult,
} from "./types";

/** A non-2xx answer, carrying the server's {"error": "..."} message. */
export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

let unauthorizedHandler: () => void = () => {
  if (window.location.pathname !== "/login") {
    window.location.assign("/login");
  }
};

/** Replaces what happens on a 401; the app routes with its router. */
export function setUnauthorizedHandler(fn: () => void): void {
  unauthorizedHandler = fn;
}

const MUTATION_HEADERS = { "X-DFS-Console": "1" };

async function request(path: string, init: RequestInit = {}): Promise<Response> {
  const res = await fetch(path, { ...init, credentials: "same-origin" });
  if (res.ok) {
    return res;
  }
  if (res.status === 401) {
    unauthorizedHandler();
  }
  throw new ApiError(res.status, await errorMessage(res));
}

async function errorMessage(res: Response): Promise<string> {
  try {
    const body = (await res.json()) as { error?: unknown };
    if (typeof body.error === "string" && body.error !== "") {
      return body.error;
    }
  } catch {
    // Not JSON: fall back to the status text.
  }
  return res.statusText || `HTTP ${res.status}`;
}

async function getJSON<T>(path: string): Promise<T> {
  const res = await request(path);
  return (await res.json()) as T;
}

function mutate(method: "POST" | "DELETE", path: string, body?: BodyInit): Promise<Response> {
  return request(path, { method, headers: MUTATION_HEADERS, body });
}

function query(params: Record<string, string | number | undefined>): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== "") {
      q.set(k, String(v));
    }
  }
  const s = q.toString();
  return s === "" ? "" : `?${s}`;
}

/** Logs in. Resolves false on a wrong password; the 401 does not route. */
export async function login(password: string): Promise<boolean> {
  const res = await fetch("/api/login", {
    method: "POST",
    credentials: "same-origin",
    headers: { ...MUTATION_HEADERS, "Content-Type": "application/json" },
    body: JSON.stringify({ password }),
  });
  if (res.ok) {
    return true;
  }
  if (res.status === 401) {
    return false;
  }
  throw new ApiError(res.status, await errorMessage(res));
}

/** Logs out. A stale session answers 401, which routes to /login too. */
export async function logout(): Promise<void> {
  await mutate("POST", "/api/logout");
}

/** Resolves when the session is valid; a 401 routes to /login. */
export async function checkSession(): Promise<void> {
  await request("/api/session");
}

export function getCluster(): Promise<ClusterStatusResponse> {
  return getJSON("/api/cluster");
}

export function listRepairs(opts: { status?: string; limit?: number } = {}): Promise<ListRepairJobsResponse> {
  return getJSON(`/api/repairs${query(opts)}`);
}

export function listFiles(
  opts: { prefix?: string; after?: string; limit?: number } = {},
): Promise<ListFilesResponse> {
  return getJSON(`/api/files${query(opts)}`);
}

export function getFileLayout(fileId: string): Promise<FileLayoutResponse> {
  return getJSON(`/api/files/${encodeURIComponent(fileId)}/layout`);
}

/** The URL that downloads a file (the browser sends the cookie). */
export function downloadUrl(fileId: string): string {
  return `/api/files/${encodeURIComponent(fileId)}/download`;
}

/** Upload progress: bytes of the request body sent so far, of total. */
export type UploadProgress = (sent: number, total: number) => void;

/**
 * Uploads a file as multipart/form-data (field "file", optional "name").
 * It uses XMLHttpRequest rather than fetch so onProgress can report the
 * request body as it is sent. Errors behave as for every other call: a
 * non-2xx answer rejects with an ApiError (413 over the size cap, 409 for
 * a taken name), and a 401 routes to /login.
 */
export function uploadFile(file: Blob, name?: string, onProgress?: UploadProgress): Promise<UploadResult> {
  const form = new FormData();
  if (name) {
    form.append("name", name);
  }
  form.append("file", file);

  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open("POST", "/api/files");
    // A same-origin XHR sends the session cookie, as credentials:
    // "same-origin" does for fetch; withCredentials stays false.
    for (const [k, v] of Object.entries(MUTATION_HEADERS)) {
      xhr.setRequestHeader(k, v);
    }
    if (onProgress) {
      xhr.upload.onprogress = (e) => onProgress(e.loaded, e.lengthComputable ? e.total : file.size);
    }
    xhr.onload = () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        try {
          resolve(JSON.parse(xhr.responseText) as UploadResult);
        } catch {
          reject(new ApiError(xhr.status, "Unreadable upload response."));
        }
        return;
      }
      if (xhr.status === 401) {
        unauthorizedHandler();
      }
      reject(new ApiError(xhr.status, xhrErrorMessage(xhr)));
    };
    xhr.onerror = () => reject(new Error("The upload failed: the console is unreachable."));
    xhr.onabort = () => reject(new Error("The upload was aborted."));
    xhr.send(form);
  });
}

function xhrErrorMessage(xhr: XMLHttpRequest): string {
  try {
    const body = JSON.parse(xhr.responseText) as { error?: unknown };
    if (typeof body.error === "string" && body.error !== "") {
      return body.error;
    }
  } catch {
    // Not JSON: fall back to the status text.
  }
  return xhr.statusText || `HTTP ${xhr.status}`;
}

export async function deleteFile(fileId: string): Promise<void> {
  await mutate("DELETE", `/api/files/${encodeURIComponent(fileId)}`);
}

export async function drainNode(nodeId: string): Promise<void> {
  await mutate("POST", `/api/nodes/${encodeURIComponent(nodeId)}/drain`);
}
