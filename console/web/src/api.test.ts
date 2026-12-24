import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, deleteFile, getCluster, login, logout, setUnauthorizedHandler } from "./api";

function respond(status: number, body?: unknown): Response {
  return new Response(body === undefined ? null : JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

describe("api", () => {
  const fetchMock = vi.fn<typeof fetch>();
  const onUnauthorized = vi.fn();

  beforeEach(() => {
    vi.stubGlobal("fetch", fetchMock);
    setUnauthorizedHandler(onUnauthorized);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    fetchMock.mockReset();
    onUnauthorized.mockReset();
  });

  it("reads send the cookie and no CSRF header", async () => {
    fetchMock.mockResolvedValue(respond(200, { storage_nodes: [] }));
    await expect(getCluster()).resolves.toEqual({ storage_nodes: [] });
    const [path, init] = fetchMock.mock.calls[0];
    expect(path).toBe("/api/cluster");
    expect(init?.credentials).toBe("same-origin");
    expect(init?.headers).toBeUndefined();
  });

  it("mutations send the CSRF header", async () => {
    fetchMock.mockResolvedValue(respond(204));
    await deleteFile("f/1");
    const [path, init] = fetchMock.mock.calls[0];
    expect(path).toBe("/api/files/f%2F1");
    expect(init).toMatchObject({
      method: "DELETE",
      credentials: "same-origin",
      headers: { "X-DFS-Console": "1" },
    });
  });

  it("a 401 routes to login and rejects", async () => {
    fetchMock.mockResolvedValue(respond(401, { error: "unauthorized" }));
    await expect(getCluster()).rejects.toEqual(new ApiError(401, "unauthorized"));
    expect(onUnauthorized).toHaveBeenCalledOnce();
  });

  it("a 401 from logout routes to login too", async () => {
    fetchMock.mockResolvedValue(respond(401, { error: "unauthorized" }));
    await expect(logout()).rejects.toBeInstanceOf(ApiError);
    expect(onUnauthorized).toHaveBeenCalledOnce();
  });

  it("other errors carry the server message and do not route", async () => {
    fetchMock.mockResolvedValue(respond(503, { error: "metadata unavailable" }));
    await expect(getCluster()).rejects.toMatchObject({ status: 503, message: "metadata unavailable" });
    expect(onUnauthorized).not.toHaveBeenCalled();
  });

  it("a wrong password resolves false without routing", async () => {
    fetchMock.mockResolvedValue(respond(401, { error: "unauthorized" }));
    await expect(login("nope")).resolves.toBe(false);
    expect(onUnauthorized).not.toHaveBeenCalled();
    const [, init] = fetchMock.mock.calls[0];
    expect(init).toMatchObject({ method: "POST", headers: { "X-DFS-Console": "1" } });
    expect(JSON.parse(init?.body as string)).toEqual({ password: "nope" });
  });
});
