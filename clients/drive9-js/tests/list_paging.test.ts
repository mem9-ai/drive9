import { describe, expect, it } from "vitest";
import { Client, StatusError } from "../src/index.js";
import { setupServer } from "msw/node";
import { http, HttpResponse } from "msw";

const server = setupServer();
server.listen({ onUnhandledRequest: "error" });

function page(start: number, all: string[], size: number): Record<string, unknown> {
  const end = Math.min(start + size, all.length);
  const body: Record<string, unknown> = {
    entries: all.slice(start, end).map((name) => ({ name, size: 0, isDir: false })),
  };
  if (end < all.length) body.next = all[end - 1];
  return body;
}

describe("list paging", () => {
  it("walks a directory the server refuses to return in one response", async () => {
    const all = ["a", "b", "c", "d", "e"];
    const queries: string[] = [];
    server.use(
      http.get("http://localhost:9009/v1/fs/big/", ({ request }) => {
        const params = new URL(request.url).searchParams;
        queries.push(params.toString());
        if (!params.get("limit")) {
          // The server bounds one response and refuses an over-large directory.
          return HttpResponse.json(
            { error: "directory has more entries than one response carries (10000)" },
            { status: 413 }
          );
        }
        expect(params.get("limit")).toBe("10000");
        const after = params.get("after") ?? "";
        return HttpResponse.json(page(after ? all.indexOf(after) + 1 : 0, all, 2));
      })
    );

    const entries = await new Client("http://localhost:9009", "test-key").list("/big/");
    expect(entries.map((e) => e.name)).toEqual(all);
    // One refused unpaged request, then one page per two entries.
    expect(queries.length).toBe(1 + 3);
  });

  it("follows a cursor a bare response already carries", async () => {
    server.use(
      http.get("http://localhost:9009/v1/fs/prefix/", ({ request }) => {
        const params = new URL(request.url).searchParams;
        if (!params.get("after")) {
          return HttpResponse.json({ entries: [{ name: "a", size: 0, isDir: false }], next: "a" });
        }
        expect(params.get("limit")).toBe("10000");
        return HttpResponse.json({ entries: [{ name: "b", size: 0, isDir: false }] });
      })
    );

    const entries = await new Client("http://localhost:9009", "test-key").list("/prefix/");
    expect(entries.map((e) => e.name)).toEqual(["a", "b"]);
  });

  it("refuses to spin on a repeated cursor", async () => {
    let hits = 0;
    server.use(
      http.get("http://localhost:9009/v1/fs/loop/", () => {
        // Cap the fake so a walk that stopped detecting the repeat fails here
        // instead of looping.
        if (++hits > 3) return new HttpResponse('{"error":"walk did not stop"}', { status: 500 });
        return HttpResponse.json({ entries: [], next: "a" });
      })
    );

    await expect(new Client("http://localhost:9009", "test-key").list("/loop/")).rejects.toThrow(
      /repeated the cursor/
    );
  });

  it("refuses a cycle that revisits an earlier cursor", async () => {
    // a -> b -> a: no step repeats its own predecessor, so only remembering
    // every cursor accepted so far ends the walk.
    let hits = 0;
    server.use(
      http.get("http://localhost:9009/v1/fs/cycle/", ({ request }) => {
        if (++hits > 4) return new HttpResponse('{"error":"walk did not stop"}', { status: 500 });
        const after = new URL(request.url).searchParams.get("after") ?? "";
        return HttpResponse.json({ entries: [], next: after === "a" ? "b" : "a" });
      })
    );

    await expect(new Client("http://localhost:9009", "test-key").list("/cycle/")).rejects.toThrow(
      /repeated the cursor/
    );
  });

  it("refuses a layer-view walk that repeats next_cursor", async () => {
    const layerId = "layer_01j8z6kh2m9q7w3r5t6y8v0p1a";
    let hits = 0;
    server.use(
      http.get(`http://localhost:9009/v1/views/${layerId}/v1/fs/dir/`, () => {
        if (++hits > 3) return new HttpResponse('{"error":"walk did not stop"}', { status: 500 });
        return HttpResponse.json({ entries: [], next_cursor: "c2" });
      })
    );

    const vc = new Client("http://localhost:9009", "test-key").withView({ layerId });
    await expect(vc.list("/dir/")).rejects.toThrow(/repeated the cursor/);
  });

  it("refuses a layer-view cycle that revisits an earlier next_cursor", async () => {
    // c2 -> c3 -> c2: no view cursor repeats its own predecessor.
    const layerId = "layer_01j8z6kh2m9q7w3r5t6y8v0p1a";
    let hits = 0;
    server.use(
      http.get(`http://localhost:9009/v1/views/${layerId}/v1/fs/cycle/`, ({ request }) => {
        if (++hits > 4) return new HttpResponse('{"error":"walk did not stop"}', { status: 500 });
        const cursor = new URL(request.url).searchParams.get("cursor") ?? "";
        return HttpResponse.json({ entries: [], next_cursor: cursor === "c2" ? "c3" : "c2" });
      })
    );

    const vc = new Client("http://localhost:9009", "test-key").withView({ layerId });
    await expect(vc.list("/cycle/")).rejects.toThrow(/repeated the cursor/);
  });

  it("does not restart a walk that a bare cursor already escalated", async () => {
    let hits = 0;
    server.use(
      http.get("http://localhost:9009/v1/fs/escalated/", ({ request }) => {
        hits++;
        const params = new URL(request.url).searchParams;
        if (!params.get("after")) {
          return HttpResponse.json({ entries: [{ name: "a", size: 0, isDir: false }], next: "a" });
        }
        return new HttpResponse('{"error":"the page behind the cursor was refused"}', { status: 413 });
      })
    );

    const err = await new Client("http://localhost:9009", "test-key")
      .list("/escalated/")
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StatusError);
    expect((err as StatusError).statusCode).toBe(413);
    // One bare request and the page it pointed at: no restart from the top.
    expect(hits).toBe(2);
  });

  it("does not retry anything but a 413", async () => {
    let hits = 0;
    server.use(
      http.get("http://localhost:9009/v1/fs/missing/", () => {
        hits++;
        return new HttpResponse('{"error":"not found"}', { status: 404 });
      })
    );

    const err = await new Client("http://localhost:9009", "test-key")
      .list("/missing/")
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StatusError);
    expect((err as StatusError).statusCode).toBe(404);
    expect(hits).toBe(1);
  });

  it("does not restart a layer-view walk that a cursor escalated", async () => {
    const layerId = "layer_01j8z6kh2m9q7w3r5t6y8v0p1a";
    let hits = 0;
    server.use(
      http.get(`http://localhost:9009/v1/views/${layerId}/v1/fs/dir/`, ({ request }) => {
        hits++;
        if (!new URL(request.url).searchParams.get("cursor")) {
          return HttpResponse.json({ entries: [], next_cursor: "c2" });
        }
        return new HttpResponse('{"error":"the page behind the cursor was refused"}', { status: 413 });
      })
    );

    const vc = new Client("http://localhost:9009", "test-key").withView({ layerId });
    const err = await vc.list("/dir/").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StatusError);
    expect((err as StatusError).statusCode).toBe(413);
    expect(hits).toBe(2);
  });

  it("still surfaces a 413 it cannot page past", async () => {
    let hits = 0;
    server.use(
      http.get("http://localhost:9009/v1/fs/denied/", ({ request }) => {
        if (++hits > 4) return new HttpResponse('{"error":"walk did not stop"}', { status: 500 });
        const params = new URL(request.url).searchParams;
        if (!params.get("limit")) {
          return HttpResponse.json({ error: "directory has more entries" }, { status: 413 });
        }
        return HttpResponse.json({ error: "still too large" }, { status: 413 });
      })
    );

    const err = await new Client("http://localhost:9009", "test-key")
      .list("/denied/")
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(StatusError);
    expect((err as StatusError).statusCode).toBe(413);
  });
});
