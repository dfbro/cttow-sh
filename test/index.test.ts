import test from "node:test";
import assert from "node:assert/strict";
import worker, { type Env } from "../src/index.ts";

class MockWebSocket {
  accepted = false;
  sent: Array<Uint8Array | string> = [];
  closedWith: { code?: number; reason?: string } | null = null;
  private listeners = new Map<string, Array<(event: any) => void>>();

  accept() {
    this.accepted = true;
  }

  send(data: Uint8Array | string) {
    this.sent.push(data);
  }

  close(code?: number, reason?: string) {
    this.closedWith = { code, reason };
    this.emit("close", { code, reason });
  }

  addEventListener(type: string, fn: (event: any) => void) {
    const list = this.listeners.get(type) ?? [];
    list.push(fn);
    this.listeners.set(type, list);
  }

  emit(type: string, event: any) {
    for (const fn of this.listeners.get(type) ?? []) {
      fn(event);
    }
  }
}

function makeCtx(): { ctx: ExecutionContext; pending: Promise<unknown>[] } {
  const pending: Promise<unknown>[] = [];
  const ctx = {
    waitUntil(p: Promise<unknown>) {
      pending.push(p);
    },
    passThroughOnException() {},
  } as unknown as ExecutionContext;
  return { ctx, pending };
}

test("returns 500 when TARGET is missing or TARGET_TYPE is invalid", async () => {
  const { ctx } = makeCtx();
  const dummyVpc = {} as Env["VPC_NETWORK"];

  const r1 = await worker.fetch(
    new Request("https://cttow.workers.dev/"),
    { VPC_NETWORK: dummyVpc, TARGET: "", TARGET_TYPE: "tcp" },
    ctx,
  );
  assert.equal(r1.status, 500);

  const r2 = await worker.fetch(
    new Request("https://cttow.workers.dev/"),
    { VPC_NETWORK: dummyVpc, TARGET: "127.0.0.1:80", TARGET_TYPE: "udp" },
    ctx,
  );
  assert.equal(r2.status, 500);
});

test("http/https mode proxies request via VPC_NETWORK.fetch", async () => {
  const { ctx } = makeCtx();
  let capturedUrl = "";
  let capturedMethod = "";
  let capturedHost = "";

  const env: Env = {
    TARGET: "10.0.0.5:8080",
    TARGET_TYPE: "http",
    VPC_NETWORK: {
      async fetch(input) {
        const req = input instanceof Request ? input : new Request(input);
        capturedUrl = req.url;
        capturedMethod = req.method;
        capturedHost = req.headers.get("Host") ?? "";
        return new Response("proxied-ok", { status: 201 });
      },
      async connect() {
        throw new Error("should not call connect in http mode");
      },
    },
  };

  const res = await worker.fetch(
    new Request("https://cttow.workers.dev/api/health?verbose=1", {
      method: "POST",
      headers: {
        "CF-Connecting-IP": "203.0.113.10",
        "X-Custom-Header": "abc",
      },
      body: "hi",
    }),
    env,
    ctx,
  );

  assert.equal(res.status, 201);
  assert.equal(await res.text(), "proxied-ok");
  assert.equal(capturedUrl, "http://10.0.0.5:8080/api/health?verbose=1");
  assert.equal(capturedMethod, "POST");
  assert.equal(capturedHost, "10.0.0.5:8080");
});

test("http/https mode returns 502 instead of 1101 when VPC_NETWORK.fetch throws", async () => {
  const { ctx } = makeCtx();
  const env: Env = {
    TARGET: "127.0.0.1:18443",
    TARGET_TYPE: "https",
    VPC_NETWORK: {
      async fetch() {
        throw new Error("TLS handshake failed: self signed certificate [CERTIFICATE_VERIFY_FAILED]");
      },
      async connect() {
        throw new Error("should not call connect");
      },
    },
  };

  const res = await worker.fetch(new Request("https://cttow.workers.dev/"), env, ctx);
  assert.equal(res.status, 502);
  assert.match(await res.text(), /Upstream HTTPS request failed:.*CERTIFICATE_VERIFY_FAILED/);
});

test("health endpoint probes real TCP connection in tcp mode (200 ok / 502 unreachable)", async () => {
  const { ctx } = makeCtx();
  let closed = false;

  const okEnv: Env = {
    TARGET: "127.0.0.1:5432",
    TARGET_TYPE: "tcp",
    VPC_NETWORK: {
      async fetch() {
        throw new Error("should not call fetch");
      },
      async connect(addr) {
        assert.equal(addr, "127.0.0.1:5432");
        return {
          async close() {
            closed = true;
          },
        } as unknown as Socket;
      },
    },
  };

  const okRes = await worker.fetch(new Request("https://cttow.workers.dev/__cttow/health"), okEnv, ctx);
  assert.equal(okRes.status, 200);
  const okBody = (await okRes.json()) as Record<string, unknown>;
  assert.equal(okBody.status, "ok");
  assert.equal(okBody.mode, "tcp");
  assert.equal(okBody.target, "127.0.0.1:5432");
  assert.equal(okBody.reachable, true);
  assert.equal(typeof okBody.latencyMs, "number");
  assert.equal(closed, true);

  const failEnv: Env = {
    TARGET: "127.0.0.1:5432",
    TARGET_TYPE: "tcp",
    VPC_NETWORK: {
      async fetch() {
        throw new Error("should not call fetch");
      },
      async connect() {
        throw new Error("ECONNREFUSED");
      },
    },
  };

  const failRes = await worker.fetch(new Request("https://cttow.workers.dev/__cttow/health"), failEnv, ctx);
  assert.equal(failRes.status, 502);
  const failBody = (await failRes.json()) as Record<string, unknown>;
  assert.equal(failBody.status, "error");
  assert.equal(failBody.reachable, false);
  assert.equal(failBody.error, "ECONNREFUSED");

  const lazyCloseEnv: Env = {
    TARGET: "127.0.0.1:59999",
    TARGET_TYPE: "tcp",
    VPC_NETWORK: {
      async fetch() {
        throw new Error("should not call fetch");
      },
      async connect() {
        return {
          opened: Promise.resolve({ remoteAddress: "127.0.0.1:59999" }),
          closed: Promise.resolve(),
          async close() {},
        } as unknown as Socket;
      },
    },
  };

  const lazyCloseRes = await worker.fetch(
    new Request("https://cttow.workers.dev/__cttow/health"),
    lazyCloseEnv,
    ctx,
  );
  assert.equal(lazyCloseRes.status, 502);
  const lazyCloseBody = (await lazyCloseRes.json()) as Record<string, unknown>;
  assert.equal(lazyCloseBody.reachable, false);
  assert.equal(lazyCloseBody.error, "Upstream TCP connection closed");
});

test("health endpoint probes upstream via HEAD fetch in http/https mode", async () => {
  const { ctx } = makeCtx();
  let probedUrl = "";
  let probedMethod = "";

  const env: Env = {
    TARGET: "10.0.0.5:8443",
    TARGET_TYPE: "https",
    VPC_NETWORK: {
      async fetch(input, init) {
        probedUrl = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
        probedMethod = init?.method ?? "GET";
        return new Response(null, { status: 405 });
      },
      async connect() {
        throw new Error("should not call connect");
      },
    },
  };

  const res = await worker.fetch(new Request("https://cttow.workers.dev/__cttow/health"), env, ctx);
  assert.equal(res.status, 200);
  assert.equal(probedUrl, "https://10.0.0.5:8443/");
  assert.equal(probedMethod, "HEAD");
});

test("http/https mode forwards X-Forwarded-* and Upgrade headers for WebSocket", async () => {
  const { ctx } = makeCtx();
  let forwardedHeaders!: Headers;

  const env: Env = {
    TARGET: "10.0.0.5:8443",
    TARGET_TYPE: "https",
    VPC_NETWORK: {
      async fetch(input) {
        const req = input instanceof Request ? input : new Request(input);
        forwardedHeaders = req.headers;
        return new Response("ws-upgrade-proxied", { status: 200 });
      },
      async connect() {
        throw new Error("unused");
      },
    },
  };

  await worker.fetch(
    new Request("https://cttow.workers.dev/ws", {
      headers: {
        Upgrade: "websocket",
        Connection: "Upgrade",
        "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
        "CF-Connecting-IP": "198.51.100.7",
      },
    }),
    env,
    ctx,
  );

  assert.equal(forwardedHeaders.get("Upgrade"), "websocket");
  assert.equal(forwardedHeaders.get("X-Forwarded-Host"), "cttow.workers.dev");
  assert.equal(forwardedHeaders.get("X-Forwarded-Proto"), "https");
  assert.equal(forwardedHeaders.get("X-Forwarded-For"), "198.51.100.7");
});

test("tcp mode rejects non-websocket requests with 426", async () => {
  const { ctx } = makeCtx();
  const env: Env = {
    TARGET: "127.0.0.1:22",
    TARGET_TYPE: "raw tcp",
    VPC_NETWORK: {
      async fetch() {
        throw new Error("should not call fetch");
      },
      async connect() {
        throw new Error("should not connect without ws");
      },
    },
  };

  const res = await worker.fetch(new Request("https://cttow.workers.dev/"), env, ctx);
  assert.equal(res.status, 426);
});

test("tcp mode returns 502 when upstream connect fails", async () => {
  const { ctx } = makeCtx();
  const env: Env = {
    TARGET: "127.0.0.1:22",
    TARGET_TYPE: "tcp",
    VPC_NETWORK: {
      async fetch() {
        throw new Error("unused");
      },
      async connect() {
        throw new Error("connection refused");
      },
    },
  };

  const res = await worker.fetch(
    new Request("https://cttow.workers.dev/", { headers: { Upgrade: "websocket" } }),
    env,
    ctx,
  );
  assert.equal(res.status, 502);
});

test("tcp mode bridges WebSocket binary frames and TCP stream bidirectionally", async () => {
  const clientWs = new MockWebSocket();
  const serverWs = new MockWebSocket();
  (globalThis as any).WebSocketPair = function () {
    return { 0: clientWs, 1: serverWs };
  };

  // Patch Response to allow status 101 with webSocket in Node test runtime
  const OrigResponse = globalThis.Response;
  (globalThis as any).Response = class extends OrigResponse {
    constructor(body: BodyInit | null, init?: ResponseInit & { webSocket?: unknown }) {
      if (init?.status === 101) {
        super(null, { status: 200 });
        Object.defineProperty(this, "status", { value: 101 });
        Object.defineProperty(this, "webSocket", { value: init.webSocket });
      } else {
        super(body, init);
      }
    }
  };

  try {
    const writtenToTcp: Uint8Array[] = [];
    let tcpClosed = false;
    let tcpReadableController!: ReadableStreamDefaultController<Uint8Array>;

    const readable = new ReadableStream<Uint8Array>({
      start(controller) {
        tcpReadableController = controller;
      },
    });

    const writable = new WritableStream<Uint8Array>({
      write(chunk) {
        writtenToTcp.push(chunk);
      },
      close() {
        tcpClosed = true;
      },
    });

    const env: Env = {
      TARGET: "127.0.0.1:5432",
      TARGET_TYPE: "tcp",
      VPC_NETWORK: {
        async fetch() {
          throw new Error("unused");
        },
        async connect(addr) {
          assert.equal(addr, "127.0.0.1:5432");
          return {
            readable,
            writable,
            closed: Promise.resolve(),
            async close() {
              tcpClosed = true;
            },
          } as unknown as Socket;
        },
      },
    };

    const { ctx, pending } = makeCtx();
    const res = await worker.fetch(
      new Request("https://cttow.workers.dev/", { headers: { Upgrade: "websocket" } }),
      env,
      ctx,
    );

    assert.equal(res.status, 101);
    assert.equal(serverWs.accepted, true);

    const payload = new Uint8Array([1, 2, 3, 4]);
    serverWs.emit("message", { data: payload.buffer });
    const blobPayload = new Uint8Array([5, 6, 7]);
    serverWs.emit("message", { data: new Blob([blobPayload]) });
    await new Promise((r) => setTimeout(r, 20));
    assert.deepEqual(writtenToTcp, [payload, blobPayload]);

    const serverBanner = new TextEncoder().encode("SSH-2.0-OpenSSH\r\n");
    tcpReadableController.enqueue(serverBanner);
    tcpReadableController.close();

    await Promise.all(pending);
    assert.deepEqual(serverWs.sent, [serverBanner]);
    assert.equal(serverWs.closedWith?.code, 1000);
    assert.equal(tcpClosed, true);
  } finally {
    globalThis.Response = OrigResponse;
    delete (globalThis as any).WebSocketPair;
  }
});
