export interface VpcNetworkBinding {
  fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>;
  connect(address: string | { hostname: string; port: number }): Promise<Socket>;
}

export interface Env {
  VPC_NETWORK: VpcNetworkBinding;
  TARGET: string;
  TARGET_TYPE: string;
}

type TargetMode = "tcp" | "http" | "https";

function parseTargetMode(rawType: string | undefined): TargetMode | null {
  const normalized = rawType?.trim().toLowerCase();
  if (normalized === "tcp" || normalized === "raw tcp" || normalized === "raw_tcp") {
    return "tcp";
  }
  if (normalized === "http" || normalized === "https") {
    return normalized;
  }
  return null;
}

function stripScheme(target: string): string {
  return target.trim().replace(/^https?:\/\//i, "").replace(/\/+$/, "");
}

async function pumpTcpToWs(readable: ReadableStream<Uint8Array>, ws: WebSocket): Promise<void> {
  const reader = readable.getReader();
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        try {
          ws.close(1000, "TCP EOF");
        } catch {
          // WebSocket already closed
        }
        break;
      }
      if (value && value.byteLength > 0) {
        ws.send(value);
      }
    }
  } catch {
    try {
      ws.close(1011, "TCP read error");
    } catch {
      // WebSocket already closed
    }
  } finally {
    reader.releaseLock();
  }
}

async function handleTcpTunnel(
  request: Request,
  env: Env,
  ctx: ExecutionContext,
  target: string,
): Promise<Response> {
  if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
    return new Response("WebSocket upgrade required (use `cloudflared access tcp`).", {
      status: 426,
      headers: { Upgrade: "websocket" },
    });
  }

  let socket: Socket;
  try {
    socket = await env.VPC_NETWORK.connect(target);
  } catch (err) {
    const message = err instanceof Error ? err.message : "Failed to connect to target";
    return new Response(`Upstream TCP connect failed: ${message}`, { status: 502 });
  }

  const pair = new WebSocketPair();
  const client = pair[0];
  const server = pair[1];
  server.accept();
  // Workers with recent compatibility_date default WebSocketPair binaryType to "blob"
  (server as unknown as { binaryType?: string }).binaryType = "arraybuffer";

  const writer = socket.writable.getWriter();
  const encoder = new TextEncoder();
  let writeChain = Promise.resolve();

  const toBytes = async (data: unknown): Promise<Uint8Array> => {
    if (typeof data === "string") return encoder.encode(data);
    if (data instanceof Blob) return new Uint8Array(await data.arrayBuffer());
    return new Uint8Array(data as ArrayBuffer);
  };

  server.addEventListener("message", (event) => {
    const next = writeChain
      .then(() => toBytes(event.data))
      .then((payload) => {
        if (payload.byteLength > 0) return writer.write(payload);
      })
      .catch((err) => {
        const msg = err instanceof Error ? err.message : "TCP write error";
        try {
          server.close(1011, msg.slice(0, 120));
        } catch {
          // WebSocket already closed
        }
      });
    writeChain = next;
    ctx.waitUntil(next);
  });

  const closeUpstream = () => {
    ctx.waitUntil(
      writeChain
        .then(() => writer.close())
        .catch(() => {})
        .finally(() => socket.close().catch(() => {})),
    );
  };

  server.addEventListener("close", closeUpstream);
  server.addEventListener("error", closeUpstream);

  ctx.waitUntil(pumpTcpToWs(socket.readable, server));

  return new Response(null, { status: 101, webSocket: client });
}

async function handleHttpProxy(
  request: Request,
  env: Env,
  scheme: "http" | "https",
  target: string,
): Promise<Response> {
  const incoming = new URL(request.url);
  const upstreamUrl = `${scheme}://${target}${incoming.pathname}${incoming.search}`;

  const headers = new Headers(request.headers);
  headers.set("Host", target);
  if (!headers.has("X-Forwarded-Host")) {
    headers.set("X-Forwarded-Host", incoming.host);
  }
  if (!headers.has("X-Forwarded-Proto")) {
    headers.set("X-Forwarded-Proto", incoming.protocol.replace(":", ""));
  }
  const clientIp = headers.get("CF-Connecting-IP");
  if (clientIp && !headers.has("X-Forwarded-For")) {
    headers.set("X-Forwarded-For", clientIp);
  }

  const hasBody = request.method !== "GET" && request.method !== "HEAD";
  const upstreamReq = new Request(upstreamUrl, {
    method: request.method,
    headers,
    body: hasBody ? request.body : undefined,
    redirect: "manual",
    ...(hasBody ? { duplex: "half" } : {}),
  } as RequestInit);

  try {
    return await env.VPC_NETWORK.fetch(upstreamReq);
  } catch (err) {
    const message = err instanceof Error ? err.message : "Failed to reach upstream";
    return new Response(`Upstream ${scheme.toUpperCase()} request failed: ${message}`, {
      status: 502,
    });
  }
}

async function handleHealth(env: Env, mode: TargetMode, target: string): Promise<Response> {
  const started = Date.now();
  const timeoutMs = 5000;

  try {
    if (mode === "tcp") {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const socket = await Promise.race([
        (async () => {
          const s = await env.VPC_NETWORK.connect(target);
          if ("opened" in s && s.opened) {
            await s.opened;
          }
          return s;
        })(),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("TCP connect timed out")), timeoutMs);
        }),
      ]).finally(() => {
        if (timer !== undefined) clearTimeout(timer);
      });

      // VPC_NETWORK.connect() resolves before cloudflared dials the origin;
      // wait briefly to catch immediate connection_refused / tunnel-offline closes.
      const probeMs = 800;
      const reader = socket.readable?.getReader();
      let probeTimer: ReturnType<typeof setTimeout> | undefined;
      try {
        const checks: Promise<void>[] = [
          new Promise<void>((resolve) => {
            probeTimer = setTimeout(resolve, probeMs);
          }),
        ];
        if ("closed" in socket && socket.closed) {
          checks.push(
            socket.closed.then(
              () => {
                throw new Error("Upstream TCP connection closed");
              },
              (err) => {
                throw err instanceof Error ? err : new Error(String(err));
              },
            ),
          );
        }
        if (reader) {
          checks.push(
            reader.read().then((res) => {
              if (res.done) {
                throw new Error("Upstream TCP connection closed");
              }
            }),
          );
        }
        await Promise.race(checks);
      } finally {
        if (probeTimer !== undefined) clearTimeout(probeTimer);
        if (reader) {
          await reader.cancel().catch(() => {});
        }
        await socket.close().catch(() => {});
      }
    } else {
      await env.VPC_NETWORK.fetch(`${mode}://${target}/`, {
        method: "HEAD",
        redirect: "manual",
        signal: AbortSignal.timeout(timeoutMs),
      });
    }

    return Response.json({
      status: "ok",
      mode,
      target,
      reachable: true,
      latencyMs: Date.now() - started,
    });
  } catch (err) {
    const error = err instanceof Error ? err.message : "Upstream unreachable";
    return Response.json(
      {
        status: "error",
        mode,
        target,
        reachable: false,
        latencyMs: Date.now() - started,
        error,
      },
      { status: 502 },
    );
  }
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const target = env.TARGET ? stripScheme(env.TARGET) : "";
    if (!target) {
      return new Response("Missing TARGET env (expected host:port)", { status: 500 });
    }

    const mode = parseTargetMode(env.TARGET_TYPE);
    if (!mode) {
      return new Response("Invalid TARGET_TYPE env (expected tcp, http, or https)", {
        status: 500,
      });
    }

    const url = new URL(request.url);
    if (request.method === "GET" && url.pathname === "/__cttow/health") {
      return handleHealth(env, mode, target);
    }

    if (mode === "tcp") {
      return handleTcpTunnel(request, env, ctx, target);
    }

    return handleHttpProxy(request, env, mode, target);
  },
};
