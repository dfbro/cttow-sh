# CTToW (Cloudflare Tunnel to Workers)

[![Deploy to Cloudflare](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=https://github.com/dfbro/CTToW)

Expose private TCP or HTTP/HTTPS services behind a Cloudflare Tunnel on a `*.workers.dev` URL without owning a custom domain.

## How it works

- `TARGET_TYPE=tcp` (or `raw tcp`): upgrades incoming `cloudflared access tcp` WebSocket connections (`101 Switching Protocols`) and bridges binary frames bidirectionally to `env.VPC_NETWORK.connect(TARGET)`.
- `TARGET_TYPE=http` | `https`: reverse-proxies incoming requests (including headers and WebSocket upgrades) to `${TARGET_TYPE}://${TARGET}` via `env.VPC_NETWORK.fetch(...)`. Note: `https` requires a publicly trusted or Cloudflare Origin CA cert on the origin (`VPC_NETWORK.fetch` rejects self-signed certs; for local self-signed services behind `cloudflared`, use `TARGET_TYPE=http`).
- `GET /__cttow/health`: probes real upstream connectivity (`VPC_NETWORK.connect()` for `tcp`, `HEAD` `VPC_NETWORK.fetch()` for `http`/`https`, 5s timeout) and returns `200` (`reachable: true`) or `502` (`reachable: false`).

## Setup

1. Deploy via the **Deploy to Cloudflare** button above (or `npm install && npm run deploy`).
2. In Cloudflare Dashboard -> Worker **Settings**:
   - **Bindings** -> add **VPC Network** binding named `VPC_NETWORK` pointing to your Tunnel.
   - **Variables and Secrets** -> set `TARGET` (`host:port`) and `TARGET_TYPE` (`tcp`, `http`, or `https`).
   *(If you later push changes via Git/Wrangler, add `vpc_networks` to `wrangler.jsonc` so `wrangler deploy` doesn't clear Dashboard bindings.)*

## Client usage (TCP mode)

```bash
cloudflared access tcp --hostname https://<worker-name>.<subdomain>.workers.dev --url localhost:5432
```
