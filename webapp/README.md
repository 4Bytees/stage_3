# Stage 3 Webapp — Distributed Search & Live Telemetry Console

React 18 + strict TypeScript + Vite + Tailwind CSS frontend for the `4bytees/stage_3` public search
API. It runs strictly against the public Nginx gateway (`gateway:80` in Docker Compose or
`http://localhost:7000` in local Vite dev mode) and never touches internal worker endpoints.

## Running with Docker Compose (`--profile ui`)

The `webapp` service is registered under `profiles: ["ui"]` in:

- `deploy/local/design-a/docker-compose.yml`
- `deploy/local/design-b/docker-compose.yml`
- `deploy/cluster/design-a/docker-compose.node1.yml`
- `deploy/cluster/design-b/docker-compose.node1.yml`

By default, `docker compose up -d` starts **without** the `webapp` container so automated
benchmarks and chaos experiments run with zero UI overhead. To include the web interface on port
`3000`:

```text
# Local Design A or Design B (from deploy/local/design-a or deploy/local/design-b)
docker compose --profile ui up -d --build

# Multi-host node1 (from deploy/cluster/design-a or deploy/cluster/design-b)
docker compose --env-file .env.node1.example -f docker-compose.node1.yml --profile ui up -d --build
```

Then open `http://localhost:3000` (or `http://<node1-host>:3000`).

## Local development (Vite)

Start a cluster or gateway listening on `http://localhost:7000`, then run:

```text
cd webapp
npm ci
npm run dev
```

Vite serves the app on `http://localhost:5173` and proxies `/api/*` to `http://localhost:7000/*`
(override target via `VITE_GATEWAY_TARGET`).

## Strict `/api` security allowlist (`webapp/nginx.conf`)

The container's Nginx server enforces a strict allowlist under `/api`, forwarding only `GET`
requests to `http://gateway:80` and preserving `X-Request-Id`, `X-Node-Id`, `X-Worker-Id`,
`X-Node-Host`, and `X-Served-Version`:

| Webapp route | Proxied target | Behavior |
|---|---|---|
| `GET /api/search` | `http://gateway:80/search` | Public inverted-index search |
| `GET /api/search/filters` | `http://gateway:80/search/filters` | Live indexed language & year facets |
| `GET /api/books/{id}` | `http://gateway:80/books/{id}` | Direct book metadata lookup |
| `GET /api/gateway/health` | `http://gateway:80/gateway/health` | Gateway liveness check |
| Any other `/api*` path | Denied (`403`) | Blocked at webapp Nginx before reaching gateway |

## Quality checks

```text
cd webapp
npm run typecheck
npm run lint
npm test
npm run build
```

Standalone container build from repository root:

```text
docker build -f webapp/Dockerfile -t 4bytees/webapp .
```
