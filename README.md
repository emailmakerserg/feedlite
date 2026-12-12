# FeedLite

Minimalist, self-hosted RSS/Atom feed reader with a real-time web UI and **zero runtime npm dependencies**. Built on Node.js 20+.

![FeedLite dashboard](docs/screenshot.png)

## Features

- **RSS & Atom subscriptions:** add, refresh, pause, and remove feeds with per-feed fetch policies and entry tracking.
- **Fault-tolerant fan-out polling:** concurrent feed fetching with bounded concurrency pool and periodic watchdog scheduling so one slow or failing feed never blocks others.
- **Live web UI:** built-in dark-themed dashboard synchronized in real time over Server-Sent Events (SSE) — no build step, no frontend bundler, no CDN requests.
- **Pluggable storage:** runs out of the box with an in-memory store, or persists state to PostgreSQL (`DATABASE_URL`).
- **Optional authentication:** token/header auth support for multi-user or public deployments.

## Tech Stack

- **Runtime:** Node.js 20+ (CommonJS, zero runtime dependencies)
- **HTTP & Realtime:** built-in `node:http` + Server-Sent Events (SSE)
- **Storage:** in-memory store (default) or PostgreSQL (`world/store-pg.js`)
- **Frontend:** vanilla HTML / CSS / JS (`public/index.html`, `public/mirror.js`, `public/skins.js`)
- **Testing:** built-in `node:test` + `node:assert`

## Deployment & Resource Requirements

Because FeedLite has zero external dependencies and no frontend build pipeline, its resource footprint is minimal:

| Tier | CPU | RAM | Disk | Typical Workload |
|---|---|---|---|---|
| **Minimum (personal)** | 1 vCPU (shared) | 128–256 MB | 50 MB | Up to ~50 feeds, single user, in-memory or lightweight DB |
| **Recommended (small team)** | 1 vCPU | 512 MB | 1 GB+ | 100–500 feeds with PostgreSQL persistence and frequent polling |

- **OS:** Linux (Ubuntu/Debian/Alpine), macOS, or Windows with Node.js 20+.
- **Network:** outbound HTTP/HTTPS access to subscribed feed URLs; reverse proxy (nginx/Caddy) recommended for TLS in production.

## Quick Start

```bash
node main.js
# Open http://127.0.0.1:3000
```

Configure port or host via environment variables (`PORT`, `HOST`, optional `DATABASE_URL`).

## Demo Data

Start the server and populate sample feeds and entries in one command:

```bash
npm start
# In another terminal:
npm run demo
```

See [examples/seed-demo.js](examples/seed-demo.js) for the demo template and API calls.

## Architecture

- `main.js` & `assembly.js` — composition root wiring storage, domain services, background loops, and HTTP transport.
- `feeds/` — core feed domain (`feed.js`, `policy.js`, `vocabulary.js`, `index.js`), decoupled from HTTP and UI.
- `components/` — reusable concurrency pool, periodic watchdog loop, and fault-tolerant fan-out aggregator.
- `frame/` — lightweight state-tree and SSE UI-mirroring layer (`process-tree.js`, `ui-mirroring.js`, `bridge.js`, `action-spec.js`).
- `transport/web-server.js` & `public/` — HTTP API, SSE stream, and zero-build web interface.
- `world/` — storage adapters (in-memory and PostgreSQL) and auth adapter.

## Tests

```bash
npm test
```

## License

AGPL-3.0-only (`LICENSE`).
