// examples/seed-demo.js — seeds a running FeedLite instance with demo feeds, entries, and states
const http = require('node:http');

const BASE_URL = (process.env.BASE_URL || 'http://127.0.0.1:4400').replace(/\/$/, '');
const TOKEN = process.env.OPERATOR_TOKEN || '';

const DEMO_FEEDS = [
  {
    slug: 'systems-engineering',
    title: 'Systems Engineering Weekly',
    blockRule: 'sponsored',
    etag: '"sew-2026-04"',
    items: [
      {
        guid: 'sew-101',
        title: 'Designing Zero-Dependency HTTP Services in Node.js 20',
        link: 'https://engineering.example.org/zero-dep-node',
      },
      {
        guid: 'sew-102',
        title: 'Deterministic Testing with Virtual Clocks and Fault Injection',
        link: 'https://engineering.example.org/virtual-clocks',
      },
      {
        guid: 'sew-ad-1',
        title: '[Sponsored] Cloud Widgets 50% Off',
        link: 'https://engineering.example.org/sponsored-widgets',
      },
    ],
  },
  {
    slug: 'postgres-internals',
    title: 'PostgreSQL Internals Digest',
    blockRule: '',
    etag: '"pg-2026-14"',
    items: [
      {
        guid: 'pg-201',
        title: 'Understanding JSONB Indexing and MVCC Visibility',
        link: 'https://pgdigest.example.org/jsonb-mvcc',
      },
      {
        guid: 'pg-202',
        title: 'Tuning Connection Pools for High-Throughput Workloads',
        link: 'https://pgdigest.example.org/connection-pools',
      },
    ],
  },
  {
    slug: 'frontend-minimalism',
    title: 'Minimalist Web Architecture',
    blockRule: '',
    etag: '"mwa-2026-09"',
    pauseAfterSeed: true,
    items: [
      {
        guid: 'mwa-301',
        title: 'Server-Sent Events vs WebSockets for Live Dashboards',
        link: 'https://minimalweb.example.org/sse-vs-ws',
      },
    ],
  },
  {
    slug: 'distributed-notes',
    title: 'Distributed Systems Notes',
    blockRule: '',
    simulateError: true,
    items: [],
  },
];

function renderRss(feed) {
  const itemsXml = feed.items
    .map(
      item => `    <item>
      <guid>${item.guid}</guid>
      <title>${item.title}</title>
      <link>${item.link}</link>
    </item>`,
    )
    .join('\n');
  return `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>${feed.title}</title>
${itemsXml}
  </channel>
</rss>`;
}

function startMockRssServer() {
  const byPath = new Map(DEMO_FEEDS.map(f => [`/feeds/${f.slug}.xml`, f]));
  const server = http.createServer((req, res) => {
    const feed = byPath.get(req.url);
    if (!feed) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }
    if (feed.simulateError) {
      res.writeHead(503, { 'Content-Type': 'text/plain' });
      res.end('Upstream temporarily unavailable');
      return;
    }
    if (req.headers['if-none-match'] === feed.etag) {
      res.writeHead(304, { ETag: feed.etag });
      res.end();
      return;
    }
    res.writeHead(200, {
      'Content-Type': 'application/rss+xml; charset=utf-8',
      ETag: feed.etag,
    });
    res.end(renderRss(feed));
  });

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({ server, baseUrl: `http://127.0.0.1:${port}` });
    });
  });
}

async function api(method, pathname, body) {
  const headers = {};
  if (TOKEN) headers.Authorization = `Bearer ${TOKEN}`;
  const opts = { method, headers };
  if (body !== undefined) {
    headers['Content-Type'] = 'application/json';
    opts.body = JSON.stringify(body);
  }
  const url = `${BASE_URL}${pathname}`;
  const res = await fetch(url, opts);
  const data = await res.json();
  return { status: res.status, data };
}

async function main() {
  const health = await api('GET', '/healthz');
  if (!health.data?.ok) {
    throw new Error(`FeedLite is not reachable at ${BASE_URL}`);
  }

  const mock = await startMockRssServer();
  try {
    const subscribed = [];
    for (const feed of DEMO_FEEDS) {
      const payload = {
        url: `${mock.baseUrl}/feeds/${feed.slug}.xml`,
        title: feed.title,
      };
      if (feed.blockRule) payload.blockRule = feed.blockRule;
      const res = await api('POST', '/api/feeds/subscribe', payload);
      if (!res.data.ok) {
        console.log(`Skipped ${feed.title}: ${res.data.detail?.reason || res.data.code}`);
        continue;
      }
      subscribed.push({ spec: feed, id: res.data.receipt.id });
      console.log(`Subscribed ${res.data.receipt.id}: ${feed.title}`);
    }

    const refreshed = await api('POST', '/api/feeds/refreshAll', {});
    console.log('Refreshed all feeds:', JSON.stringify(refreshed.data.receipt));

    // Mark one entry as read in the first feed to demonstrate read/unread tracking
    const first = subscribed[0];
    if (first) {
      const info = await api('GET', `/api/feeds/inspect?id=${encodeURIComponent(first.id)}`);
      const feed = info.data.receipt?.feed;
      if (feed && feed.entries.length > 0) {
        const mark = await api('POST', '/api/feeds/markRead', {
          id: feed.id,
          version: feed.version,
          guid: feed.entries[0].guid,
        });
        console.log(`Marked entry read in ${feed.id}:`, JSON.stringify(mark.data.receipt));
      }
    }

    // Pause the third feed to demonstrate paused state alongside active and error_backoff
    for (const item of subscribed) {
      if (!item.spec.pauseAfterSeed) continue;
      const info = await api('GET', `/api/feeds/inspect?id=${encodeURIComponent(item.id)}`);
      const feed = info.data.receipt?.feed;
      if (feed) {
        const paused = await api('POST', '/api/feeds/pause', {
          id: feed.id,
          version: feed.version,
        });
        console.log(`Paused ${feed.id}:`, JSON.stringify(paused.data.receipt));
      }
    }

    console.log(`Demo data seeded successfully at ${BASE_URL}`);
  } finally {
    await new Promise(resolve => mock.server.close(resolve));
  }
}

main().catch(err => {
  console.error(err.message || err);
  process.exit(1);
});
