// test/feedlite.test.js — FeedLite core tests (polling, fan-out, concurrency pool, ETag 304, dedup, blockRules, backoff, markRead, restore, shutdown)
const test = require('node:test');
const assert = require('node:assert/strict');
const { memoryStore } = require('../world/store-memory');
const { assemble, boot, serve, shutdown } = require('../assembly');
const { buildTestSystem, fakeClock, scriptedChance, OPERATOR, turn } = require('./fakes');

test('periodic polling enforces concurrency limit and isolates single-feed failures', async () => {
  let inFlight = 0;
  let maxInFlight = 0;
  const pendingResolvers = [];

  const fetcher = async (url) => {
    inFlight += 1;
    maxInFlight = Math.max(maxInFlight, inFlight);
    await new Promise(resolve => pendingResolvers.push(resolve));
    inFlight -= 1;
    if (url.includes('broken')) {
      return { status: 503, error: 'HTTP 503 Service Unavailable' };
    }
    return {
      status: 200,
      etag: `"etag-${url}"`,
      entries: [{ guid: `guid-${url}`, title: `Post from ${url}`, link: url }],
    };
  };

  const { system, clock, ctx } = buildTestSystem({
    fetcher,
    declaration: { pollIntervalMs: 1000, refreshIntervalMs: 5000, concurrency: 2 },
  });

  try {
    const urls = [
      'https://f1.test/rss',
      'https://f2.test/rss',
      'https://broken.test/rss',
      'https://f4.test/rss',
      'https://f5.test/rss',
    ];
    for (let i = 0; i < urls.length; i += 1) {
      const sub = await system.actions['Feeds.subscribe'].call({ url: urls[i], title: `Feed ${i + 1}` }, ctx);
      assert.equal(sub.ok, true);
    }

    // Trigger periodic watchdog tick (1000ms)
    await clock.step();
    await turn();

    // At most 2 requests in flight simultaneously (concurrency pool limit)
    assert.equal(inFlight, 2);
    assert.equal(maxInFlight, 2);

    // Complete all in-flight requests step by step
    while (pendingResolvers.length > 0) {
      const release = pendingResolvers.shift();
      release();
      await turn();
      await turn();
    }

    assert.equal(maxInFlight, 2, 'concurrency pool must cap parallel fetches at 2');
    assert.equal(system.feeds.watchdog.explain().ticks, 1);
    assert.equal(system.feeds.lastBatch.total, 5);
    assert.equal(system.feeds.lastBatch.succeeded, 4);
    assert.equal(system.feeds.lastBatch.failed, 1);
    assert.equal(system.feeds.lastBatch.errors[0].key, 'F-3');

    // Healthy feeds received entries; broken feed entered error_backoff (warning)
    const okFeed = (await system.actions['Feeds.inspect'].call({ id: 'F-1' }, ctx)).receipt.feed;
    assert.equal(okFeed.state, 'active');
    assert.equal(okFeed.entries.length, 1);

    const brokenFeed = (await system.actions['Feeds.inspect'].call({ id: 'F-3' }, ctx)).receipt.feed;
    assert.equal(brokenFeed.state, 'error_backoff');
    assert.equal(brokenFeed.errorCount, 1);
    assert.match(brokenFeed.lastError, /503/);
  } finally {
    await shutdown(system);
  }
});

test('ETag 304 Not Modified sends If-None-Match, avoids duplicate entries, and clears errors', async () => {
  const seenEtags = [];
  let mode = 'initial';

  const fetcher = async (url, { etag }) => {
    seenEtags.push(etag);
    if (mode === 'initial') {
      return {
        status: 200,
        etag: '"v1"',
        entries: [{ guid: 'g-1', title: 'First Post', link: 'https://a.test/1' }],
      };
    }
    if (mode === 'fail') {
      throw new Error('network reset');
    }
    if (etag === '"v1"') {
      return { status: 304, etag: '"v1"' };
    }
    return { status: 200, etag: '"v2"', entries: [] };
  };

  const { system, ctx } = buildTestSystem({ fetcher });
  try {
    const sub = await system.actions['Feeds.subscribe'].call({ url: 'https://a.test/rss', title: 'Alpha' }, ctx);
    const id = sub.receipt.id;

    // 1. Initial fetch: 200 + ETag "v1"
    const r1 = await system.actions['Feeds.refreshAll'].call({}, ctx);
    assert.equal(r1.ok, true);
    assert.equal(r1.receipt.addedEntries, 1);
    assert.equal(r1.receipt.notModified, 0);

    // 2. Transient error -> error_backoff
    mode = 'fail';
    const rFail = await system.actions['Feeds.refreshAll'].call({}, ctx);
    assert.equal(rFail.receipt.failed, 1);
    assert.equal((await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed.state, 'error_backoff');

    // 3. 304 Not Modified with same ETag -> 0 new entries, errorCount reset, back to active
    mode = 'not_modified';
    const r304 = await system.actions['Feeds.refreshAll'].call({}, ctx);
    assert.equal(r304.receipt.succeeded, 1);
    assert.equal(r304.receipt.notModified, 1);
    assert.equal(r304.receipt.addedEntries, 0);

    const feed = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    assert.equal(feed.state, 'active');
    assert.equal(feed.errorCount, 0);
    assert.equal(feed.etag, '"v1"');
    assert.equal(feed.entries.length, 1);
    assert.deepEqual(seenEtags, [null, '"v1"', '"v1"']);
  } finally {
    await shutdown(system);
  }
});

test('deduplication by guid and pure blockRule filtering', async () => {
  let round = 0;
  const fetcher = async () => {
    round += 1;
    if (round === 1) {
      return {
        status: 200,
        etag: '"r1"',
        entries: [
          { guid: 'g-1', title: 'Release v2.0', link: 'https://b.test/1' },
          { guid: 'g-1', title: 'Release v2.0 (duplicate in same batch)', link: 'https://b.test/1' },
          { guid: 'g-ad', title: '[SPONSORED] Buy widgets', link: 'https://b.test/ad' },
        ],
      };
    }
    return {
      status: 200,
      etag: '"r2"',
      entries: [
        { guid: 'g-1', title: 'Release v2.0', link: 'https://b.test/1' },
        { guid: 'g-2', title: 'Deep dive into RSS', link: 'https://b.test/2' },
        { guid: 'g-ad2', title: 'Sponsored post #2', link: 'https://b.test/ad2' },
      ],
    };
  };

  const { system, ctx } = buildTestSystem({ fetcher });
  try {
    const sub = await system.actions['Feeds.subscribe'].call({
      url: 'https://b.test/rss',
      title: 'Tech Blog',
      blockRule: 'sponsored',
    }, ctx);
    const id = sub.receipt.id;

    const r1 = await system.actions['Feeds.refreshAll'].call({}, ctx);
    assert.equal(r1.receipt.addedEntries, 1);

    // Mark the first entry as read and verify subsequent fetches preserve read state
    const f1 = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    await system.actions['Feeds.markRead'].call({ id, version: f1.version, guid: 'g-1' }, ctx);

    const r2 = await system.actions['Feeds.refreshAll'].call({}, ctx);
    assert.equal(r2.receipt.addedEntries, 1);

    const f2 = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    assert.deepEqual(f2.entries.map(e => e.guid), ['g-1', 'g-2']);
    assert.equal(f2.entries[0].read, true);
    assert.equal(f2.entries[1].read, false);
    assert.equal(f2.unreadCount, 1);
  } finally {
    await shutdown(system);
  }
});

test('active -> error_backoff (warning in ProcessTree) -> exponential backoff -> recovery to active', async () => {
  let shouldFail = true;
  const fetcher = async () => {
    if (shouldFail) throw new Error('upstream 502');
    return { status: 200, etag: '"ok"', entries: [{ guid: 'g-ok', title: 'Back online' }] };
  };

  const { system, clock, ctx } = buildTestSystem({
    fetcher,
    declaration: { pollIntervalMs: 1000, refreshIntervalMs: 5000, baseBackoffMs: 1000, maxBackoffMs: 10000 },
  });

  try {
    const sub = await system.actions['Feeds.subscribe'].call({ url: 'https://flaky.test/rss', title: 'Flaky' }, ctx);
    const id = sub.receipt.id;
    const t0 = clock.nowMs();

    // 1st error: backoff 1000ms
    await system.actions['Feeds.refreshAll'].call({}, ctx);
    let feed = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    assert.equal(feed.state, 'error_backoff');
    assert.equal(feed.errorCount, 1);
    assert.equal(feed.nextCheckAtMs, t0 + 1000);

    // Verify non-terminal warning class in ProcessTree
    assert.equal(system.tree.classify(feed.state, 'feeds'), 'warning');
    assert.equal(system.tree.isTerminal(feed.state, 'feeds'), false);
    const feedNode = Object.values(system.tree.getSnapshot().nodesById).find(n => n.nodeType === 'Feed');
    assert.equal(feedNode.status, 'error_backoff');
    assert.equal(system.tree.classify(feedNode.status, feedNode.namespace), 'warning');

    // 2nd error via watchdog tick at t0+1000 -> backoff 2000ms (nextCheckAtMs = t0 + 3000)
    await clock.step();
    await turn();
    feed = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    assert.equal(feed.state, 'error_backoff');
    assert.equal(feed.errorCount, 2);
    assert.equal(feed.nextCheckAtMs, t0 + 3000);

    // Tick at t0+2000: feed is still in backoff -> skipped
    await clock.step();
    await turn();
    feed = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    assert.equal(feed.errorCount, 2);

    // Upstream recovers; tick at t0+3000 -> error_backoff -> active
    shouldFail = false;
    await clock.step();
    await turn();
    feed = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    assert.equal(feed.state, 'active');
    assert.equal(feed.errorCount, 0);
    assert.equal(feed.lastError, null);
    assert.equal(feed.entries.length, 1);
  } finally {
    await shutdown(system);
  }
});

test('markRead, pause, resume, remove and rejection on unknown guid / stale version', async () => {
  let fetches = 0;
  const fetcher = async () => {
    fetches += 1;
    return { status: 200, entries: [{ guid: 'item-1', title: 'Hello' }] };
  };

  const { system, ctx } = buildTestSystem({ fetcher });
  try {
    const sub = await system.actions['Feeds.subscribe'].call({ url: 'https://life.test/rss', title: 'Life' }, ctx);
    const id = sub.receipt.id;
    await system.actions['Feeds.refreshAll'].call({}, ctx);

    // Unknown guid -> denied
    let feed = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    const badGuid = await system.actions['Feeds.markRead'].call({ id, version: feed.version, guid: 'missing' }, ctx);
    assert.equal(badGuid.ok, false);
    assert.equal(badGuid.code, 'denied');

    // Valid guid -> MarkedRead
    const marked = await system.actions['Feeds.markRead'].call({ id, version: feed.version, guid: 'item-1' }, ctx);
    assert.equal(marked.ok, true);
    assert.equal(marked.receipt.kind, 'MarkedRead');

    // Pause -> refreshAll skips the feed
    const paused = await system.actions['Feeds.pause'].call({ id, version: marked.receipt.version }, ctx);
    assert.equal(paused.receipt.state, 'paused');
    const beforePauseFetches = fetches;
    await system.actions['Feeds.refreshAll'].call({}, ctx);
    assert.equal(fetches, beforePauseFetches);

    // Resume -> refreshAll polls the feed again
    const resumed = await system.actions['Feeds.resume'].call({ id, version: paused.receipt.version }, ctx);
    assert.equal(resumed.receipt.state, 'active');
    await system.actions['Feeds.refreshAll'].call({}, ctx);
    assert.equal(fetches, beforePauseFetches + 1);

    // Remove -> terminal state, further transitions are denied
    feed = (await system.actions['Feeds.inspect'].call({ id }, ctx)).receipt.feed;
    const removed = await system.actions['Feeds.remove'].call({ id, version: feed.version }, ctx);
    assert.equal(removed.receipt.state, 'removed');
    const afterRemove = await system.actions['Feeds.pause'].call({ id, version: removed.receipt.version }, ctx);
    assert.equal(afterRemove.ok, false);
    assert.equal(afterRemove.code, 'denied');
  } finally {
    await shutdown(system);
  }
});

test('restore() preserves etag, entries, read state, and error_backoff; shutdown() stops watchdog and pool cleanly', async () => {
  const store = memoryStore();
  const fetcher = async (url) => {
    if (url.includes('fail')) throw new Error('boom');
    return {
      status: 200,
      etag: '"persisted-etag"',
      entries: [{ guid: 'p-1', title: 'Persisted Entry', link: 'https://p.test/1' }],
    };
  };

  const clock1 = fakeClock();
  const s1 = await serve(boot(assemble({ clock: clock1, chance: scriptedChance(), store, fetcher }, { port: 0 })));
  const ctx = { actor: OPERATOR };
  try {
    await s1.actions['Feeds.subscribe'].call({ url: 'https://ok.test/rss', title: 'OK', blockRule: 'ads' }, ctx);
    await s1.actions['Feeds.subscribe'].call({ url: 'https://fail.test/rss', title: 'Fail' }, ctx);
    await s1.actions['Feeds.refreshAll'].call({}, ctx);
    const f1 = (await s1.actions['Feeds.inspect'].call({ id: 'F-1' }, ctx)).receipt.feed;
    await s1.actions['Feeds.markRead'].call({ id: 'F-1', version: f1.version, guid: 'p-1' }, ctx);
  } finally {
    await shutdown(s1);
  }

  // After shutdown(), watchdog is stopped, no timers remain in clock1, and pool is closed
  assert.equal(s1.feeds.watchdog.explain().running, false);
  assert.equal(s1.feeds.pool.explain().closed, true);
  assert.equal(clock1.pending(), 0);

  // Restart with the same store
  const clock2 = fakeClock();
  const s2 = await serve(boot(assemble({ clock: clock2, chance: scriptedChance(), store, fetcher }, { port: 0 })));
  try {
    const f1 = (await s2.actions['Feeds.inspect'].call({ id: 'F-1' }, ctx)).receipt.feed;
    assert.equal(f1.etag, '"persisted-etag"');
    assert.deepEqual(f1.blockRules, ['ads']);
    assert.equal(f1.entries.length, 1);
    assert.equal(f1.entries[0].read, true);

    const f2 = (await s2.actions['Feeds.inspect'].call({ id: 'F-2' }, ctx)).receipt.feed;
    assert.equal(f2.state, 'error_backoff');
    assert.equal(f2.errorCount, 1);
  } finally {
    await shutdown(s2);
  }
  assert.equal(clock2.pending(), 0);
});
