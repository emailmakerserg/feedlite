// feeds/index.js — Feeds domain controller with periodic polling, fan-out aggregation, and concurrency pool
const { ActionSpec, denied } = require('../frame/action-spec');
const { ConcurrencyPool } = require('../components/C03_concurrency_pool');
const { PeriodicWatchdogLoop } = require('../components/C11a_periodic_watchdog_loop');
const { runFanOut } = require('../components/C41_fault_tolerant_fan_out_aggregator');
const { Feed } = require('./feed');
const { filterAndDeduplicateEntries, computeBackoffMs, isFeedDue } = require('./policy');
const { NODE_TYPES } = require('./vocabulary');

const DOORS_BY_INPUT = Object.freeze({
  pause: ['Feeds.pause'],
  resume: ['Feeds.resume'],
  remove: ['Feeds.remove'],
});

function doorsFor(feed) {
  const out = [];
  for (const [input, names] of Object.entries(DOORS_BY_INPUT)) {
    if (feed.can(input)) out.push(...names);
  }
  if (!feed.isClosed() && feed.entries.some(e => !e.read)) {
    out.push('Feeds.markRead');
  }
  return out;
}

class Feeds {
  constructor({
    store = null,
    clock,
    fetcher = async () => ({ status: 304 }),
    pollIntervalMs = 5000,
    refreshIntervalMs = 5000,
    concurrency = 2,
    baseBackoffMs = 1000,
    maxBackoffMs = 60000,
  } = {}) {
    if (!clock) throw new Error('Feeds: clock capability is required');
    if (typeof fetcher !== 'function') throw new Error('Feeds: fetcher capability must be a function');
    Object.assign(this, {
      store,
      clock,
      fetcher,
      pollIntervalMs,
      refreshIntervalMs,
      baseBackoffMs,
      maxBackoffMs,
      node: null,
      seq: 0,
      closed: false,
      feeds: new Map(),
      nodes: new Map(),
      pool: new ConcurrencyPool({ size: concurrency, clock }),
      watchdog: null,
      lastBatch: null,
    });
    this.watchdog = new PeriodicWatchdogLoop({
      clock,
      intervalMs: pollIntervalMs,
      onTick: nowMs => this.refreshDue(nowMs),
    });
  }

  open(ctx) {
    this.node = ctx.parentNode.child({ nodeType: NODE_TYPES.ROOT, kind: 'entity', title: 'Feeds — RSS/Atom Aggregator' });
    this._tell();
    this.watchdog.start();
    return this;
  }

  async restore() {
    if (!this.store?.listRecords) return { restored: 0, skippedClosed: 0 };
    const rows = await this.store.listRecords('feeds');
    let restored = 0;
    let skippedClosed = 0;
    for (const row of rows) {
      if (!row || typeof row.id !== 'string') continue;
      const m = /^F-(\d+)$/.exec(row.id);
      if (m) this.seq = Math.max(this.seq, Number(m[1]));
      const feed = Feed.fromSnapshot(row);
      if (feed.isClosed()) { skippedClosed += 1; continue; }
      if (this.feeds.has(feed.id)) continue;
      this.feeds.set(feed.id, feed);
      const node = this.node.child({ nodeType: NODE_TYPES.FEED, kind: 'entity', title: `${feed.id}: ${feed.title}` });
      this.nodes.set(feed.id, node);
      this._sync(feed);
      restored += 1;
    }
    this._tell();
    return { restored, skippedClosed };
  }

  actions() {
    const idVer = {
      id: { required: true, maxLength: 20, fromNode: true },
      version: { type: 'number', fromNode: true },
    };
    return [
      new ActionSpec({
        name: 'Feeds.subscribe',
        title: 'Subscribe to feed',
        permission: 'feeds.write',
        input: {
          url: { required: true, maxLength: 500, label: 'Feed URL' },
          title: { required: true, maxLength: 120, label: 'Title' },
          blockRule: { maxLength: 160, label: 'Block rule' },
        },
        output: ['Subscribed', 'Denied'],
        run: (input, ctx) => this._subscribe(input, ctx),
      }),
      new ActionSpec({
        name: 'Feeds.refreshAll',
        title: 'Refresh all feeds',
        permission: 'feeds.write',
        input: {},
        output: ['Refreshed', 'Denied'],
        run: () => this.refreshAll(),
      }),
      new ActionSpec({
        name: 'Feeds.markRead',
        title: 'Mark entry as read',
        permission: 'feeds.write',
        input: {
          ...idVer,
          guid: { required: true, maxLength: 200, label: 'Entry GUID' },
        },
        output: ['MarkedRead', 'Denied'],
        run: input => this._markRead(input),
      }),
      new ActionSpec({
        name: 'Feeds.pause',
        title: 'Pause feed',
        permission: 'feeds.write',
        input: idVer,
        output: ['Paused', 'Denied'],
        run: input => this._transition(input, 'pause', {}, 'Paused'),
      }),
      new ActionSpec({
        name: 'Feeds.resume',
        title: 'Resume feed',
        permission: 'feeds.write',
        input: idVer,
        output: ['Resumed', 'Denied'],
        run: input => this._transition(input, 'resume', { nextCheckAtMs: this.clock.nowMs() }, 'Resumed'),
      }),
      new ActionSpec({
        name: 'Feeds.remove',
        title: 'Remove feed',
        permission: 'feeds.write',
        input: idVer,
        output: ['Removed', 'Denied'],
        run: input => this._transition(input, 'remove', {}, 'Removed'),
      }),
      new ActionSpec({
        name: 'Feeds.inspect',
        kind: 'query',
        title: 'Inspect feed',
        permission: 'feeds.read',
        input: { id: { required: true, maxLength: 20, label: 'ID' } },
        output: ['Feed', 'NotFound'],
        run: ({ id }) => {
          const feed = this.feeds.get(id);
          return feed ? { kind: 'Feed', feed: feed.explain() } : { kind: 'NotFound', id };
        },
      }),
    ];
  }

  explain() {
    const all = [...this.feeds.values()];
    return {
      accepting: !this.closed,
      total: all.length,
      active: all.filter(f => f.state === 'active').length,
      backoff: all.filter(f => f.state === 'error_backoff').length,
      paused: all.filter(f => f.state === 'paused').length,
      watchdog: this.watchdog.explain(),
      pool: this.pool.explain(),
    };
  }

  async refreshDue(nowMs = this.clock.nowMs()) {
    if (this.closed) {
      return { ok: true, total: 0, succeeded: 0, failed: 0, addedEntries: 0, notModified: 0, results: [], errors: [] };
    }
    const due = [...this.feeds.values()].filter(feed => isFeedDue(feed, nowMs));
    return this._runRefreshBatch(due, nowMs, 'due');
  }

  async refreshAll() {
    if (this.closed) return denied('service is closed');
    const nowMs = this.clock.nowMs();
    const pollable = [...this.feeds.values()].filter(f => f.state === 'active' || f.state === 'error_backoff');
    const report = await this._runRefreshBatch(pollable, nowMs, 'manual');
    return {
      kind: 'Refreshed',
      total: report.total,
      succeeded: report.succeeded,
      failed: report.failed,
      addedEntries: report.addedEntries,
      notModified: report.notModified,
      errors: report.errors,
    };
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    await this.watchdog.stop();
    this.pool.close();
    this._tell();
  }

  async _subscribe(input, ctx) {
    if (this.closed) return denied('service is closed');
    for (const existing of this.feeds.values()) {
      if (!existing.isClosed() && existing.url === input.url) {
        return denied(`feed ${input.url} is already subscribed`);
      }
    }
    const id = `F-${++this.seq}`;
    const feed = new Feed(id, {
      url: input.url,
      title: input.title,
      blockRule: input.blockRule,
      nextCheckAtMs: this.clock.nowMs(),
    });
    this.feeds.set(id, feed);
    const node = this.node.child({ nodeType: NODE_TYPES.FEED, kind: 'entity', title: `${id}: ${feed.title}` });
    this.nodes.set(id, node);
    this._sync(feed, null, ctx?.trace || id);
    if (this.store?.saveRecord) await this.store.saveRecord('feeds', feed.snapshot());
    this._tell();
    return { kind: 'Subscribed', id, state: feed.state, version: feed.version };
  }

  async _markRead(input) {
    if (this.closed) return denied('service is closed');
    const feed = this.feeds.get(input.id);
    if (!feed) return denied(`feed ${input.id} not found`);
    if (feed.isClosed()) return denied(`feed ${input.id} has been removed`);
    if (input.version !== undefined && input.version !== feed.version) {
      return denied(`stale version: received ${input.version}, current ${feed.version}`);
    }
    const entry = feed.markEntryRead(input.guid);
    if (!entry) return denied(`entry ${input.guid} not found in feed ${input.id}`);
    this._sync(feed);
    if (this.store?.saveRecord) await this.store.saveRecord('feeds', feed.snapshot());
    this._tell();
    return { kind: 'MarkedRead', id: feed.id, guid: entry.guid, version: feed.version };
  }

  async _transition(input, arcInput, facts, receiptKind) {
    if (this.closed) return denied('service is closed');
    const feed = this.feeds.get(input.id);
    if (!feed) return denied(`feed ${input.id} not found`);
    if (input.version !== undefined && input.version !== feed.version) {
      return denied(`stale version: received ${input.version}, current ${feed.version}`);
    }
    if (!feed.can(arcInput)) return denied(`transition "${arcInput}" is not allowed from "${feed.state}"`);
    const step = feed.apply(arcInput, facts);
    this._sync(feed, step);
    if (this.store?.saveRecord) await this.store.saveRecord('feeds', feed.snapshot());
    this._tell();
    return { kind: receiptKind, id: feed.id, state: feed.state, arc: step.arc, version: feed.version };
  }

  async _runRefreshBatch(targets, nowMs, reason) {
    if (!targets.length) {
      return { ok: true, total: 0, succeeded: 0, failed: 0, addedEntries: 0, notModified: 0, results: [], errors: [] };
    }
    const batchNode = this.node.child({
      nodeType: NODE_TYPES.POLL_BATCH,
      kind: 'work',
      title: `Feed poll (${reason}, ${targets.length})`,
      payload: { reason, total: targets.length },
    });
    batchNode.start({ total: targets.length });
    try {
      const fanOut = await runFanOut(
        targets,
        feed => this._fetchOne(feed, nowMs),
        { pool: this.pool, keyOf: feed => feed.id },
      );
      const addedEntries = fanOut.results.reduce((acc, r) => acc + (r.value?.added || 0), 0);
      const notModified = fanOut.results.filter(r => r.value?.status === 304).length;
      const summary = { ...fanOut, addedEntries, notModified };
      this.lastBatch = summary;
      batchNode.complete({
        total: summary.total,
        succeeded: summary.succeeded,
        failed: summary.failed,
        addedEntries,
        notModified,
      });
      this._tell();
      return summary;
    } catch (err) {
      batchNode.fail(err);
      throw err;
    }
  }

  async _fetchOne(feed, nowMs) {
    if (this.closed || !feed.can('record_ok')) {
      return { feedId: feed.id, skipped: true, status: 0, added: 0, state: feed.state };
    }
    try {
      const res = await this.fetcher(feed.url, { etag: feed.etag, feedId: feed.id });
      if (!feed.can('record_ok')) {
        return { feedId: feed.id, skipped: true, status: 0, added: 0, state: feed.state };
      }
      if (!res || (Number.isFinite(res.status) && res.status >= 400)) {
        const msg = res?.error || `HTTP ${res?.status || 'error'}`;
        throw new Error(msg);
      }

      const nextCheckAtMs = nowMs + this.refreshIntervalMs;
      if (res.status === 304) {
        const step = feed.apply('record_ok', {
          etag: res.etag !== undefined ? res.etag : feed.etag,
          entries: feed.entries,
          nextCheckAtMs,
        });
        this._sync(feed, step);
        if (this.store?.saveRecord) await this.store.saveRecord('feeds', feed.snapshot());
        return { feedId: feed.id, status: 304, added: 0, skippedDuplicate: 0, skippedBlocked: 0, state: feed.state };
      }

      const merged = filterAndDeduplicateEntries(feed.entries, res.entries || [], feed.blockRules);
      const step = feed.apply('record_ok', {
        etag: res.etag !== undefined ? res.etag : feed.etag,
        entries: merged.entries,
        nextCheckAtMs,
      });
      this._sync(feed, step);
      if (this.store?.saveRecord) await this.store.saveRecord('feeds', feed.snapshot());
      return {
        feedId: feed.id,
        status: res.status || 200,
        added: merged.added.length,
        skippedDuplicate: merged.skippedDuplicate,
        skippedBlocked: merged.skippedBlocked,
        state: feed.state,
      };
    } catch (err) {
      const message = err?.message || String(err);
      if (feed.can('record_error')) {
        const nextErrors = feed.errorCount + 1;
        const backoffMs = computeBackoffMs(nextErrors, {
          baseBackoffMs: this.baseBackoffMs,
          maxBackoffMs: this.maxBackoffMs,
        });
        const step = feed.apply('record_error', {
          error: message,
          nextCheckAtMs: nowMs + backoffMs,
        });
        this._sync(feed, step);
        if (this.store?.saveRecord) await this.store.saveRecord('feeds', feed.snapshot());
      }
      throw new Error(message);
    }
  }

  _sync(feed, step = null, trace = null) {
    const node = this.nodes.get(feed.id);
    if (!node) return;
    node.syncState({
      ...feed.explain(),
      arc: step?.arc ?? null,
      ...(trace ? { trace } : {}),
      doors: doorsFor(feed),
    });
  }

  _tell() {
    if (!this.node) return;
    this.node.syncState({
      state: this.closed ? 'closed' : 'accepting',
      doors: !this.closed ? ['Feeds.subscribe', 'Feeds.refreshAll'] : [],
      ...this.explain(),
    });
  }
}

module.exports = { Feeds, doorsFor };
