// feeds/feed.js — Feed entity with declarative state machine transitions
const { ELSE, arc, derive, choose } = require('../frame/arcs');

const BIRTH = Object.freeze({ to: 'active', event: 'FeedSubscribed' });
const POLLABLE = Object.freeze(['active', 'error_backoff']);
const LIVE = Object.freeze(['active', 'error_backoff', 'paused']);

const ARCS = [
  arc('refresh_ok', 'record_ok', POLLABLE, ELSE, 'active', 'FeedRefreshed',
    (feed, f) => ({
      etag: f.etag !== undefined ? f.etag : feed.etag,
      errorCount: 0,
      lastError: null,
      nextCheckAtMs: Number.isFinite(f.nextCheckAtMs) ? f.nextCheckAtMs : feed.nextCheckAtMs,
      entries: Array.isArray(f.entries) ? f.entries : feed.entries,
      version: feed.version + 1,
    })),
  arc('refresh_error', 'record_error', POLLABLE, ELSE, 'error_backoff', 'FeedBackoff',
    (feed, f) => ({
      errorCount: feed.errorCount + 1,
      lastError: String(f.error || 'fetch failed'),
      nextCheckAtMs: Number.isFinite(f.nextCheckAtMs) ? f.nextCheckAtMs : feed.nextCheckAtMs,
      version: feed.version + 1,
    })),
  arc('pause', 'pause', POLLABLE, ELSE, 'paused', 'FeedPaused',
    feed => ({ version: feed.version + 1 })),
  arc('resume', 'resume', ['paused'], ELSE, 'active', 'FeedResumed',
    (feed, f) => ({
      errorCount: 0,
      lastError: null,
      nextCheckAtMs: Number.isFinite(f.nextCheckAtMs) ? f.nextCheckAtMs : 0,
      version: feed.version + 1,
    })),
  arc('remove', 'remove', LIVE, ELSE, 'removed', 'FeedRemoved',
    feed => ({ version: feed.version + 1 })),
];

const AUTOMATON = derive(ARCS);

function cloneEntries(entries) {
  return (entries || []).map(e => ({
    guid: String(e.guid),
    title: String(e.title || e.guid),
    link: String(e.link || ''),
    read: Boolean(e.read),
    publishedAtMs: Number.isFinite(e.publishedAtMs) ? e.publishedAtMs : null,
  }));
}

class Feed {
  constructor(id, fields) {
    const blockRules = Array.isArray(fields.blockRules)
      ? fields.blockRules.map(r => String(r).trim()).filter(Boolean)
      : fields.blockRule
        ? [String(fields.blockRule).trim()].filter(Boolean)
        : [];
    Object.assign(this, {
      id,
      url: fields.url,
      title: fields.title,
      etag: fields.etag ?? null,
      errorCount: Number.isFinite(fields.errorCount) ? fields.errorCount : 0,
      lastError: fields.lastError ?? null,
      nextCheckAtMs: Number.isFinite(fields.nextCheckAtMs) ? fields.nextCheckAtMs : 0,
      entries: cloneEntries(fields.entries),
      blockRules,
      version: Number.isFinite(fields.version) ? fields.version : 1,
      state: BIRTH.to,
    });
  }

  static fromSnapshot(snap) {
    const feed = new Feed(snap.id, snap);
    Object.assign(feed, {
      etag: snap.etag ?? null,
      errorCount: Number.isFinite(snap.errorCount) ? snap.errorCount : 0,
      lastError: snap.lastError ?? null,
      nextCheckAtMs: Number.isFinite(snap.nextCheckAtMs) ? snap.nextCheckAtMs : 0,
      entries: cloneEntries(snap.entries),
      blockRules: Array.isArray(snap.blockRules) ? [...snap.blockRules] : [],
      version: Number.isFinite(snap.version) ? snap.version : 1,
      state: snap.state || BIRTH.to,
    });
    return feed;
  }

  can(input) { return (AUTOMATON.from[input] || []).includes(this.state); }
  isClosed() { return AUTOMATON.terminal.includes(this.state); }

  apply(input, facts = {}) {
    const next = choose(AUTOMATON, this.state, input, this, facts);
    if (!next) throw new Error(`Feed ${this.id}: transition "${input}" is not allowed from state "${this.state}"`);
    const from = this.state;
    Object.assign(this, next.body(this, facts), { state: next.to });
    return { arc: next.name, event: next.event, from, to: next.to };
  }

  markEntryRead(guid) {
    const entry = this.entries.find(e => e.guid === guid);
    if (!entry) return null;
    if (!entry.read) {
      entry.read = true;
      this.version += 1;
    }
    return { ...entry };
  }

  snapshot() {
    const { id, url, title, etag, errorCount, lastError, nextCheckAtMs, entries, blockRules, version, state } = this;
    return {
      id, url, title, etag, errorCount, lastError, nextCheckAtMs,
      entries: cloneEntries(entries),
      blockRules: [...blockRules],
      version, state,
    };
  }

  explain() {
    const unreadCount = this.entries.filter(e => !e.read).length;
    return {
      ...this.snapshot(),
      entryCount: this.entries.length,
      unreadCount,
    };
  }
}

module.exports = { Feed, BIRTH, POLLABLE, LIVE, ARCS, AUTOMATON };
