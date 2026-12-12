// feeds/policy.js — pure filtering, deduplication, and exponential backoff policies
function compileRule(rule) {
  const raw = String(rule || '').trim();
  if (!raw) return null;
  if (raw.startsWith('/') && raw.lastIndexOf('/') > 0) {
    const last = raw.lastIndexOf('/');
    const body = raw.slice(1, last);
    const flags = raw.slice(last + 1) || 'i';
    try {
      const re = new RegExp(body, flags);
      return text => re.test(text);
    } catch {
      // treat invalid regular expression as a plain substring match
    }
  }
  const needle = raw.toLowerCase();
  return text => text.toLowerCase().includes(needle);
}

function matchesBlockRules(entry, blockRules = []) {
  if (!Array.isArray(blockRules) || blockRules.length === 0) return false;
  const title = String(entry?.title || '');
  for (const rule of blockRules) {
    const matcher = compileRule(rule);
    if (matcher && matcher(title)) return true;
  }
  return false;
}

function normalizeEntry(raw) {
  const guid = String(raw?.guid || raw?.link || raw?.title || '').trim();
  return {
    guid,
    title: String(raw?.title || guid),
    link: String(raw?.link || ''),
    read: Boolean(raw?.read),
    publishedAtMs: Number.isFinite(raw?.publishedAtMs) ? raw.publishedAtMs : null,
  };
}

function filterAndDeduplicateEntries(existingEntries = [], incomingEntries = [], blockRules = []) {
  const seen = new Set();
  const existing = [];
  for (const e of existingEntries) {
    const norm = normalizeEntry(e);
    if (!norm.guid || seen.has(norm.guid)) continue;
    seen.add(norm.guid);
    existing.push(norm);
  }

  const added = [];
  let skippedDuplicate = 0;
  let skippedBlocked = 0;

  for (const raw of incomingEntries || []) {
    const norm = normalizeEntry(raw);
    if (!norm.guid) continue;
    if (seen.has(norm.guid)) {
      skippedDuplicate += 1;
      continue;
    }
    if (matchesBlockRules(norm, blockRules)) {
      skippedBlocked += 1;
      continue;
    }
    seen.add(norm.guid);
    added.push({ ...norm, read: false });
  }

  return {
    entries: [...existing, ...added],
    added,
    skippedDuplicate,
    skippedBlocked,
  };
}

function computeBackoffMs(errorCount, { baseBackoffMs = 1000, maxBackoffMs = 60000 } = {}) {
  const step = Math.max(1, Number(errorCount) || 1);
  return Math.min(maxBackoffMs, baseBackoffMs * (2 ** (step - 1)));
}

function isFeedDue(feed, nowMs) {
  if (!feed) return false;
  if (feed.state !== 'active' && feed.state !== 'error_backoff') return false;
  return feed.nextCheckAtMs <= nowMs;
}

module.exports = {
  matchesBlockRules,
  filterAndDeduplicateEntries,
  computeBackoffMs,
  isFeedDue,
};
