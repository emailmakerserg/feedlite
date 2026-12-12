// world/real.js — real clock, deterministic PRNG, and HTTP RSS/Atom feed fetcher
function realClock() {
  return {
    nowMs: () => Date.now(),
    iso: () => new Date().toISOString(),
    timerAt(atMs) {                                         // absolute-deadline timer with cancel handle
      let id;
      const fired = new Promise(resolve => { id = setTimeout(resolve, Math.max(0, atMs - Date.now())); });
      return { fired, cancel: () => clearTimeout(id) };
    },
    sleep(ms) { return this.timerAt(Date.now() + ms).fired; },
  };
}

function seededChance(seed) {                               // deterministic PRNG (mulberry32)
  let a = seed >>> 0;
  const next = () => {
    a = (a + 0x6D2B79F5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  return { happens: (name, rate) => next() < rate };        // named event for testability
}

function realFetcher() {
  return async (url, { etag = null } = {}) => {
    const headers = { 'user-agent': 'feedlite/0.1' };
    if (etag) headers['if-none-match'] = etag;
    const res = await fetch(url, { headers });
    if (res.status === 304) {
      return { status: 304, etag: res.headers.get('etag') || etag };
    }
    if (!res.ok) {
      return { status: res.status, error: `HTTP ${res.status}` };
    }
    const text = await res.text();
    const entries = [];
    const itemRe = /<(?:item|entry)\b[^>]*>([\s\S]*?)<\/(?:item|entry)>/gi;
    let m;
    while ((m = itemRe.exec(text)) !== null) {
      const block = m[1];
      const tag = name => {
        const tm = new RegExp(`<${name}[^>]*>([\\s\\S]*?)<\\/${name}>`, 'i').exec(block);
        return tm ? tm[1].replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, '$1').trim() : '';
      };
      const title = tag('title');
      const link = tag('link');
      const guid = tag('guid') || tag('id') || link || title;
      if (guid) entries.push({ guid, title: title || guid, link });
    }
    return { status: res.status, etag: res.headers.get('etag') || null, entries };
  };
}

module.exports = { realClock, seededChance, realFetcher };
