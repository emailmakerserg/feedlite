// test/store.test.js — persistence contract tests for store-memory / store-pg and restart recovery
const test = require('node:test');
const assert = require('node:assert/strict');
const { memoryStore } = require('../world/store-memory');
const { pgStore } = require('../world/store-pg');
const { assemble, boot, serve, shutdown } = require('../assembly');
const { fakeClock, scriptedChance, OPERATOR } = require('./fakes');

function fakePgPool() {
  const records = new Map();
  const settings = new Map();
  let txSnapshot = null;
  let initialized = false;
  let ended = false;
  return {
    get initialized() { return initialized; },
    get ended() { return ended; },
    async query(sql, params = []) {
      const n = sql.replace(/\s+/g, ' ').trim();
      if (/^BEGIN$/i.test(n)) {
        txSnapshot = {
          records: new Map([...records.entries()].map(([k, v]) => [k, JSON.parse(JSON.stringify(v))])),
          settings: new Map([...settings.entries()].map(([k, v]) => [k, JSON.parse(JSON.stringify(v))])),
        };
        return { rows: [] };
      }
      if (/^COMMIT$/i.test(n)) { txSnapshot = null; return { rows: [] }; }
      if (/^ROLLBACK$/i.test(n)) {
        if (txSnapshot) {
          records.clear(); for (const [k, v] of txSnapshot.records) records.set(k, v);
          settings.clear(); for (const [k, v] of txSnapshot.settings) settings.set(k, v);
          txSnapshot = null;
        }
        return { rows: [] };
      }
      if (/^CREATE TABLE IF NOT EXISTS records/i.test(n)) { initialized = true; return { rows: [] }; }
      if (/^INSERT INTO records/i.test(n)) {
        const [collection, id, , , snapJson] = params;
        records.set(`${collection}:${id}`, { collection, snapshot: JSON.parse(snapJson), updatedAt: Date.now() });
        return { rows: [] };
      }
      if (/^SELECT snapshot FROM records WHERE collection = \$1 AND id = \$2/i.test(n)) {
        const found = records.get(`${params[0]}:${params[1]}`);
        return { rows: found ? [{ snapshot: JSON.parse(JSON.stringify(found.snapshot)) }] : [] };
      }
      if (/^SELECT snapshot FROM records WHERE collection = \$1/i.test(n)) {
        const list = [...records.values()]
          .filter(r => r.collection === params[0])
          .map(r => ({ snapshot: JSON.parse(JSON.stringify(r.snapshot)) }));
        return { rows: list };
      }
      if (/^INSERT INTO settings/i.test(n)) {
        settings.set(params[0], JSON.parse(params[1]));
        return { rows: [] };
      }
      if (/^SELECT value FROM settings WHERE key = \$1/i.test(n)) {
        const found = settings.get(params[0]);
        return { rows: found !== undefined ? [{ value: JSON.parse(JSON.stringify(found)) }] : [] };
      }
      throw new Error(`Unexpected SQL: ${n}`);
    },
    async end() { ended = true; },
  };
}

async function assertStoreContract(store) {
  await store.init();
  assert.equal(await store.getRecord('items', 'S-missing'), null);

  const rec = { id: 'S-1', title: 'Alpha', state: 'open', version: 1, meta: { tag: 'a' } };
  await store.saveRecord('items', rec);
  rec.meta.tag = 'MUTATED';
  const loaded = await store.getRecord('items', 'S-1');
  assert.equal(loaded.meta.tag, 'a');

  await store.saveRecord('items', { ...loaded, state: 'working', version: 2 });
  assert.equal((await store.getRecord('items', 'S-1')).version, 2);

  await store.saveRecord('items', { id: 'S-2', title: 'Beta', state: 'done', version: 2 });
  assert.deepEqual((await store.listRecords('items')).map(r => r.id).sort(), ['S-1', 'S-2']);

  assert.equal(await store.getSetting('app.cfg'), null);
  await store.saveSetting('app.cfg', { limit: 10 });
  assert.deepEqual(await store.getSetting('app.cfg'), { limit: 10 });

  // Transaction: commit on success
  await store.withTransaction(async tx => {
    await tx.saveRecord('tx_test', { id: 'T-1', state: 'ok', version: 1 });
    await tx.saveSetting('tx.flag', { ok: true });
  });
  assert.equal((await store.getRecord('tx_test', 'T-1')).state, 'ok');
  assert.deepEqual(await store.getSetting('tx.flag'), { ok: true });

  // Transaction: rollback on error
  await assert.rejects(async () => {
    await store.withTransaction(async tx => {
      await tx.saveRecord('tx_test', { id: 'T-2', state: 'bad', version: 1 });
      throw new Error('boom');
    });
  }, /boom/);
  assert.equal(await store.getRecord('tx_test', 'T-2'), null);

  await store.close();
}

test('store contract: store-memory passes the full persistence contract', async () => {
  await assertStoreContract(memoryStore());
});

test('store contract: store-pg passes the full contract over a SQL pool', async () => {
  const pool = fakePgPool();
  await assertStoreContract(pgStore({ connectionString: 'postgres://local/test', pool }));
  assert.equal(pool.initialized, true);
  assert.equal(pool.ended, true);
});

test('store contract: store-pg against a live PostgreSQL instance (TEST_DATABASE_URL)', {
  skip: !process.env.TEST_DATABASE_URL,
}, async () => {
  await assertStoreContract(pgStore({ connectionString: process.env.TEST_DATABASE_URL }));
});

test('restore(): restores active feeds from store without ID collisions', async () => {
  const store = memoryStore();
  const makeSys = () => serve(boot(assemble({ clock: fakeClock(), chance: scriptedChance(), store }, { port: 0 })));
  const ctx = { actor: OPERATOR };

  const s1 = await makeSys();
  try {
    await s1.actions['Feeds.subscribe'].call({ url: 'https://a.test/rss', title: 'Active Feed' }, ctx);
    await s1.actions['Feeds.pause'].call({ id: 'F-1', version: 1 }, ctx);
    await s1.actions['Feeds.subscribe'].call({ url: 'https://b.test/rss', title: 'Removed Feed' }, ctx);
    await s1.actions['Feeds.remove'].call({ id: 'F-2', version: 1 }, ctx);
  } finally {
    await shutdown(s1);
  }

  const s2 = await makeSys();
  try {
    assert.equal((await s2.actions['Feeds.inspect'].call({ id: 'F-1' }, ctx)).receipt.feed.state, 'paused');
    assert.equal((await s2.actions['Feeds.inspect'].call({ id: 'F-2' }, ctx)).receipt.kind, 'NotFound');
    const next = await s2.actions['Feeds.subscribe'].call({ url: 'https://c.test/rss', title: 'New Feed' }, ctx);
    assert.equal(next.receipt.id, 'F-3');
  } finally {
    await shutdown(s2);
  }
});
