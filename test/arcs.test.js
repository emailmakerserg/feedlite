// test/arcs.test.js — state machine transition table and ProcessTree terminal status invariants
const test = require('node:test');
const assert = require('node:assert/strict');
const { orderProblems } = require('../frame/arcs');
const { ProcessTree } = require('../frame/process-tree');
const FEED = require('../feeds/feed');
const FEEDS_VOCAB = require('../feeds/vocabulary');

const AUTOMATA = [
  { name: 'Feed', mod: FEED, vocab: FEEDS_VOCAB },
];

test('orderProblems is empty for all entity state machines', () => {
  for (const { name, mod } of AUTOMATA) {
    assert.deepEqual(orderProblems(mod.AUTOMATON), [], `${name}: transition ordering issues found`);
  }
});

test('no non-terminal state is classified as completed/cancelled/failed in ProcessTree', () => {
  const TERMINAL_CLASSES = new Set(['completed', 'cancelled', 'failed']);
  const tree = new ProcessTree({ now: () => '2026-01-01T00:00:00.000Z' });
  for (const { name, mod, vocab } of AUTOMATA) {
    tree.declareStatuses(vocab.STATUSES, vocab.NAMESPACE);
    const terminal = new Set(mod.AUTOMATON.terminal);
    for (const state of mod.AUTOMATON.states) {
      const cls = tree.classify(state, vocab.NAMESPACE);
      assert.notEqual(cls, 'unknown', `${name}: state "${state}" is not declared in STATUSES`);
      if (!terminal.has(state)) {
        assert.ok(
          !TERMINAL_CLASSES.has(cls),
          `${name}: non-terminal state "${state}" is classified as "${cls}" — ProcessTree would block leaving it`,
        );
      }
    }
  }
});

test('Feed: every declared transition is reachable and matches the transition table', () => {
  const hit = new Set();
  const track = (entity, input, facts) => {
    const from = entity.state;
    const step = entity.apply(input, facts);
    const decl = FEED.AUTOMATON.graph.find(g => g.arc === step.arc && g.from === from && g.to === step.to);
    assert.ok(decl, `transition ${step.arc}: ${from}->${step.to} is missing from graph`);
    hit.add(`${step.arc}@${from}`);
    return step;
  };

  let f = new FEED.Feed('F-1', { url: 'https://a.test/rss', title: 'A' });
  track(f, 'record_ok', { etag: '"1"', nextCheckAtMs: 1000 });
  track(f, 'record_error', { error: '503', nextCheckAtMs: 2000 });
  track(f, 'record_error', { error: '503', nextCheckAtMs: 4000 });
  track(f, 'record_ok', { etag: '"2"', nextCheckAtMs: 5000 });
  track(f, 'pause');
  track(f, 'resume', { nextCheckAtMs: 6000 });
  track(f, 'remove');
  assert.equal(f.isClosed(), true);

  // pause from error_backoff, and remove from error_backoff and paused
  f = new FEED.Feed('F-2', { url: 'https://b.test/rss', title: 'B' });
  track(f, 'record_error', { error: 'timeout', nextCheckAtMs: 1000 });
  track(f, 'pause');
  track(f, 'remove');

  f = new FEED.Feed('F-3', { url: 'https://c.test/rss', title: 'C' });
  track(f, 'record_error', { error: 'timeout', nextCheckAtMs: 1000 });
  track(f, 'remove');

  for (const g of FEED.AUTOMATON.graph) {
    assert.ok(hit.has(`${g.arc}@${g.from}`), `uncovered Feed transition: ${g.arc} from ${g.from}`);
  }
});

test('ProcessTree: non-terminal warning class allows recovery back to active (error_backoff -> active)', () => {
  const tree = new ProcessTree({ now: () => '2026-01-01T00:00:00.000Z' });
  tree.declareStatuses(FEEDS_VOCAB.STATUSES, FEEDS_VOCAB.NAMESPACE);
  const node = tree.scope(FEEDS_VOCAB.NAMESPACE).root({ nodeType: 'Feed', kind: 'entity', title: 'RSS' });
  node.syncState({ state: 'active' });
  node.syncState({ state: 'error_backoff' });
  assert.equal(tree.classify('error_backoff', FEEDS_VOCAB.NAMESPACE), 'warning');
  assert.equal(tree.isTerminal('error_backoff', FEEDS_VOCAB.NAMESPACE), false);
  node.syncState({ state: 'active' });
  node.syncState({ state: 'removed' });
  assert.equal(tree.isTerminal('removed', FEEDS_VOCAB.NAMESPACE), true);
});
