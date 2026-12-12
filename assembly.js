// assembly.js — application composition root
const path = require('node:path');
const { ProcessTree } = require('./frame/process-tree');
const { UiMirroring } = require('./frame/ui-mirroring');
const { loggerBridge, retentionBridge } = require('./frame/bridge');
const { routesFrom } = require('./frame/action-spec');
const { WebServer } = require('./transport/web-server');

const { Feeds } = require('./feeds');
const FEEDS = require('./feeds/vocabulary');

const ALL_RIGHTS = Object.freeze(['feeds.read', 'feeds.write']);

const DECLARATION = Object.freeze({
  port: 4400,
  host: '127.0.0.1',
  publicDir: path.join(__dirname, 'public'),
  actor: { name: 'operator', rights: ALL_RIGHTS },
  keep: 30,
  pollIntervalMs: 5000,
  refreshIntervalMs: 5000,
  concurrency: 2,
  baseBackoffMs: 1000,
  maxBackoffMs: 60000,
});

function assemble(world, declaration = DECLARATION) {
  const { clock, store = null, log = null, resolveActor = null, fetcher = null } = world;
  const cfg = { ...DECLARATION, ...declaration };

  const tree = new ProcessTree({ now: clock.iso });
  tree.declareStatuses({ up: 'idle', down: 'completed' });
  tree.declareStatuses(FEEDS.STATUSES, FEEDS.NAMESPACE);

  const mirroring = new UiMirroring(tree);
  const feedsMirror = new UiMirroring(tree, { namespace: FEEDS.NAMESPACE });

  const bridges = [
    ...(log ? [loggerBridge(tree, log)] : []),
    retentionBridge(tree, { nodeType: FEEDS.NODE_TYPES.FEED, namespace: FEEDS.NAMESPACE, keep: cfg.keep }),
    retentionBridge(tree, { nodeType: FEEDS.NODE_TYPES.POLL_BATCH, namespace: FEEDS.NAMESPACE, keep: cfg.keep }),
  ];

  const feeds = new Feeds({
    store,
    clock,
    ...(fetcher ? { fetcher } : {}),
    pollIntervalMs: cfg.pollIntervalMs,
    refreshIntervalMs: cfg.refreshIntervalMs,
    concurrency: cfg.concurrency,
    baseBackoffMs: cfg.baseBackoffMs,
    maxBackoffMs: cfg.maxBackoffMs,
  });
  const allActions = [...feeds.actions()];
  const actionsByName = Object.fromEntries(allActions.map(spec => [spec.name, spec]));

  const webServer = new WebServer({
    port: cfg.port,
    host: cfg.host,
    publicDir: cfg.publicDir,
    actor: cfg.actor,
    resolveActor,
    streams: {
      'ui-mirroring': mirroring,
      'mirror-feeds': feedsMirror,
    },
    routes: routesFrom(allActions),
  });

  return {
    tree, mirroring, feedsMirror, bridges,
    feeds, store,
    actions: actionsByName,
    allActions,
    webServer,
  };
}

function boot(system) {
  system.mirroring.attach();
  system.feedsMirror.attach();
  system.bridges.forEach(bridge => bridge.attach());

  const app = system.tree.root({ nodeType: 'App', kind: 'entity', title: 'FeedLite' });
  app.syncState({ state: 'up' });

  const feedsScope = system.tree.scope(FEEDS.NAMESPACE).root({ nodeType: FEEDS.NODE_TYPES.SCOPE, kind: 'entity', title: 'Feeds' });
  feedsScope.syncState({ state: 'accepting' });
  system.feeds.open({ parentNode: feedsScope });

  return { ...system, app, scopes: { feedsScope } };
}

async function serve(system) {
  if (system.store?.init) await system.store.init();
  if (system.feeds?.restore) await system.feeds.restore();
  await system.webServer.start();
  return system;
}

async function shutdown(system) {
  const closing = Promise.all([system.feeds.close()]);
  await system.webServer.stop();
  await closing;
  system.scopes.feedsScope.syncState({ state: 'closed' });
  system.app.syncState({ state: 'down' });
  [...system.bridges].reverse().forEach(bridge => bridge.detach());
  system.feedsMirror.detach();
  system.mirroring.detach();
  if (system.store?.close) await system.store.close();
}

module.exports = { DECLARATION, ALL_RIGHTS, assemble, boot, serve, shutdown };
