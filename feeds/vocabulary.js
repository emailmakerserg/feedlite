// feeds/vocabulary.js — domain vocabulary for the Feeds module
const NAMESPACE = 'feeds';

const NODE_TYPES = Object.freeze({
  SCOPE: 'FeedsScope',
  ROOT: 'Feeds',
  FEED: 'Feed',
  POLL_BATCH: 'FeedPollBatch',
});

const STATUSES = Object.freeze({
  accepting: 'idle',
  closed: 'completed',
  active: 'running',
  error_backoff: 'warning',
  paused: 'idle',
  removed: 'cancelled',
});

module.exports = { NAMESPACE, NODE_TYPES, STATUSES };
