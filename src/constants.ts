/**
 * Internal identifiers and tuning defaults. Bus topic names are an
 * implementation detail shared by tabs running the SAME build, not a wire
 * protocol.
 */

/** BroadcastChannel name prefix; the full name is scoped per endpoint. */
export const CHANNEL_PREFIX = 'shared-sse';

export const COORD = {
  ELECTION: 'coord:election',
  REJECT: 'coord:reject',
  HEARTBEAT: 'coord:heartbeat',
  ABDICATE: 'coord:abdicate',
  PING: 'coord:ping',
  STEP_DOWN: 'coord:step-down',
} as const;

export const coordPongReply = (replyId: string): string => `coord:pong:${replyId}`;

export const BUS = {
  /** Server event fanned out from the leader to every tab. */
  MESSAGE: 'sse:message',
  /** Connection lifecycle broadcast from the leader. */
  LIFECYCLE: 'sse:lifecycle',
  /** Follower asks the leader to reconnect. */
  RECONNECT: 'sse:reconnect',
  /** Cross-tab key/value state (no server round-trip). */
  SYNC: 'sse:sync',
  /** Runtime auth token change. */
  AUTH: 'sse:auth',
  /** Newly opened tab asks the leader for current state. */
  HELLO: 'sse:hello',
  /** Leader's recent events for a joiner that asked for `history`. */
  HISTORY: 'sse:history',
  /** Leader's answer to HELLO. */
  STATE: 'sse:state',
  /** `pause()` / `resume()` from any tab: hold or release the shared stream. */
  HOLD: 'sse:hold',
  /** `presence`: a tab says it is here (`left: true` = it is going away). */
  PRESENCE: 'sse:presence',
  /** A tab announces it became visible/hidden (drives pauseWhenHidden). */
  VISIBILITY: 'sse:visibility',
  /** Leader asks "is any tab visible?" before pausing. */
  VIS_QUERY: 'sse:vis-query',
  /** A tab announces the topics it wants (`null` = it left). */
  TOPICS: 'sse:topics',
  /** A new leader asks every tab for its topics before opening the stream. */
  TOPICS_QUERY: 'sse:topics-query',
} as const;

/** Reply topic for a visibility query keyed by replyId. */
export const busVisReply = (replyId: string): string => `sse:vis-reply:${replyId}`;

export const LIFECYCLE = {
  CONNECT: '$lifecycle:connect',
  DISCONNECT: '$lifecycle:disconnect',
  RECONNECTING: '$lifecycle:reconnecting',
  RECONNECT_FAILED: '$lifecycle:reconnectFailed',
  LEADER: '$lifecycle:leader',
  ERROR: '$lifecycle:error',
  AUTH: '$lifecycle:auth',
  ACTIVE: '$lifecycle:active',
  TABS: '$lifecycle:tabs',
  STATE: '$lifecycle:state',
  ANY: '$any',
} as const;

export const COORD_DEFAULTS = {
  ELECTION_TIMEOUT: 200,
  HEARTBEAT_INTERVAL: 2000,
  LEADER_TIMEOUT: 5000,
  LEADER_PING_TIMEOUT: 1500,
  LEADER_CHECK_INTERVAL: 1000,
} as const;

export const SSE_DEFAULTS = {
  /** First reconnect delay; doubles per attempt (with jitter). */
  RECONNECT_BASE_DELAY: 1000,
  RECONNECT_MAX_DELAY: 30_000,
  /**
   * Give up after this many consecutive failed attempts (native EventSource
   * retries forever, which hammers a down server and drains batteries).
   */
  RECONNECT_MAX_RETRIES: 10,
  /**
   * A connection must survive this long to count as "healthy" and reset the
   * backoff. Prevents a tight loop against a server that accepts then
   * immediately closes.
   */
  MIN_UPTIME: 5000,
  /** Reconnect if no bytes (data OR `:` keep-alive comment) arrive for this long. 0 = off. */
  HEARTBEAT_TIMEOUT: 60_000,
  /** Hard cap for one line / one event, bytes-ish (UTF-16 units). */
  MAX_EVENT_SIZE: 1024 * 1024,
  /** Cap for a server `Retry-After` / `retry:` hint. */
  MAX_SERVER_DELAY: 300_000,
  MIN_SERVER_DELAY: 100,
  /** Recent event ids remembered for cross-handover de-duplication. */
  DEDUPE_WINDOW: 256,
  /** How long the leader waits for "I'm visible" replies before pausing (ms). */
  VISIBILITY_GATHER_TIMEOUT: 150,
  /** Persisted resume cursors older than this are ignored (ms). */
  PERSIST_MAX_AGE: 300_000,
  /** Min gap between cursor writes to storage (ms). */
  PERSIST_INTERVAL: 1000,
  /** Longest we wait for an async storage provider before connecting without it (ms). */
  STORAGE_LOAD_TIMEOUT: 1000,
  /** Max buffered items in an un-consumed `stream()` before oldest are dropped. */
  STREAM_BUFFER: 1000,
} as const;
