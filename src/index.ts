// Core
export { SharedEventSource, type ListenOptions, type BatchOptions } from './SharedEventSource';

export { EventSourceCompat, type EventSourceCompatInit } from './compat';

// Building blocks (advanced usage / reuse without tab sharing)
export { SseConnection, parseRetryAfter } from './SseConnection';
export { SseParser } from './SseParser';
export { MessageBus } from './MessageBus';
export { TabCoordinator } from './TabCoordinator';
export { LockCoordinator } from './LockCoordinator';
export type { Coordinator } from './Coordinator';
export { SubscriptionManager } from './SubscriptionManager';
export { SseError } from './errors';
export { safeJsonParse, resolveSafeUrl } from './utils/security';
export { memoryStorage, noopStorage, webStorage, cookieStorage, prefixedStorage } from './storage';
export { StateStore } from './persistence';
export { fromSchemas } from './validation';
export type { SchemaLike } from './validation';
export type { SharedWorkerLike } from './worker/protocol';

export type { MetricName, MetricEvent, MetricsSnapshot } from './metrics';
export type { SseErrorCode, SerializedSseError } from './errors';
export type { SseParserHandlers } from './SseParser';
export type { StorageProvider, CookieStorageOptions } from './storage';
export type { PersistOptions } from './persistence';
export type {
  SharedEventSourceOptions,
  TokenRefreshOptions,
  SseConnectionOptions,
  ConnectionState,
  ReconnectInfo,
  TabRole,
  Unsubscribe,
  EventHandler,
  EventMeta,
  EventMap,
  SseMessage,
  BusMessage,
  Logger,
  HeadersResolver,
  PageVisibility,
} from './types';
