import { SSE_DEFAULTS } from './constants';
import { SseError } from './errors';
import type { SseMessage } from './types';

export interface SseParserHandlers {
  onEvent(message: SseMessage): void;
  /** `retry:` field (milliseconds). */
  onRetry?(ms: number): void;
  /** `id:` field accepted (sticky last-event-id). */
  onId?(id: string): void;
  /** `: comment` line (keep-alives). */
  onComment?(text: string): void;
}

/**
 * Incremental parser for the `text/event-stream` format
 * (https://html.spec.whatwg.org/multipage/server-sent-events.html#parsing-an-event-stream).
 *
 * Handles what ad-hoc parsers get wrong: CR / LF / CRLF line ends (including a
 * CRLF split across chunks), a leading BOM, multi-line `data:`, `id:` with NUL
 * (ignored), non-numeric `retry:` (ignored), and discards a trailing
 * incomplete event at end of stream. Enforces a size cap so a hostile or
 * broken server cannot make the tab buffer unbounded data.
 */
export class SseParser {
  private buf = '';
  private skipLF = false;
  private atStart = true;
  private dataLines: string[] = [];
  private dataSize = 0;
  private eventType = '';
  private ownId: string | undefined;

  constructor(
    private readonly handlers: SseParserHandlers,
    private readonly maxSize: number = SSE_DEFAULTS.MAX_EVENT_SIZE,
  ) {}

  feed(chunk: string): void {
    if (chunk.length === 0) return;
    let s = this.buf + chunk;
    this.buf = '';

    if (this.atStart) {
      if (s.charCodeAt(0) === 0xfeff) s = s.slice(1);
      this.atStart = false;
    }
    if (this.skipLF) {
      if (s.charCodeAt(0) === 10) s = s.slice(1);
      this.skipLF = false;
    }

    let pos = 0;
    for (let i = 0; i < s.length; i++) {
      const c = s.charCodeAt(i);
      if (c !== 10 && c !== 13) continue;
      this.line(s.slice(pos, i));
      if (c === 13) {
        if (i + 1 < s.length) {
          if (s.charCodeAt(i + 1) === 10) i++;
        } else {
          this.skipLF = true; // CR at chunk end: swallow a LF that starts the next chunk
        }
      }
      pos = i + 1;
    }

    this.buf = s.slice(pos);
    if (this.buf.length > this.maxSize) {
      throw new SseError('protocol', `SSE line exceeds maxEventSize (${this.maxSize})`);
    }
  }

  /** End of stream: an incomplete trailing event is discarded per spec. */
  reset(): void {
    this.buf = '';
    this.skipLF = false;
    this.atStart = true;
    this.dataLines = [];
    this.dataSize = 0;
    this.eventType = '';
    this.ownId = undefined;
  }

  private line(line: string): void {
    if (line.length === 0) {
      this.dispatch();
      return;
    }
    if (line.charCodeAt(0) === 58 /* : */) {
      this.handlers.onComment?.(line.slice(1));
      return;
    }

    const colon = line.indexOf(':');
    let field: string;
    let value: string;
    if (colon === -1) {
      field = line;
      value = '';
    } else {
      field = line.slice(0, colon);
      value = line.slice(colon + 1);
      if (value.charCodeAt(0) === 32) value = value.slice(1);
    }

    switch (field) {
      case 'data':
        this.dataSize += value.length + 1;
        if (this.dataSize > this.maxSize) {
          throw new SseError('protocol', `SSE event exceeds maxEventSize (${this.maxSize})`);
        }
        this.dataLines.push(value);
        break;
      case 'event':
        this.eventType = value;
        break;
      case 'id':
        // Spec: ignore ids containing NUL.
        if (!value.includes('\0')) {
          this.ownId = value; // committed at dispatch, not here (an event cut mid-way must not advance the cursor)
        }
        break;
      case 'retry':
        if (/^\d+$/.test(value)) this.handlers.onRetry?.(Number(value));
        break;
      default:
        break; // unknown fields are ignored
    }
  }

  private dispatch(): void {
    const lines = this.dataLines;
    const event = this.eventType || 'message';
    const id = this.ownId;
    this.dataLines = [];
    this.dataSize = 0;
    this.eventType = '';
    this.ownId = undefined;
    if (id !== undefined) this.handlers.onId?.(id); // spec: last-event-id buffer is set on dispatch
    if (lines.length === 0) return; // no data → nothing to dispatch
    this.handlers.onEvent({ event, data: lines.join('\n'), id });
  }
}
