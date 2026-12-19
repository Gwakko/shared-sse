import { describe, it, expect } from 'vitest';
import { SseParser } from '../src/SseParser';
import type { SseMessage } from '../src/types';

function parse(chunks: string[], max?: number) {
  const events: SseMessage[] = [];
  const retries: number[] = [];
  const comments: string[] = [];
  const ids: string[] = [];
  const p = new SseParser(
    { onEvent: (m) => events.push(m), onRetry: (r) => retries.push(r), onComment: (c) => comments.push(c), onId: (i) => ids.push(i) },
    max,
  );
  for (const c of chunks) p.feed(c);
  return { events, retries, comments, ids, p };
}

describe('SseParser — id commit', () => {
  it('does not report an id until its event is dispatched', () => {
    const r = parse(['id: 5\n', 'data: x\n']);
    expect(r.ids).toEqual([]);
    r.p.feed('\n');
    expect(r.ids).toEqual(['5']);
    expect(r.events).toHaveLength(1);
  });

  it('an event cut off mid-way (reset) never advances the id', () => {
    const r = parse(['id: 5\ndata: half']);
    r.p.reset();
    r.p.feed('data: next\n\n');
    expect(r.ids).toEqual([]);
    expect(r.events[0]!.id).toBeUndefined();
  });

  it('an id-only block still commits its id', () => {
    expect(parse(['id: 9\n\n']).ids).toEqual(['9']);
  });

  it('ignores ids containing NUL', () => {
    expect(parse(['id: a\0b\ndata: x\n\n']).ids).toEqual([]);
  });
});

describe('SseParser', () => {
  it('parses a simple event', () => {
    expect(parse(['data: hi\n\n']).events).toEqual([{ event: 'message', data: 'hi', id: undefined }]);
  });

  it('joins multi-line data and uses event/id', () => {
    const { events } = parse(['event: tick\nid: 7\ndata: a\ndata: b\n\n']);
    expect(events).toEqual([{ event: 'tick', data: 'a\nb', id: '7' }]);
  });

  it('handles CRLF, CR and LF line endings', () => {
    expect(parse(['data: 1\r\n\r\ndata: 2\r\rdata: 3\n\n']).events.map((e) => e.data)).toEqual(['1', '2', '3']);
  });

  it('handles CRLF split across chunks', () => {
    expect(parse(['data: x\r', '\n\r', '\n']).events.map((e) => e.data)).toEqual(['x']);
  });

  it('handles an event split at every byte boundary', () => {
    const raw = 'event: a\nid: 1\ndata: hello\ndata: world\n\n: ka\n\ndata: two\n\n';
    const { events, comments } = parse([...raw]);
    expect(events.map((e) => e.data)).toEqual(['hello\nworld', 'two']);
    expect(comments).toEqual([' ka']);
  });

  it('strips a leading BOM', () => {
    expect(parse(['\uFEFFdata: ok\n\n']).events[0]?.data).toBe('ok');
  });

  it('strips only one leading space after the colon', () => {
    expect(parse(['data:  two\n\ndata:none\n\n']).events.map((e) => e.data)).toEqual([' two', 'none']);
  });

  it('treats a field with no colon as empty value (data → empty line)', () => {
    expect(parse(['data\n\n']).events).toEqual([{ event: 'message', data: '', id: undefined }]);
  });

  it('does not dispatch when there is no data, but still records id', () => {
    const { events, ids } = parse(['id: 5\n\n']);
    expect(events).toEqual([]);
    expect(ids).toEqual(['5']);
  });

  it('ignores ids containing NUL', () => {
    const { ids } = parse(['id: a\0b\ndata: x\n\n']);
    expect(ids).toEqual([]);
  });

  it('accepts only numeric retry', () => {
    expect(parse(['retry: 1500\n\nretry: abc\n\nretry: 12x\n\n']).retries).toEqual([1500]);
  });

  it('ignores unknown fields', () => {
    expect(parse(['foo: bar\ndata: x\n\n']).events).toHaveLength(1);
  });

  it('discards an incomplete trailing event on reset', () => {
    const { events, p } = parse(['data: done\n\ndata: partial']);
    p.reset();
    p.feed('\n\n');
    expect(events.map((e) => e.data)).toEqual(['done']);
  });

  it('does not inherit id between events', () => {
    const { events } = parse(['id: 1\ndata: a\n\ndata: b\n\n']);
    expect(events.map((e) => e.id)).toEqual(['1', undefined]);
  });

  it('keeps hostile event names as plain strings', () => {
    expect(parse(['event: __proto__\ndata: 1\n\n']).events[0]?.event).toBe('__proto__');
  });

  it('throws on an over-long line (no newline) instead of buffering forever', () => {
    expect(() => parse(['data: ' + 'x'.repeat(200)], 100)).toThrow(/maxEventSize/);
  });

  it('throws on an event whose data lines add up past the cap', () => {
    const chunk = 'data: ' + 'x'.repeat(40) + '\n';
    expect(() => parse([chunk, chunk, chunk], 100)).toThrow(/maxEventSize/);
  });
});
