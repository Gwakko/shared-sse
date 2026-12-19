import { test, expect, type BrowserContext, type Page } from '@playwright/test';

const SERVER = 'http://localhost:3100';
const auth = { Authorization: 'Bearer demo-token', 'Content-Type': 'application/json' };

const publish = async (event: string, data: unknown = 1) => {
  const r = await fetch(`${SERVER}/publish`, { method: 'POST', headers: auth, body: JSON.stringify({ event, data }) });
  expect(r.status).toBe(201);
  return ((await r.json()) as { id: number }).id;
};
const clients = async () => ((await (await fetch(`${SERVER}/health`)).json()) as { clients: number }).clients;

async function openTab(ctx: BrowserContext, params: Record<string, string> = {}): Promise<Page> {
  const page = await ctx.newPage();
  await page.goto('/?' + new URLSearchParams({ port: '3100', ...params }));
  await page.waitForFunction(() => (window as any).ready === true);
  return page;
}
const events = (p: Page, names?: string[]) =>
  p.evaluate((n) => (window as any).events.filter((e: any) => !n || n.includes(e.event)).map((e: any) => `${e.event}:${e.id}`), names ?? null);
const role = (p: Page) => p.evaluate(() => (window as any).sse.tabRole as string);
const connected = (p: Page) => p.waitForFunction(() => (window as any).sse.connected === true);

for (const election of ['locks', 'broadcast']) {
  test.describe(`election: ${election}`, () => {
    test('three tabs share ONE server connection and all receive every event', async ({ browser }) => {
      const ctx = await browser.newContext();
      const tabs = [await openTab(ctx, { election }), await openTab(ctx, { election }), await openTab(ctx, { election })];
      for (const t of tabs) await connected(t);
      await expect.poll(clients).toBe(1);
      expect((await Promise.all(tabs.map(role))).filter((r) => r === 'leader')).toHaveLength(1);

      const id = await publish('ping', 'x');
      for (const t of tabs) await expect.poll(() => events(t, ['ping'])).toEqual([`ping:${id}`]);
      await ctx.close();
    });

    test('closing the leader hands over: still ONE connection, no lost or duplicated events', async ({ browser }) => {
      const ctx = await browser.newContext();
      const tabs = [await openTab(ctx, { election }), await openTab(ctx, { election }), await openTab(ctx, { election })];
      for (const t of tabs) await connected(t);
      const ids: number[] = [await publish('n'), await publish('n')];

      const roles = await Promise.all(tabs.map(role));
      const leader = tabs[roles.indexOf('leader')]!;
      const rest = tabs.filter((t) => t !== leader);
      await leader.close();
      ids.push(await publish('n')); // possibly published while nobody leads
      for (const t of rest) await expect.poll(() => events(t, ['n']), { timeout: 15_000 }).toEqual(ids.map((i) => `n:${i}`));
      ids.push(await publish('n'));
      for (const t of rest) await expect.poll(() => events(t, ['n'])).toEqual(ids.map((i) => `n:${i}`));
      await expect.poll(clients).toBe(1);
      expect((await Promise.all(rest.map(role))).filter((r) => r === 'leader')).toHaveLength(1);
      await ctx.close();
    });
  });
}

for (const election of ['locks', 'broadcast']) {
  test(`pause() holds the stream for every tab, even across a leader change (${election}); resume() replays what was missed`, async ({ browser }) => {
    const ctx = await browser.newContext();
    const tabs = [await openTab(ctx, { election }), await openTab(ctx, { election }), await openTab(ctx, { election })];
    for (const t of tabs) await connected(t);
    const first = await publish('p');
    for (const t of tabs) await expect.poll(() => events(t, ['p'])).toEqual([`p:${first}`]);

    const roles = await Promise.all(tabs.map(role));
    const follower = tabs[roles.indexOf('follower')]!;
    await follower.evaluate(() => (window as any).sse.pause());
    await expect.poll(clients).toBe(0);
    const missed = await publish('p');
    await new Promise((r) => setTimeout(r, 500));
    for (const t of tabs) expect(await events(t, ['p'])).toEqual([`p:${first}`]);

    const leader = tabs[roles.indexOf('leader')]!;
    await leader.close(); // the new leader must not open the stream while on hold
    await new Promise((r) => setTimeout(r, 1500));
    expect(await clients()).toBe(0);

    const rest = tabs.filter((t) => t !== leader);
    await rest[0]!.evaluate(() => (window as any).sse.resume());
    for (const t of rest) await expect.poll(() => events(t, ['p']), { timeout: 15_000 }).toEqual([`p:${first}`, `p:${missed}`]);
    await expect.poll(clients).toBe(1);
    await ctx.close();
  });
}

/** Pretend the tab is hidden / visible (headless browsers have no real tab switching). */
const setHidden = (p: Page, hidden: boolean) =>
  p.evaluate((h) => {
    Object.defineProperty(document, 'hidden', { configurable: true, get: () => h });
    document.dispatchEvent(new Event('visibilitychange'));
  }, hidden);

test('pauseWhenHidden: the stream closes while every tab is hidden and resumes, losslessly, when one shows', async ({ browser }) => {
  const ctx = await browser.newContext();
  const [a, b] = [await openTab(ctx, { pauseHidden: '300' }), await openTab(ctx, { pauseHidden: '300' })];
  for (const t of [a, b]) await connected(t);
  await expect.poll(clients).toBe(1);
  const first = await publish('v');
  for (const t of [a, b]) await expect.poll(() => events(t, ['v'])).toEqual([`v:${first}`]);

  await setHidden(a, true);
  await new Promise((r) => setTimeout(r, 1200));
  expect(await clients()).toBe(1); // b is still visible: keep streaming

  await setHidden(b, true);
  await expect.poll(clients, { timeout: 8000 }).toBe(0); // everybody hidden: closed
  const missed = await publish('v');
  await new Promise((r) => setTimeout(r, 400));
  expect(await events(a, ['v'])).toEqual([`v:${first}`]);

  await setHidden(a, false);
  for (const t of [a, b]) await expect.poll(() => events(t, ['v']), { timeout: 10_000 }).toEqual([`v:${first}`, `v:${missed}`]);
  await expect.poll(clients).toBe(1);
  await ctx.close();
});

test('reload keeps sessionStorage: the replay covers exactly what was missed', async ({ browser }) => {
  const ctx = await browser.newContext();
  const page = await openTab(ctx, { storage: 'session' });
  await connected(page);
  const first = await publish('r');
  await expect.poll(() => events(page, ['r'])).toEqual([`r:${first}`]);
  await page.evaluate(() => (window as any).sse.disconnect()); // leaves the group; flushes the cursor
  const missed = [await publish('r'), await publish('r')];
  await page.reload();
  await page.waitForFunction(() => (window as any).ready === true);
  await connected(page);
  await expect.poll(() => events(page, ['r'])).toEqual(missed.map((i) => `r:${i}`)); // not `first` again, nothing skipped
  await ctx.close();
});

test('topics: the stream carries only the union of what the tabs asked for', async ({ browser }) => {
  const ctx = await browser.newContext();
  const a = await openTab(ctx, { topics: 'alpha' });
  const b = await openTab(ctx, { topics: 'beta' });
  await connected(a);
  await connected(b);
  await expect.poll(clients).toBe(1);
  await a.waitForTimeout(300); // let the leader settle on the union (it reconnects once if it started with a subset)
  await connected(a);
  await connected(b);

  const ia = await publish('alpha');
  await publish('gamma'); // nobody asked for it
  const ib = await publish('beta');
  for (const t of [a, b]) await expect.poll(() => events(t)).toEqual([`alpha:${ia}`, `beta:${ib}`]);

  await b.evaluate(() => (window as any).sse.subscribe('gamma'));
  await expect.poll(async () => (await events(a)).length, { timeout: 10_000 }).toBeGreaterThanOrEqual(2);
  const ig = await publish('gamma');
  for (const t of [a, b]) await expect.poll(() => events(t, ['gamma'])).toContain(`gamma:${ig}`);
  await ctx.close();
});

test.describe('SharedWorker transport (real SharedWorker)', () => {
  test('three tabs share ONE connection owned by the worker; nobody leads among tabs', async ({ browser }) => {
    const ctx = await browser.newContext();
    const tabs = [await openTab(ctx, { worker: '1' }), await openTab(ctx, { worker: '1' }), await openTab(ctx, { worker: '1' })];
    for (const t of tabs) await connected(t);
    await expect.poll(clients).toBe(1);
    expect(await Promise.all(tabs.map(role))).toEqual(['follower', 'follower', 'follower']);
    const id = await publish('w', 'x');
    for (const t of tabs) await expect.poll(() => events(t, ['w'])).toEqual([`w:${id}`]);
    await ctx.close();
  });

  test('a worker that dies with its creating tab (Safari) is re-created by the remaining tabs', async ({ browser }) => {
    const ctx = await browser.newContext();
    const [a, b] = [await openTab(ctx, { worker: '1', silence: '2000' }), await openTab(ctx, { worker: '1', silence: '2000' })];
    for (const t of [a, b]) await connected(t);
    const first = await publish('w');
    await expect.poll(() => events(b, ['w'])).toEqual([`w:${first}`]);
    await a.close();
    const second = await publish('w'); // missed while the worker is down: replayed from Last-Event-ID
    await expect.poll(() => events(b, ['w']), { timeout: 15_000 }).toEqual([`w:${first}`, `w:${second}`]);
    await ctx.close();
  });

  test('closing tabs — including the first — never interrupts the stream (no handover gap)', async ({ browser, browserName }) => {
    // WebKit ends a SharedWorker with the page that created it: the stream is covered by the next test.
    test.skip(browserName === 'webkit', 'Safari terminates the SharedWorker with its creating tab');
    const ctx = await browser.newContext();
    const [a, b, c] = [await openTab(ctx, { worker: '1' }), await openTab(ctx, { worker: '1' }), await openTab(ctx, { worker: '1' })];
    for (const t of [a, b, c]) await connected(t);
    const ids = [await publish('w')];
    await a.close();
    ids.push(await publish('w'));
    await b.close();
    ids.push(await publish('w'));
    await expect.poll(() => events(c, ['w'])).toEqual(ids.map((i) => `w:${i}`));
    await expect.poll(clients).toBe(1);
    expect(await c.evaluate(() => (window as any).states.filter((s: string) => s === 'reconnecting' || s === 'connecting').length)).toBeLessThanOrEqual(1);
    await ctx.close();
  });

  test('the server connection closes after the last tab goes away', async ({ browser }) => {
    const ctx = await browser.newContext();
    const a = await openTab(ctx, { worker: '1' });
    await connected(a);
    await expect.poll(clients).toBe(1);
    await a.close();
    await expect.poll(clients, { timeout: 10_000 }).toBe(0);
    await ctx.close();
  });

  test('topics work through the worker too', async ({ browser }) => {
    const ctx = await browser.newContext();
    const a = await openTab(ctx, { worker: '1', topics: 'alpha' });
    const b = await openTab(ctx, { worker: '1', topics: 'beta' });
    await connected(a);
    await connected(b);
    await a.waitForTimeout(400);
    await connected(a);
    const ia = await publish('alpha');
    await publish('gamma');
    const ib = await publish('beta');
    for (const t of [a, b]) await expect.poll(() => events(t)).toEqual([`alpha:${ia}`, `beta:${ib}`]);
    await ctx.close();
  });
});
