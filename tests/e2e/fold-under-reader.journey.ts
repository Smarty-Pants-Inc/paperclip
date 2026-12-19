import { expect, test, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Fork spec. A reader who has scrolled up in a running reply keeps the text they are reading:
// when the final answer arrives, the work rows stay drawn until the reader is back at the end.
// A reader at the end gets the fold at once. Real server, real Runner, real browser; only the
// model is scripted (tests/e2e/fixtures/fold-under-reader-codex.mjs).
// Run: pnpm exec playwright test --config tests/e2e/playwright-fold-under-reader.config.ts
test.setTimeout(240_000);

const SCROLLER = '[data-testid="task-chat-scroller"]';
let chatUrl = "";
let nextTag = 0;
let originalSettings: Record<string, unknown> = {};

test.beforeAll(async ({ playwright }, info) => {
  const baseURL = info.project.use.baseURL!;
  const request = await playwright.request.newContext({ baseURL });
  originalSettings = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `Fold under reader ${Date.now()}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  chatUrl = `/${company.issuePrefix}/chats/${agent.id}`;
  await request.dispose();
});

test.afterAll(async ({ playwright }, info) => {
  const request = await playwright.request.newContext({ baseURL: info.project.use.baseURL! });
  await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: originalSettings.enableAgentChat, enableClassicTaskInterface: originalSettings.enableClassicTaskInterface,
      enableNativeRunner: originalSettings.enableNativeRunner },
  });
  await request.dispose();
});

interface Hold {
  text: string;
  distance: number;
  top: number;
}

const frames = (page: Page, count: number) => page.evaluate((n) => new Promise<void>((done) => {
  const next = (left: number) => (left <= 0 ? done() : requestAnimationFrame(() => next(left - 1)));
  next(n);
}), count);
const workedCount = (page: Page) => page.evaluate((sel) =>
  (document.querySelector(sel)?.textContent?.match(/Worked for/g) ?? []).length, SCROLLER);
const metrics = (page: Page) => page.evaluate((sel) => {
  const el = document.querySelector(sel)!;
  return { st: el.scrollTop, sh: el.scrollHeight, ch: el.clientHeight, dist: el.scrollHeight - el.scrollTop - el.clientHeight };
}, SCROLLER);

async function open(page: Page, width: number, height: number) {
  await page.setViewportSize({ width, height });
  await page.goto(chatUrl);
  const composer = page.getByRole("textbox", { name: "editable markdown" });
  await composer.waitFor();
  return composer;
}

async function send(page: Page, text: string) {
  const composer = page.getByRole("textbox", { name: "editable markdown" });
  await composer.click();
  await page.keyboard.type(text);
  await page.keyboard.press("Enter");
}

/** Starts a scripted run and waits until its `round`-th round of working text is drawn. */
async function startRun(page: Page, tag: string, round = 3) {
  const before = await workedCount(page);
  await send(page, `FOLD-UNDER-READER ${tag}`);
  await expect(page.locator(`${SCROLLER} p`, { hasText: `Working note ${tag} ${round}.3:` })).toBeVisible({ timeout: 90_000 });
  return before;
}

/** The reader wheels up until they sit `distance` px above the end, then holds one working paragraph. */
async function hold(page: Page, tag: string, distance: number): Promise<Hold> {
  const { width, height } = page.viewportSize()!;
  await page.mouse.move(width / 2, height / 2);
  let m = await metrics(page);
  for (let i = 0; i < 40 && Math.abs(m.dist - distance) > 8; i += 1) {
    const step = Math.min(100, Math.abs(distance - m.dist));
    await page.mouse.wheel(0, m.dist < distance ? -step : step);
    await frames(page, 6);
    m = await metrics(page);
  }
  expect(Math.abs(m.dist - distance), `reader positioned ${m.dist}px above the end`).toBeLessThanOrEqual(8);
  const held = await page.evaluate(({ sel, prefix: notePrefix }) => {
    const el = document.querySelector(sel)!;
    const box = el.getBoundingClientRect();
    const line = box.top + box.height * 0.45;
    const candidates = [...el.querySelectorAll("p")].filter((p) => (p.textContent ?? "").startsWith(notePrefix))
      .map((p) => ({ p, b: p.getBoundingClientRect() })).filter((x) => x.b.height > 0 && x.b.bottom > box.top + 20 && x.b.top < box.bottom - 20)
      .sort((a, b) => Math.abs((a.b.top + a.b.bottom) / 2 - line) - Math.abs((b.b.top + b.b.bottom) / 2 - line));
    const pick = candidates[0];
    if (!pick) return null;
    const text = pick.p.textContent!.split(":")[0] + ":";
    type Probe = { orig: Element; text: string; frames: { top: number | null; st: number; len: number; connected: boolean }[]; removed: number; stop: boolean; dirty: boolean };
    const probe: Probe = { orig: pick.p, text, frames: [], removed: 0, stop: false, dirty: false };
    (window as unknown as { __fold: Probe }).__fold = probe;
    new MutationObserver((mutations) => {
      probe.dirty = true;
      for (const mutation of mutations) for (const node of mutation.removedNodes) {
        if (node === probe.orig || (node.nodeType === 1 && (node as Element).contains(probe.orig))) probe.removed += 1;
      }
    }).observe(el, { childList: true, subtree: true });
    // Sample after the frame's rendering step (a message posted from the rAF callback runs after layout and
    // ResizeObserver delivery), so a correction made before paint is not counted as a frame that was seen.
    // A message can also run between one frame's rendering and the next, after the page changed the rows in a
    // task of its own: nothing was painted in between, so a sample taken after a change that no rendering
    // step has seen yet is dropped. The rAF callback of the next frame clears the mark.
    const channel = new MessageChannel();
    const tick = () => {
      if (probe.dirty) {
        if (!probe.stop) requestAnimationFrame(() => { probe.dirty = false; channel.port2.postMessage(0); });
        return;
      }
      const copies = [...el.querySelectorAll("p")].filter((p) => p.textContent?.startsWith(text));
      const current = copies.at(-1);
      probe.frames.push({ top: current ? current.getBoundingClientRect().top - el.getBoundingClientRect().top : null,
        st: el.scrollTop, len: current?.textContent?.length ?? 0, connected: probe.orig.isConnected });
      if (!probe.stop) requestAnimationFrame(() => { probe.dirty = false; channel.port2.postMessage(0); });
    };
    channel.port1.onmessage = tick;
    requestAnimationFrame(() => { probe.dirty = false; channel.port2.postMessage(0); });
    return { text, top: Math.round(pick.b.top - box.top) };
  }, { sel: SCROLLER, prefix: `Working note ${tag} ` });
  expect(held, "a working paragraph is in view").not.toBeNull();
  return { ...held!, distance: m.dist };
}

async function readHold(page: Page) {
  return page.evaluate(() => {
    const probe = (window as unknown as { __fold: { frames: { top: number | null; st: number; len: number; connected: boolean }[]; removed: number; stop: boolean } }).__fold;
    probe.stop = true;
    const tops = probe.frames.map((f) => f.top);
    const first = tops.find((t) => t !== null) as number;
    const st0 = probe.frames[0]!.st;
    return {
      frames: probe.frames.length,
      missingFrames: tops.filter((t) => t === null).length,
      drift: Math.max(...tops.filter((t): t is number => t !== null).map((t) => Math.abs(t - first))),
      scrollDrift: Math.max(...probe.frames.map((f) => Math.abs(f.st - st0))),
      removed: probe.removed,
      textShrank: Math.max(...probe.frames.map((f) => probe.frames[0]!.len - f.len)),
    };
  });
}

async function runEnds(page: Page, before: number) {
  await expect.poll(() => workedCount(page), { timeout: 120_000, intervals: [500] }).toBeGreaterThan(before);
}

for (const [name, width, height] of [["desktop 1280x800", 1280, 800], ["phone 390x844", 390, 844]] as const) {
  test(`${name}: the reader 150 px above the end keeps the paragraph through the final answer`, async ({ page }) => {
    const tag = `h${(nextTag += 1)}`;
    await open(page, width, height);
    const before = await startRun(page, tag);
    const held = await hold(page, tag, 150);
    await runEnds(page, before);
    await frames(page, 30);
    const result = await readHold(page);
    expect(result, JSON.stringify({ held, result })).toMatchObject({ missingFrames: 0, removed: 0, textShrank: 0 });
    expect(result.drift, "the paragraph's position").toBeLessThanOrEqual(1);
    expect(result.scrollDrift, "scrollTop (a clamp moves it)").toBeLessThanOrEqual(1);
  });
}

test("desktop: a paragraph held from the first round keeps its text, place and node through the whole run", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag, 1);
  const held = await hold(page, tag, 150);
  await runEnds(page, before);
  await frames(page, 30);
  const result = await readHold(page);
  expect(result, JSON.stringify({ held, result })).toMatchObject({ missingFrames: 0, removed: 0, textShrank: 0 });
  expect(result.drift, "the paragraph's position").toBeLessThanOrEqual(1);
  expect(result.scrollDrift, "scrollTop").toBeLessThanOrEqual(1);
});

test("desktop: a message sent mid-stream while holding keeps the paragraph", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag);
  const held = await hold(page, tag, 150);
  await send(page, `FOLD-B ${tag} one more thing`);
  await runEnds(page, before);
  await frames(page, 30);
  const result = await readHold(page);
  expect(result, JSON.stringify({ held, result })).toMatchObject({ missingFrames: 0, removed: 0, textShrank: 0 });
  expect(result.drift, "the paragraph's position").toBeLessThanOrEqual(1);
  expect(result.scrollDrift, "scrollTop").toBeLessThanOrEqual(1);
});

test("a reader at the end still gets the fold when the final answer arrives", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag);
  await expect.poll(async () => (await metrics(page)).dist, { timeout: 5_000 }).toBeLessThanOrEqual(2);
  await runEnds(page, before);
  // Folded: the working text is behind the run's disclosure, and the thread still ends at the last line.
  await expect(page.locator(`${SCROLLER} p`, { hasText: `Working note ${tag} ` })).toHaveCount(0);
  await expect(page.locator(`${SCROLLER} [data-work-disclosure]`).last()).toBeVisible();
  await expect.poll(async () => (await metrics(page)).dist, { timeout: 5_000 }).toBeLessThanOrEqual(2);
});

test("returning to the end folds the rows that were kept", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag);
  await hold(page, tag, 150);
  await runEnds(page, before);
  const notes = page.locator(`${SCROLLER} p`, { hasText: `Working note ${tag} ` });
  expect(await notes.count(), "the work rows are still drawn for a reader who is not at the end").toBeGreaterThan(0);
  await page.mouse.move(640, 400);
  for (let i = 0; i < 30 && (await metrics(page)).dist > 2; i += 1) {
    await page.mouse.wheel(0, 200);
    await frames(page, 4);
  }
  await expect(notes).toHaveCount(0, { timeout: 10_000 });
  await expect(page.locator(`${SCROLLER} [data-work-disclosure]`).last()).toBeVisible();
  await expect.poll(async () => (await metrics(page)).dist, { timeout: 5_000 }).toBeLessThanOrEqual(2);
});

const RUNS_AFTER = 2;

test("desktop: a paragraph held in an earlier run keeps its text and place when each later run ends", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag);
  const held = await hold(page, tag, 150);
  await runEnds(page, before);
  const history: unknown[] = [];
  for (let run = 1; run <= RUNS_AFTER; run += 1) {
    const worked = await workedCount(page);
    await send(page, `FOLD-UNDER-READER ${tag}r${run}`);
    await runEnds(page, worked);
    await frames(page, 30);
    history.push({ run, ...(await page.evaluate(() => {
      const probe = (window as unknown as { __fold: { frames: { top: number | null; st: number }[]; removed: number } }).__fold;
      const tops = probe.frames.map((f) => f.top).filter((t): t is number => t !== null);
      return { removed: probe.removed, missing: probe.frames.length - tops.length, drift: Math.max(...tops) - Math.min(...tops), st: Math.max(...probe.frames.map((f) => f.st)) - Math.min(...probe.frames.map((f) => f.st)) };
    })) });
  }
  const result = await readHold(page);
  expect(result, JSON.stringify({ held, history, result })).toMatchObject({ missingFrames: 0, textShrank: 0 });
  // The scroll position may move here: rows that move above the paragraph are compensated, and that is the point.
  expect(result.drift, "the paragraph's position").toBeLessThanOrEqual(1);
});

test("desktop: the kept work rows fold within a frame or two of the reader being back at the end", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag);
  await hold(page, tag, 150);
  await runEnds(page, before);
  await frames(page, 60);
  await page.evaluate(({ sel, prefix }) => {
    const el = document.querySelector(sel)!;
    const w = window as unknown as { __back?: { atEnd?: number; folded?: number; sampleAtEnd?: number } };
    w.__back = {};
    const tick = () => {
      const dist = el.scrollHeight - el.scrollTop - el.clientHeight;
      const drawn = [...el.querySelectorAll("p")].some((p) => (p.textContent ?? "").startsWith(prefix));
      if (dist <= 2 && w.__back!.atEnd === undefined) w.__back!.atEnd = performance.now();
      if (!drawn && w.__back!.folded === undefined) w.__back!.folded = performance.now();
      if (w.__back!.folded === undefined) requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }, { sel: SCROLLER, prefix: `Working note ${tag} ` });
  await page.mouse.move(640, 400);
  for (let i = 0; i < 30 && (await metrics(page)).dist > 2; i += 1) { await page.mouse.wheel(0, 200); await frames(page, 4); }
  await expect.poll(() => page.evaluate(() => (window as unknown as { __back: { folded?: number } }).__back.folded), { timeout: 15_000 }).toBeDefined();
  const back = await page.evaluate(() => (window as unknown as { __back: { atEnd: number; folded: number } }).__back);
  expect(back.folded - back.atEnd, "ms from the reader being back at the end to the fold").toBeLessThanOrEqual(100);
});

test("desktop: a message steered into the run while holding keeps the paragraph through every end", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag, 2);
  const held = await hold(page, tag, 150);
  await send(page, `FOLD-B ${tag} one more thing`);
  await runEnds(page, before);
  await frames(page, 30);
  // B is answered either inside this run (steered) or by a run of its own: wait for either to be over.
  await expect.poll(async () => (await page.locator(SCROLLER).innerText()).includes(`FOLD-B ${tag}`) && await page.getByRole("button", { name: /stop/i }).count() === 0, { timeout: 90_000, intervals: [500] }).toBe(true);
  await frames(page, 120);
  const result = await page.evaluate(() => {
    const probe = (window as unknown as { __fold: { frames: { top: number | null; st: number }[]; removed: number } }).__fold;
    const tops = probe.frames.map((f) => f.top).filter((t): t is number => t !== null);
    return { frames: probe.frames.length, drift: Math.max(...tops) - Math.min(...tops), st: Math.max(...probe.frames.map((f) => f.st)) - Math.min(...probe.frames.map((f) => f.st)), removals: probe.removed };
  });
  expect(result, JSON.stringify({ held, result })).toMatchObject({ drift: 0, st: 0 });
});

test("desktop: content inserted above the held paragraph is corrected before the next paint", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag);
  await hold(page, tag, 150);
  const inserts: unknown[] = [];
  for (const where of ["row-in-turn", "item-in-thread", "inside-held-row-above"] as const) {
    inserts.push(await page.evaluate(({ sel, text, where: at }) => {
      const el = document.querySelector(sel)!;
      const probe = (window as unknown as { __fold: { frames: { top: number | null; st: number }[] } }).__fold;
      const heldP = [...el.querySelectorAll("p")].filter((p) => p.textContent?.startsWith(text)).at(-1)!;
      const row = heldP.closest("[data-thread-anchor]") as HTMLElement;
      const item = row.closest("[data-thread-item-kind]") as HTMLElement;
      const make = () => { const d = document.createElement("div"); d.style.height = "169px"; d.textContent = "inserted"; d.setAttribute("data-thread-anchor", `ins-${at}`); return d; };
      const target = at === "item-in-thread" ? item : at === "row-in-turn" ? row : heldP.parentElement!;
      const topBefore = heldP.getBoundingClientRect().top;
      const at0 = probe.frames.length;
      target.parentElement!.insertBefore(make(), target);
      return { where: at, at0, topBefore, st0: el.scrollTop };
    }, { sel: SCROLLER, text: `Working note ${tag} `, where }));
    await frames(page, 8);
  }
  const result = await page.evaluate(() => {
    const probe = (window as unknown as { __fold: { frames: { top: number | null; st: number }[] } }).__fold;
    const tops = probe.frames.map((f) => f.top).filter((t): t is number => t !== null);
    return { drift: Math.max(...tops) - Math.min(...tops), perFrame: probe.frames.slice(-40).map((f) => `${Math.round(f.top ?? -1)}/${Math.round(f.st)}`).join(" ") };
  });
  await runEnds(page, before);
  expect(result.drift, JSON.stringify({ inserts, result })).toBeLessThanOrEqual(1);
});

test("desktop: content inserted above the first visible row still holds the paragraph", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 1280, 800);
  const before = await startRun(page, tag);
  await hold(page, tag, 150);
  const inserted = await page.evaluate((sel) => {
    const el = document.querySelector(sel)!;
    const box = el.getBoundingClientRect();
    const first = [...el.querySelectorAll<HTMLElement>("[data-thread-anchor]")].find((row) => {
      const r = row.getBoundingClientRect();
      return r.height > 0 && r.bottom > box.top && r.top < box.bottom;
    });
    if (!first) return null;
    const rows = [...el.querySelectorAll<HTMLElement>("[data-thread-anchor]")].map((row) => ({ r: row.getBoundingClientRect(), row }))
      .filter(({ r }) => r.height > 0 && r.bottom > box.top && r.top < box.bottom)
      .map(({ r, row }) => `${(row.dataset.threadAnchor ?? "").slice(-16)}@${Math.round(r.top - box.top)}+${Math.round(r.height)}`);
    const d = document.createElement("div");
    d.style.height = "169px";
    d.textContent = "inserted";
    d.setAttribute("data-thread-anchor", "inserted-above-first-visible");
    first.parentElement!.insertBefore(d, first);
    return `${first.dataset.threadAnchor ?? ""} rows: ${rows.join(" | ")}`;
  }, SCROLLER);
  expect(inserted, "a first visible row").not.toBeNull();
  await frames(page, 12);
  const result = await page.evaluate(() => {
    const probe = (window as unknown as { __fold: { frames: { top: number | null; st: number }[] } }).__fold;
    const tops = probe.frames.map((f) => f.top).filter((t): t is number => t !== null);
    return { drift: Math.max(...tops) - Math.min(...tops), missing: probe.frames.length - tops.length, perFrame: probe.frames.slice(-16).map((f) => `${Math.round(f.top ?? -1)}/${Math.round(f.st)}`).join(" ") };
  });
  await runEnds(page, before);
  expect(result.missing, JSON.stringify({ inserted, result })).toBe(0);
  expect(result.drift, JSON.stringify({ inserted, result })).toBeLessThanOrEqual(1);
});

test("phone 390x844: opening and closing the keyboard and rotating keep the reader's line", async ({ page }) => {
  const tag = `h${(nextTag += 1)}`;
  await open(page, 390, 844);
  const before = await startRun(page, tag);
  const held = await hold(page, tag, 150);
  const where = () => page.evaluate(({ sel, text }) => {
    const el = document.querySelector(sel)!;
    const p = [...el.querySelectorAll("p")].filter((n) => n.textContent?.startsWith(text)).at(-1);
    const box = el.getBoundingClientRect();
    return { top: p ? Math.round(p.getBoundingClientRect().top - box.top) : null, st: Math.round(el.scrollTop), ch: el.clientHeight };
  }, { sel: SCROLLER, text: held.text });
  const stages: Record<string, unknown>[] = [{ stage: "held", ...(await where()) }];
  // The on-screen keyboard shortens the viewport; closing it restores the height. Rotation swaps both sizes.
  for (const [stage, w, h] of [["keyboard open", 390, 500], ["keyboard closed", 390, 844], ["landscape", 844, 390], ["portrait again", 390, 844]] as const) {
    await page.setViewportSize({ width: w, height: h });
    await frames(page, 12);
    stages.push({ stage, ...(await where()) });
  }
  const [held0, , closed, , again] = stages as { top: number | null; st: number }[];
  // After each rotation, a row added above the row at the reading line (a third down the viewport) is corrected from
  // where that row now is: the row stays put.
  const trials: { size: string; row: string | null; before: number | null; after: number | null }[] = [];
  for (const [w, h] of [[844, 390], [390, 844], [844, 390], [390, 844]] as const) {
    await page.setViewportSize({ width: w, height: h });
    await frames(page, 12);
    const row = await page.evaluate(({ sel }) => {
      const el = document.querySelector(sel)!;
      const box = el.getBoundingClientRect();
      const at = document.elementFromPoint(box.left + box.width / 2, box.top + box.height / 3);
      const held = at?.closest('[data-thread-anchor]:not([data-thread-anchor^="inserted"])') as HTMLElement | null;
      if (!held) return null;
      (window as unknown as { __line: HTMLElement }).__line = held;
      const d = document.createElement("div");
      d.style.height = "169px";
      d.textContent = "inserted";
      d.setAttribute("data-thread-anchor", "inserted-after-rotation");
      const top = Math.round(held.getBoundingClientRect().top - box.top);
      held.parentElement!.insertBefore(d, held);
      return { id: held.dataset.threadAnchor ?? "", top };
    }, { sel: SCROLLER });
    await frames(page, 12);
    const after = await page.evaluate(({ sel }) => {
      const held = (window as unknown as { __line?: HTMLElement }).__line;
      return held?.isConnected ? Math.round(held.getBoundingClientRect().top - document.querySelector(sel)!.getBoundingClientRect().top) : null;
    }, { sel: SCROLLER });
    trials.push({ size: `${w}x${h}`, row: row?.id.slice(-24) ?? null, before: row?.top ?? null, after });
  }
  await runEnds(page, before);
  for (const t of trials) expect(t.row !== null && t.after !== null && Math.abs(t.after - t.before!) <= 1, JSON.stringify({ stages, trials })).toBe(true);
  expect(held0.top, JSON.stringify(stages)).not.toBeNull();
  expect(Math.abs(closed.top! - held0.top!), JSON.stringify(stages)).toBeLessThanOrEqual(1);
  expect(Math.abs(again.top! - held0.top!), JSON.stringify(stages)).toBeLessThanOrEqual(1);
});
