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
    type Probe = { orig: Element; text: string; frames: { top: number | null; st: number; len: number; connected: boolean }[]; removed: number; stop: boolean };
    const probe: Probe = { orig: pick.p, text, frames: [], removed: 0, stop: false };
    (window as unknown as { __fold: Probe }).__fold = probe;
    new MutationObserver((mutations) => {
      for (const mutation of mutations) for (const node of mutation.removedNodes) {
        if (node === probe.orig || (node.nodeType === 1 && (node as Element).contains(probe.orig))) probe.removed += 1;
      }
    }).observe(el, { childList: true, subtree: true });
    const tick = () => {
      const copies = [...el.querySelectorAll("p")].filter((p) => p.textContent?.startsWith(text));
      const current = copies.at(-1);
      probe.frames.push({ top: current ? current.getBoundingClientRect().top - el.getBoundingClientRect().top : null,
        st: el.scrollTop, len: current?.textContent?.length ?? 0, connected: probe.orig.isConnected });
      if (!probe.stop) requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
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
