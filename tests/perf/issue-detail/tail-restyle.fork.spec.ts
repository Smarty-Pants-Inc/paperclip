import fs from "node:fs";
import { errors, expect, test, type CDPSession, type Page } from "@playwright/test";

interface TailFixture {
  prefix: string;
  identifier: string;
}

// The fault shows only on a padded task: one whose newest messages render more
// than 500 elements in the thread (for example 260 comments, 130 runs, 17 cards
// and 360 activity records). Without that task the case is skipped.
const FIXTURE_FILE = process.env.PAPERCLIP_ISSUE_PERF_FIXTURE_FILE;

test.skip(!FIXTURE_FILE, "The tail restyle case needs a padded task: set PAPERCLIP_ISSUE_PERF_FIXTURE_FILE to its JSON { prefix, identifier } on the disposable PAPERCLIP_ISSUE_PERF_BASE_URL server");

function readFixture(file: string): TailFixture {
  const fixture = JSON.parse(fs.readFileSync(file, "utf8")) as Partial<TailFixture>;
  if (!fixture.prefix || !fixture.identifier) throw new Error(`Task chat fixture ${file} needs prefix and identifier`);
  return { prefix: fixture.prefix, identifier: fixture.identifier };
}

test.use({
  viewport: { width: 1440, height: 900 },
  serviceWorkers: "block",
  launchOptions: process.env.PAPERCLIP_CHROMIUM_EXECUTABLE_PATH
    ? { executablePath: process.env.PAPERCLIP_CHROMIUM_EXECUTABLE_PATH }
    : {},
});

const SCROLLER = '[data-testid="task-chat-scroller"]';
const THREAD = '[data-testid="task-chat-thread"]';

async function observeMutations(page: Page) {
  await page.addInitScript(() => {
    const state = window as unknown as { __lastMutationAt: number; __mutationCount: number };
    state.__lastMutationAt = performance.now();
    state.__mutationCount = 0;
    new MutationObserver((records) => {
      state.__lastMutationAt = performance.now();
      state.__mutationCount += records.length;
    }).observe(document, { attributes: true, childList: true, subtree: true });
  });
}

async function waitForNewestVisible(page: Page) {
  await page.waitForFunction(() => {
    const ready = document.querySelector('[data-testid="task-chat-thread"] > [aria-busy="false"]');
    const scroller = document.querySelector<HTMLElement>('[data-testid="task-chat-scroller"]');
    const composer = document.querySelector('[data-testid="task-chat-composer-stack"] [contenteditable="true"]');
    const newest = [...document.querySelectorAll<HTMLElement>('[id^="comment-"]')].at(-1);
    if (!ready || !scroller || !composer || !newest) return false;
    const viewport = scroller.getBoundingClientRect();
    const rect = newest.getBoundingClientRect();
    return rect.height > 0 && rect.bottom > viewport.top && rect.top < viewport.bottom;
  }, null, { timeout: 60_000, polling: "raf" }).catch((error: unknown) => {
    if (!(error instanceof errors.TimeoutError)) throw error;
    throw new Error("The newest message did not enter the ready task viewport with a composer. Check the padded task in PAPERCLIP_ISSUE_PERF_FIXTURE_FILE.", { cause: error });
  });
}

async function readStream(session: CDPSession, stream: string) {
  let text = "";
  for (;;) {
    const chunk = await session.send("IO.read", { handle: stream, size: 1024 * 1024 });
    text += Buffer.from(chunk.data, chunk.base64Encoded ? "base64" : "utf8").toString();
    if (chunk.eof) break;
  }
  await session.send("IO.close", { handle: stream });
  return text;
}

test("after the newest task message is visible, no style recalculation touches more than 500 elements", async ({ page }, testInfo) => {
  const fixture = readFixture(FIXTURE_FILE!);
  await observeMutations(page);
  const session = await page.context().newCDPSession(page);
  await session.send("Tracing.start", {
    categories: "devtools.timeline,blink.user_timing,disabled-by-default-devtools.timeline",
    options: "record-as-much-as-possible",
    transferMode: "ReturnAsStream",
  });
  await page.goto(`/${fixture.prefix}/issues/${fixture.identifier}`, { waitUntil: "domcontentloaded" });
  await waitForNewestVisible(page);
  await page.evaluate(() => performance.mark("newest-visible"));
  // Quiet means no DOM mutations for two seconds; visibility is observed, not timed.
  await page.waitForFunction(() => {
    const state = window as unknown as { __lastMutationAt: number };
    return performance.now() - state.__lastMutationAt >= 2000;
  }, null, { timeout: 12_000, polling: 100 });
  await page.evaluate(() => performance.mark("quiet-end"));
  const complete = new Promise<any>((resolve) => session.on("Tracing.tracingComplete", resolve));
  await session.send("Tracing.end");
  const { stream } = await complete;
  const trace = JSON.parse(await readStream(session, stream)) as { traceEvents: Array<any> };
  const mark = trace.traceEvents.find((event) => event.name === "newest-visible");
  const quiet = trace.traceEvents.find((event) => event.name === "quiet-end");
  const recalculations = trace.traceEvents
    .filter((event) => event.name === "UpdateLayoutTree" && event.ts >= mark.ts && event.ts <= quiet.ts)
    .map((event) => ({
      atMs: Number(((event.ts - mark.ts) / 1000).toFixed(1)),
      durationMs: Number(((event.dur ?? 0) / 1000).toFixed(1)),
      elements: event.args?.elementCount ?? null,
    }));
  const maxElements = Math.max(0, ...recalculations.map((entry) => entry.elements ?? 0));
  const report = {
    url: page.url(),
    recalculations,
    maxElements,
    dataScrollActive: await page.locator(SCROLLER).getAttribute("data-scroll-active"),
    threadStyle: await page.locator(THREAD).getAttribute("style"),
    mutations: await page.evaluate(() => (window as unknown as { __mutationCount: number }).__mutationCount),
  };
  console.log(JSON.stringify(report));
  await testInfo.attach("tail-restyle.json", { body: JSON.stringify(report, null, 2), contentType: "application/json" });
  expect(maxElements).toBeLessThanOrEqual(500);
});
