import { expect, test } from "@playwright/test";

type TraceEvent = {
  name?: string;
  ph?: string;
  ts?: number;
  dur?: number;
  args?: { elementCount?: number; data?: { message?: string } };
};

const CLEAR_MARKER = "scroll-active-cleared";
const OPENS = 5;
const FIXTURE = "/tests/task-chat-scroll-active.html";

test("clearing the scroll-active mark restyles only the scroller", async ({ context }, testInfo) => {
  const measurements: Array<{
    open: number;
    elementCount: number;
    styleRecalcMs: number;
    scrollerDescendants: number;
    scrollerChangedWhileActive: boolean;
    childUnchangedWhileActive: boolean;
  }> = [];

  for (let open = 1; open <= OPENS; open++) {
    const page = await context.newPage();
    const session = await context.newCDPSession(page);
    const events: TraceEvent[] = [];
    session.on("Tracing.dataCollected", ({ value }) => events.push(...(value as TraceEvent[])));
    const tracingComplete = new Promise<void>((resolve) => session.once("Tracing.tracingComplete", () => resolve()));
    await session.send("Tracing.start", { categories: "devtools.timeline", transferMode: "ReportEvents" });

    await page.goto(FIXTURE, { waitUntil: "domcontentloaded" });
    const scroller = page.getByTestId("task-chat-scroller");
    await expect(scroller).toBeVisible({ timeout: 30_000 });
    await expect(scroller).toHaveAttribute("data-scroll-active", "true", { timeout: 30_000 });
    const scrollerDescendants = await page.locator('[data-testid="task-chat-scroller"] *').count();

    const colors = () =>
      page.evaluate(() => {
        const root = document.querySelector<HTMLElement>('[data-testid="task-chat-scroller"]')!;
        const child = root.firstElementChild as HTMLElement;
        return { scroller: getComputedStyle(root).scrollbarColor, child: getComputedStyle(child).scrollbarColor };
      });
    const activeColors = await colors();

    await expect(scroller).not.toHaveAttribute("data-scroll-active", "true", { timeout: 10_000 });
    await page.evaluate((marker) => console.timeStamp(marker), CLEAR_MARKER);
    await session.send("Tracing.end");
    await tracingComplete;

    const marker = events.find((event) => event.name === "TimeStamp" && event.args?.data?.message === CLEAR_MARKER);
    if (!marker?.ts) throw new Error("The scroll-active clear marker is missing from the trace");
    const styleEvent = events
      .filter((event) => event.name === "UpdateLayoutTree" && event.ph === "X" && typeof event.ts === "number" && event.ts <= marker.ts!)
      .sort((a, b) => a.ts! - b.ts!)
      .at(-1);
    if (!styleEvent) throw new Error("The scroll-active clear has no UpdateLayoutTree trace event");

    const idleColors = await colors();
    measurements.push({
      open,
      elementCount: styleEvent.args?.elementCount ?? -1,
      styleRecalcMs: Number(((styleEvent.dur ?? 0) / 1000).toFixed(3)),
      scrollerDescendants,
      scrollerChangedWhileActive: activeColors.scroller !== idleColors.scroller,
      childUnchangedWhileActive: activeColors.child === idleColors.child,
    });
    await page.close();
  }

  console.log(JSON.stringify({ opens: OPENS, measurements }));
  await testInfo.attach("scroll-active-restyle.json", {
    body: JSON.stringify({ opens: OPENS, measurements }, null, 2),
    contentType: "application/json",
  });

  // The clear should update the scroller, not recalculate the whole message subtree.
  expect(Math.max(...measurements.map((measurement) => measurement.elementCount))).toBeLessThan(20);
  expect(measurements.every((measurement) => measurement.scrollerChangedWhileActive)).toBe(true);
  expect(measurements.every((measurement) => measurement.childUnchangedWhileActive)).toBe(true);
});
