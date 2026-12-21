import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(120_000);

const MESSAGE = "First-frame composer fixture message";

type FrameSample = {
  index: number;
  at: number;
  messageVisible: boolean;
  messageTop: number | null;
  composerPresent: boolean;
  composerUsable: boolean;
  historyBusy: string | null;
};

type FrameState = { frames: FrameSample[]; frameCount: number };

async function createUnansweredChat(request: APIRequestContext) {
  const f = await setup(request);
  await json(
    await request.patch(`/api/agents/${f.agent.id}`, {
      data: {
        adapterConfig: {
          command: process.execPath,
          args: ["-e", "setInterval(() => console.log('working'), 250)"],
          graceSec: 1,
        },
        replaceAdapterConfig: true,
      },
    }),
  );
  const chat = await json(await request.post(f.chatPath, { data: {} }));
  const comment = await json(
    await request.post(`/api/issues/${chat.id}/comments`, {
      data: { body: MESSAGE, clientRequestId: crypto.randomUUID() },
    }),
  );
  await expect
    .poll(
      async () => {
        const runs = await json(
          await request.get(`/api/issues/${chat.id}/live-runs`),
        );
        return runs.some((run: { status: string }) => run.status === "running");
      },
      { timeout: 30_000 },
    )
    .toBe(true);
  return { ...f, chat, comment };
}

async function recordFrames(page: Page) {
  await page.addInitScript(
    ({ message }) => {
      const state = { frames: [], frameCount: 0 } as {
        frames: Array<{
          index: number;
          at: number;
          messageVisible: boolean;
          messageTop: number | null;
          composerPresent: boolean;
          composerUsable: boolean;
          historyBusy: string | null;
        }>;
        frameCount: number;
      };
      (window as unknown as { __composerFirstFrames: typeof state }).__composerFirstFrames = state;
      const visible = (element: Element | null) => {
        if (!element) return false;
        const style = getComputedStyle(element);
        if (style.visibility !== "visible" || style.display === "none") return false;
        const rect = element.getBoundingClientRect();
        return rect.width > 0 && rect.height > 0;
      };
      const sample = () => {
        state.frameCount += 1;
        const bubbles = Array.from(
          document.querySelectorAll('[data-testid="task-chat-human-bubble"]'),
        ).filter((element) => element.textContent?.includes(message));
        const newest = bubbles.at(-1) ?? null;
        const newestVisible = visible(newest);
        const input = document.querySelector('[data-testid="task-chat-composer-input"]');
        const dock = input?.closest('[data-testid="task-chat-composer-dock"]') ?? null;
        const field = input?.querySelector('[contenteditable="true"], textarea, input') ?? null;
        const inputVisible = visible(input);
        const dockBlocked =
          !!dock &&
          (dock.hasAttribute("inert") ||
            dock.getAttribute("aria-hidden") === "true" ||
            getComputedStyle(dock).visibility !== "visible");
        const fieldUsable = (() => {
          if (!field) return false;
          if (field instanceof HTMLTextAreaElement || field instanceof HTMLInputElement) {
            return !field.disabled && !field.readOnly;
          }
          const contentEditable = field.getAttribute("contenteditable");
          return contentEditable === "" || contentEditable === "true" || contentEditable === "plaintext-only";
        })();
        state.frames.push({
          index: state.frameCount,
          at: performance.now(),
          messageVisible: newestVisible,
          messageTop: newestVisible && newest ? newest.getBoundingClientRect().top : null,
          composerPresent: inputVisible && !dockBlocked,
          composerUsable: inputVisible && !dockBlocked && fieldUsable,
          historyBusy:
            document
              .querySelector('[data-testid="task-chat-thread"] > [aria-busy]')
              ?.getAttribute("aria-busy") ?? null,
        });
        requestAnimationFrame(sample);
      };
      requestAnimationFrame(sample);
    },
    { message: MESSAGE },
  );
}

async function framesState(page: Page) {
  return page.evaluate(
    () =>
      (window as unknown as { __composerFirstFrames: FrameState }).__composerFirstFrames,
  );
}

async function currentGeometry(page: Page) {
  return page.evaluate((message) => {
    const bubbles = Array.from(
      document.querySelectorAll('[data-testid="task-chat-human-bubble"]'),
    ).filter((element) => element.textContent?.includes(message));
    const newest = bubbles.at(-1);
    if (!newest) return null;
    return { top: newest.getBoundingClientRect().top };
  }, MESSAGE);
}

async function waitAfterFirstFrameOneSecond(page: Page, firstAt: number) {
  await page.evaluate(async (at) => {
    await new Promise<void>((resolve) => {
      const wait = () => {
        const remaining = at + 1_000 - performance.now();
        if (remaining <= 0) resolve();
        else setTimeout(wait, remaining);
      };
      wait();
    });
    await new Promise<void>((resolve) =>
      requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
    );
  }, firstAt);
}

test("an unanswered conversation paints the newest message with its usable message box while /api/plugins is held past the request runs read", async ({ page, request }) => {
  const f = await createUnansweredChat(request);
  let releasePlugins!: () => void;
  const pluginsGate = new Promise<void>((resolve) => {
    releasePlugins = resolve;
  });
  let released = false;
  const release = () => {
    if (released) return;
    released = true;
    releasePlugins();
  };
  let heldRequests = 0;
  try {
    await page.route(/\/api\/plugins$/, async (route) => {
      heldRequests += 1;
      await pluginsGate;
      await route.continue();
    });
    await recordFrames(page);
    const runsRead = page.waitForResponse((response) => {
      const url = new URL(response.url());
      return (
        url.pathname === `/api/issues/${f.chat.id}/runs` &&
        url.searchParams.has("requestCommentIds")
      );
    });
    await page.goto(f.route, { waitUntil: "domcontentloaded" });
    await runsRead;
    const runsFrame = (await framesState(page)).frameCount;
    await page.waitForFunction(
      ({ firstReadFrame }) => {
        const state = (
          window as unknown as { __composerFirstFrames: FrameState }
        ).__composerFirstFrames;
        return (
          state.frames.some((frame) => frame.messageVisible) ||
          state.frameCount >= firstReadFrame + 8
        );
      },
      { firstReadFrame: runsFrame },
      { polling: "raf" },
    );
    expect(heldRequests).toBeGreaterThan(0);
    release();

    await expect
      .poll(async () => {
        const state = await framesState(page);
        return state.frames.find((frame) => frame.messageVisible)?.at ?? null;
      })
      .not.toBeNull();
    const state = await framesState(page);
    const first = state.frames.find((frame) => frame.messageVisible)!;
    expect(first.composerPresent).toBe(true);
    expect(first.composerUsable).toBe(true);
    await waitAfterFirstFrameOneSecond(page, first.at);
    const later = await currentGeometry(page);
    expect(later).not.toBeNull();
    expect(Math.abs(later!.top - first.messageTop!)).toBeLessThanOrEqual(2);
  } finally {
    release();
    await page.unrouteAll({ behavior: "ignoreErrors" }).catch(() => {});
    await f.restore();
  }
});

test("control: with /api/plugins fast the newest message and usable message box paint in the same first frame", async ({ page, request }) => {
  const f = await createUnansweredChat(request);
  try {
    await recordFrames(page);
    await page.goto(f.route, { waitUntil: "domcontentloaded" });
    await expect
      .poll(async () => {
        const state = await framesState(page);
        return state.frames.find((frame) => frame.messageVisible)?.at ?? null;
      })
      .not.toBeNull();
    const state = await framesState(page);
    const first = state.frames.find((frame) => frame.messageVisible)!;
    expect(first.composerPresent).toBe(true);
    expect(first.composerUsable).toBe(true);
    await waitAfterFirstFrameOneSecond(page, first.at);
    const later = await currentGeometry(page);
    expect(later).not.toBeNull();
    expect(Math.abs(later!.top - first.messageTop!)).toBeLessThanOrEqual(2);
  } finally {
    await f.restore();
  }
});

test("control: an erroring availability read still reveals the conversation history", async ({ page, request }) => {
  const f = await createUnansweredChat(request);
  try {
    await page.route(/\/api\/plugins$/, (route) =>
      route.fulfill({
        status: 500,
        contentType: "application/json",
        body: JSON.stringify({ error: "fixture plugin read failed" }),
      }),
    );
    await recordFrames(page);
    await page.goto(f.route, { waitUntil: "domcontentloaded" });
    await expect
      .poll(async () => {
        const state = await framesState(page);
        return state.frames.some((frame) => frame.messageVisible);
      }, { timeout: 10_000 })
      .toBe(true);
  } finally {
    await page.unrouteAll({ behavior: "ignoreErrors" }).catch(() => {});
    await f.restore();
  }
});

test("control: a denial from the availability read still reveals the conversation history", async ({ page, request }) => {
  const f = await createUnansweredChat(request);
  try {
    await page.route(/\/api\/plugins$/, (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify([
          {
            id: "fixture-plugin",
            status: "ready",
            manifestJson: {
              apiRoutes: [
                {
                  routeKey: "agent-chat.composer-availability",
                  path: "/agents/:entityId/availability",
                },
              ],
            },
          },
        ]),
      }),
    );
    await page.route(
      new RegExp(`/api/plugins/fixture-plugin/api/agents/${f.agent.id}/availability$`),
      (route) =>
        route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({ available: false, reason: "fixture denial" }),
        }),
    );
    await recordFrames(page);
    await page.goto(f.route, { waitUntil: "domcontentloaded" });
    await expect
      .poll(async () => {
        const state = await framesState(page);
        return state.frames.some((frame) => frame.messageVisible);
      }, { timeout: 10_000 })
      .toBe(true);
  } finally {
    await page.unrouteAll({ behavior: "ignoreErrors" }).catch(() => {});
    await f.restore();
  }
});
