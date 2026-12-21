import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type Browser, type BrowserContext, type Page } from "@playwright/test";

async function json<T = any>(response: Awaited<ReturnType<APIRequestContext["get"]>>): Promise<T> {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json() as Promise<T>;
}

async function waitForNoLiveRun(request: APIRequestContext, chatPath: string, expectedReplies: number) {
  await expect.poll(async () => {
    const issue = await json(await request.get(chatPath));
    if (!issue) return false;
    const live = await json(await request.get(`/api/issues/${issue.id}/live-runs`));
    const comments = await json(await request.get(`/api/issues/${issue.id}/comments?order=asc`));
    return live.length === 0 && issue.conversationState === "waiting" &&
      comments.filter((c: any) => c.authorType === "agent").length >= expectedReplies;
  }, { timeout: 60_000, intervals: [100, 200, 500] }).toBe(true);
}

async function createChat(
  request: APIRequestContext,
  options: { name: string; command?: string; args?: string[] },
) {
  const company = await json(await request.post("/api/companies", {
    data: { name: `${options.name} ${Date.now()}` },
  }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, {
    data: {
      name: "Speed",
      adapterType: "process",
      adapterConfig: {
        command: options.command ?? process.execPath,
        args: options.args ?? [path.resolve("tests/e2e/fixtures/agent-chat.mjs")],
        graceSec: 1,
      },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    },
  }));
  const chatPath = `/api/companies/${company.id}/chats/${agent.id}`;
  const issue = await json(await request.post(chatPath, { data: {} }));
  return { company, agent, chatPath, issue };
}

async function postPersonMessage(request: APIRequestContext, issueId: string, body: string) {
  return json(await request.post(`/api/issues/${issueId}/comments`, {
    data: { body, clientRequestId: randomUUID() },
  }));
}

async function createHeldChat(request: APIRequestContext, name: string) {
  const chat = await createChat(request, { name });
  for (let index = 0; index < 9; index++) {
    await postPersonMessage(request, chat.issue.id, `Earlier person message ${index + 1}`);
    await waitForNoLiveRun(request, chat.chatPath, index + 1);
  }
  const holdBody = `fixture:${Buffer.from(JSON.stringify({ action: "hold" })).toString("base64url")}`;
  await postPersonMessage(request, chat.issue.id, holdBody);
  await expect.poll(async () => {
    const live = await json(await request.get(`/api/issues/${chat.issue.id}/live-runs`));
    const comments = await json(await request.get(`/api/issues/${chat.issue.id}/comments?order=asc`));
    return live.length === 1 && live[0].status === "running" &&
      comments.some((c: any) => c.authorType === "agent" && c.body === "Provider is streaming and ready to stop.");
  }, { timeout: 30_000, intervals: [100, 200, 500] }).toBe(true);
  const comments = await json(await request.get(`/api/issues/${chat.issue.id}/comments?order=asc`));
  const personComments = comments.filter((c: any) => c.authorType === "user" && !c.deletedAt);
  expect(personComments).toHaveLength(10);
  const live = await json(await request.get(`/api/issues/${chat.issue.id}/live-runs`));
  return { ...chat, personComments, liveRun: live[0] };
}

async function cancelChatRuns(request: APIRequestContext, _companyId: string, issueId: string) {
  try {
    const live = await json(await request.get(`/api/issues/${issueId}/live-runs`));
    for (const run of live) {
      await request.post(`/api/heartbeat-runs/${run.id}/cancel`, { data: {} }).catch(() => undefined);
    }
  } catch {}
}

async function archiveCompany(request: APIRequestContext, companyId: string) {
  await request.patch(`/api/companies/${companyId}`, { data: { status: "archived" } }).catch(() => undefined);
}

interface ColdOpenTracking {
  runsGets: Array<{ url: string; path: string; at: number; method: string }>;
  inflight: Set<unknown>;
  wsFrames: Set<string>;
  finishedPaths: Set<string>;
}

function trackColdOpen(page: Page, issueId: string, companyId: string): ColdOpenTracking {
  const tracking: ColdOpenTracking = {
    runsGets: [],
    inflight: new Set(),
    wsFrames: new Set(),
    finishedPaths: new Set(),
  };
  page.on("request", req => {
    const url = new URL(req.url());
    if (url.pathname.startsWith("/api/")) tracking.inflight.add(req);
    if (req.method() === "GET" && url.pathname === `/api/issues/${issueId}/runs` && url.searchParams.has("requestCommentIds")) {
      tracking.runsGets.push({ url: req.url(), path: url.pathname + url.search, at: Date.now(), method: req.method() });
    }
  });
  page.on("requestfinished", req => {
    tracking.inflight.delete(req);
    tracking.finishedPaths.add(new URL(req.url()).pathname);
  });
  page.on("requestfailed", req => {
    tracking.inflight.delete(req);
  });
  page.on("websocket", ws => {
    if (!ws.url().includes(`/api/companies/${companyId}/events/ws`)) return;
    ws.on("framereceived", frame => {
      try {
        const parsed = JSON.parse(String(frame.payload));
        if (typeof parsed?.type === "string") tracking.wsFrames.add(parsed.type);
      } catch {}
    });
  });
  return tracking;
}

async function openColdChat(
  browser: Browser,
  company: { issuePrefix: string },
  agentId: string,
  issueId: string,
  companyId: string,
) {
  const context = await browser!.newContext({ baseURL: test.info().project.use.baseURL });
  const page = await context.newPage();
  const tracking = trackColdOpen(page, issueId, companyId);
  await page.goto(`/${company.issuePrefix}/chats/${agentId}`);
  return { context, page, tracking };
}

async function waitForColdOpenIdle(page: Page, tracking: ColdOpenTracking) {
  await expect(page.getByTestId("task-chat-thread").locator(':scope > [aria-busy="false"]')).toBeVisible({ timeout: 60_000 });
  await expect.poll(() => tracking.wsFrames.has("live.capabilities"), { timeout: 30_000 }).toBe(true);
  await expect.poll(() => tracking.wsFrames.has("live.subscribed"), { timeout: 30_000 }).toBe(true);
  await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
  await expect.poll(() => tracking.inflight.size, { timeout: 15_000, intervals: [50, 100, 200] }).toBe(0);
}

function requestCommentIdsFromUrl(url: string) {
  return (new URL(url).searchParams.get("requestCommentIds") ?? "").split(",").filter(Boolean);
}

test("cold open of a conversation chat reads request-comment runs once", async ({ browser, request }) => {
  test.setTimeout(180_000);
  const chat = await createHeldChat(request, "Cold open runs");
  let context: BrowserContext | undefined;
  try {
    const opened = await openColdChat(browser, chat.company, chat.agent.id, chat.issue.id, chat.company.id);
    context = opened.context;
    await waitForColdOpenIdle(opened.page, opened.tracking);
    expect(opened.tracking.runsGets, `request-comment run reads: ${opened.tracking.runsGets.length}`).toHaveLength(1);
    const expectedIds = chat.personComments.map((c: any) => c.id).sort();
    expect(requestCommentIdsFromUrl(opened.tracking.runsGets[0].url).sort()).toEqual(expectedIds);
  } finally {
    await context?.close().catch(() => undefined);
    await cancelChatRuns(request, chat.company.id, chat.issue.id);
    await archiveCompany(request, chat.company.id);
  }
});

test("a new person message after cold open reads the new request-comment id set once", async ({ browser, request }) => {
  test.setTimeout(180_000);
  const chat = await createHeldChat(request, "New message after open");
  let context: BrowserContext | undefined;
  try {
    const opened = await openColdChat(browser, chat.company, chat.agent.id, chat.issue.id, chat.company.id);
    context = opened.context;
    await waitForColdOpenIdle(opened.page, opened.tracking);
    expect(opened.tracking.runsGets).toHaveLength(1);
    const firstReadIds = requestCommentIdsFromUrl(opened.tracking.runsGets[0].url).sort();
    expect(firstReadIds).toEqual(chat.personComments.map((c: any) => c.id).sort());

    const afterOpen = await postPersonMessage(request, chat.issue.id, "After open message");
    await expect(opened.page.getByText("After open message", { exact: true })).toBeVisible({ timeout: 30_000 });
    await expect.poll(() => opened.tracking.runsGets.length, { timeout: 30_000, intervals: [50, 100, 200] }).toBe(2);
    await opened.page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    await expect.poll(() => opened.tracking.inflight.size, { timeout: 15_000, intervals: [50, 100, 200] }).toBe(0);

    expect(opened.tracking.runsGets, `request-comment run reads after new message: ${opened.tracking.runsGets.length}`).toHaveLength(2);
    const secondReadIds = requestCommentIdsFromUrl(opened.tracking.runsGets[1].url).sort();
    expect(secondReadIds).toEqual([afterOpen.id]);
  } finally {
    await context?.close().catch(() => undefined);
    await cancelChatRuns(request, chat.company.id, chat.issue.id);
    await archiveCompany(request, chat.company.id);
  }
});

test("a live run-status update after cold open reaches the page", async ({ browser, request }) => {
  test.setTimeout(180_000);
  const chat = await createHeldChat(request, "Live run status after open");
  let context: BrowserContext | undefined;
  try {
    const opened = await openColdChat(browser, chat.company, chat.agent.id, chat.issue.id, chat.company.id);
    context = opened.context;
    await waitForColdOpenIdle(opened.page, opened.tracking);
    const stop = opened.page.getByRole("button", { name: "Stop", exact: true });
    await expect(stop).toBeVisible({ timeout: 30_000 });

    await json(await request.post(`/api/heartbeat-runs/${chat.liveRun.id}/cancel`, { data: {} }));
    await expect(stop).toBeHidden({ timeout: 30_000 });
    await expect.poll(async () => {
      const run = await json(await request.get(`/api/heartbeat-runs/${chat.liveRun.id}`));
      return run.status;
    }, { timeout: 30_000, intervals: [100, 200, 500] }).toBe("cancelled");
  } finally {
    await context?.close().catch(() => undefined);
    await cancelChatRuns(request, chat.company.id, chat.issue.id);
    await archiveCompany(request, chat.company.id);
  }
});

test("a run cancelled between the cold request-comment read and the first live connection stops on the page", async ({ browser, request }) => {
  test.setTimeout(180_000);
  const chat = await createHeldChat(request, "Run cancelled before connection");
  const context = await browser.newContext({ baseURL: test.info().project.use.baseURL });
  let releaseSocket!: () => void;
  const released = new Promise<void>(resolve => { releaseSocket = resolve; });
  try {
    const page = await context.newPage();
    const tracking = trackColdOpen(page, chat.issue.id, chat.company.id);
    let socketHeld = false;
    await page.routeWebSocket(`**/api/companies/${chat.company.id}/events/ws`, async socket => {
      socketHeld = true;
      await released;
      socket.connectToServer();
    });
    const batch = page.waitForResponse(response => {
      const url = new URL(response.url());
      return url.pathname === `/api/issues/${chat.issue.id}/runs` && url.searchParams.has("requestCommentIds");
    });
    await page.goto(`/${chat.company.issuePrefix}/chats/${chat.agent.id}`);
    const runs: { runId: string; status: string }[] = await (await batch).json();
    expect(runs.find(run => run.runId === chat.liveRun.id)?.status).toBe("running");
    const stop = page.getByRole("button", { name: "Stop", exact: true });
    await expect(stop).toBeVisible();
    await expect.poll(() => socketHeld).toBe(true);

    // Cancel from outside the page, so no local mutation refreshes its queries.
    const runPath = `/api/heartbeat-runs/${chat.liveRun.id}`;
    await json(await request.post(`${runPath}/cancel`, { data: {} }));
    await expect.poll(async () => (await json(await request.get(runPath))).status).toBe("cancelled");
    expect(tracking.wsFrames.size).toBe(0);
    expect(tracking.runsGets).toHaveLength(1);
    await expect(stop).toBeVisible();
    releaseSocket();

    await waitForColdOpenIdle(page, tracking);
    await expect(stop).toBeHidden({ timeout: 30_000 });
    await expect(page.getByTestId("task-chat-thread")).toBeVisible();
  } finally {
    releaseSocket();
    await context.close();
    await cancelChatRuns(request, chat.company.id, chat.issue.id);
    await archiveCompany(request, chat.company.id);
  }
});

test("the first frame still waits on the request-comment run read when the newest message is unanswered", async ({ browser, request }) => {
  test.setTimeout(180_000);
  const chat = await createChat(request, {
    name: "First frame gate",
    args: ["-e", "setInterval(() => {}, 1000)"],
  });
  let context: BrowserContext | undefined;
  let releaseRoute: (() => void) | undefined;
  try {
    await postPersonMessage(request, chat.issue.id, "Unanswered cold open message");
    await expect.poll(async () => {
      const live = await json(await request.get(`/api/issues/${chat.issue.id}/live-runs`));
      const comments = await json(await request.get(`/api/issues/${chat.issue.id}/comments?order=asc`));
      return live.length === 1 && live[0].status === "running" &&
        comments.filter((c: any) => c.authorType === "agent").length === 0;
    }, { timeout: 30_000, intervals: [100, 200, 500] }).toBe(true);

    context = await browser!.newContext({ baseURL: test.info().project.use.baseURL });
    const page = await context.newPage();
    const tracking = trackColdOpen(page, chat.issue.id, chat.company.id);

    let markHeld!: () => void;
    const requestHeld = new Promise<void>(resolve => { markHeld = resolve; });
    const release = new Promise<void>(resolve => { releaseRoute = resolve; });
    let heldOnce = false;
    await page.route(new RegExp(`/api/issues/${chat.issue.id}/runs\\?requestCommentIds=`), async route => {
      if (!heldOnce) {
        heldOnce = true;
        markHeld();
        await release;
      }
      await route.continue();
    });

    await page.goto(`/${chat.company.issuePrefix}/chats/${chat.agent.id}`);
    await requestHeld;
    const loadingFrame = page.getByTestId("task-chat-loading-frame");
    await expect(loadingFrame).toBeVisible({ timeout: 30_000 });
    await expect.poll(() => tracking.finishedPaths.has(`/api/issues/${chat.issue.id}`), { timeout: 30_000 }).toBe(true);
    await expect.poll(() => tracking.wsFrames.has("live.capabilities"), { timeout: 30_000 }).toBe(true);

    expect(tracking.runsGets).toHaveLength(1);
    await expect(loadingFrame).toBeVisible();
    await expect(page.getByTestId("task-chat-history-content")).not.toBeVisible();
    await expect(page.getByText("Unanswered cold open message", { exact: true })).not.toBeVisible();

    releaseRoute!();
    await expect(loadingFrame).toBeHidden({ timeout: 30_000 });
    await expect(page.getByText("Unanswered cold open message", { exact: true })).toBeVisible({ timeout: 30_000 });
    await waitForColdOpenIdle(page, tracking);
    expect(tracking.runsGets).toHaveLength(1);
  } finally {
    releaseRoute?.();
    await context?.close().catch(() => undefined);
    await cancelChatRuns(request, chat.company.id, chat.issue.id);
    await archiveCompany(request, chat.company.id);
  }
});
