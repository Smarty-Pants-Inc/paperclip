import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { longChatFixture } from "./agent-chat-fixture";

for (const kind of ["reply", "card"] as const) {
  test(`a ${kind} saved between the early read and subscription reaches a late chat mount`, async ({ page, request }, info) => {
    await checkLateMount(kind, page, request, info.project.name);
  });
}

async function checkLateMount(
  kind: "reply" | "card",
  page: import("@playwright/test").Page,
  request: import("@playwright/test").APIRequestContext,
  project: string,
) {
  const databaseUrl = process.env.PAPERCLIP_CHAT_PERF_DATABASE_URL;
  if (!databaseUrl) throw new Error("The late-mount test needs the disposable chat fixture database");
  const url = new URL(databaseUrl);
  if (!["localhost", "127.0.0.1", "[::1]"].includes(url.hostname) || !url.pathname.endsWith("_test")) {
    throw new Error("The late-mount test requires a loopback database ending in _test");
  }
  const { company, agent, issue } = await longChatFixture(request, `late-${kind}-${project}`);
  const companyId = company.id, agentId = agent.id, issueId = issue.id;
  const opening = `/api/companies/by-prefix/${company.issuePrefix}/chats/${agentId}/bootstrap`;
  const bootstraps: string[] = [];
  const cursors: (string | null)[] = [];
  let cardReads = 0;
  const network = await page.context().newCDPSession(page);
  await network.send("Network.enable");
  let subscribed = false;
  network.on("Network.webSocketHandshakeResponseReceived", ({ response }) => {
    if (response.status === 101) subscribed = true;
  });
  network.on("Network.requestWillBeSent", ({ request }) => {
    const { pathname, searchParams } = new URL(request.url);
    if (pathname === opening || pathname.endsWith("/chat-bootstrap")) bootstraps.push(pathname);
    if (pathname === `/api/issues/${issueId}/interactions`) cardReads++;
    if (pathname === `/api/issues/${issueId}/comments` && searchParams.get("order") === "asc") {
      cursors.push(searchParams.get("after"));
    }
  });

  // Hold only the two production scripts. The API and socket run normally.
  let releaseEntry!: () => void, releaseChat!: () => void;
  const entry = new Promise<void>((resolve) => { releaseEntry = resolve; });
  const chat = new Promise<void>((resolve) => { releaseChat = resolve; });
  let chatHeld = false;
  await page.route(/\/assets\/index-[^/]+\.js$/, async (route) => { await entry; await route.continue(); });
  await page.route(/\/assets\/AgentChat-[^/]+\.js$/, async (route) => {
    chatHeld = true;
    await chat;
    await route.continue();
  });
  const id = randomUUID(), runId = randomUUID();
  const body = `Saved before subscription ${id}`;
  let cursor: string;
  try {
    const early = page.waitForResponse((r) => new URL(r.url()).pathname === opening && r.ok());
    await page.goto(`/${company.issuePrefix}/chats/${agentId}`, { waitUntil: "commit" });
    const { bootstrap } = await (await early).json();
    expect(bootstrap.issue.id).toBe(issueId);
    cursor = bootstrap.recentComments.latestCommentId;
    expect(cursor).toBeTruthy();
    const { createDb, heartbeatRuns, heartbeatRunEvents, issueComments, issueThreadInteractions } = await import("../../../packages/db/src/index");
    const db = createDb(databaseUrl);
    try {
      await db.transaction(async (tx) => {
        if (kind === "card") {
          await tx.insert(issueThreadInteractions).values({
            id, companyId, issueId, createdByAgentId: agentId, addresseeUserId: bootstrap.issue.conversationUserId,
            continuationPolicy: "none", status: "pending", kind: "request_confirmation",
            title: "Late confirmation", payload: { version: 1, prompt: body },
          });
          return;
        }
        const at = new Date();
        await tx.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, runtimeMode: "native",
          status: "succeeded", createdAt: at, startedAt: at, finishedAt: at, contextSnapshot: { issueId } });
        await tx.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "item.completed",
          payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed",
            runId, emittedAt: at.toISOString(), itemId: `answer-${runId}`, payload: { kind: "agentMessage", text: body } } } });
        await tx.insert(issueComments).values({ id, companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body });
      });
    } finally {
      await db.$client.end();
    }
    if (kind === "card") {
      const cards = await (await request.get(`/api/issues/${issueId}/interactions`)).json();
      expect(cards).toContainEqual(expect.objectContaining({ id, status: "pending" }));
    } else {
      expect((await (await request.get(`/api/issues/${issueId}/recent-comments`)).json()).latestCommentId).toBe(id);
    }
    expect(subscribed).toBe(false);
    releaseEntry();
    await expect.poll(() => subscribed && chatHeld).toBe(true);
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
  } finally {
    releaseEntry();
    releaseChat();
  }
  await expect(page.locator(`[id="comment-${cursor}"]`)).toBeVisible();
  if (kind === "card") await expect(page.getByText(body).first()).toBeVisible();
  else await expect(page.locator(`[id="comment-${id}"]`)).toBeVisible();
  expect(bootstraps).toEqual([opening]);
  expect(cursors).toEqual([cursor]);
  expect(cardReads).toBe(1);
}
