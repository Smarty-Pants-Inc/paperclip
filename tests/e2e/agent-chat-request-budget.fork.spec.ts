import { test, expect, type APIRequestContext, type Page } from "@playwright/test";

import { idle, json, send, setup } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(120_000);

type Fixture = Awaited<ReturnType<typeof setup>>;

function recordChatRequests(page: Page, company: { id: string; issuePrefix: string }) {
  const events: { method: string; path: string; ids: string[] }[] = [];
  page.on("request", (request) => {
    const url = new URL(request.url());
    if (!url.pathname.startsWith("/api/")) return;
    events.push({
      method: request.method(),
      path: url.pathname + url.search,
      ids: (url.searchParams.get("ids") ?? "").split(",").filter(Boolean),
    });
  });
  const prefixBootstraps = () =>
    events
      .filter(
        (event) =>
          event.method === "GET" &&
          event.path.startsWith(`/api/companies/by-prefix/${company.issuePrefix}/chats/`) &&
          event.path.endsWith("/bootstrap"),
      )
      .map((event) => event.path);
  const issuesBootstraps = () =>
    events
      .filter(
        (event) =>
          event.method === "GET" &&
          event.path.startsWith(`/api/companies/${company.id}/issues/chat-bootstrap`),
      )
      .map((event) => event.path);
  const issuesBootstrapIds = () =>
    events
      .filter(
        (event) =>
          event.method === "GET" &&
          event.path.startsWith(`/api/companies/${company.id}/issues/chat-bootstrap`),
      )
      .flatMap((event) => event.ids);
  const chatBootstraps = () => [...prefixBootstraps(), ...issuesBootstraps()];
  const canonicalChatGets = () =>
    events
      .filter(
        (event) =>
          event.method === "GET" &&
          new RegExp(`^/api/companies/${company.id}/chats/[^/]+$`).test(event.path),
      )
      .map((event) => event.path);
  const readReceipts = () =>
    events
      .filter(
        (event) =>
          event.method === "POST" && /^\/api\/issues\/[^/]+\/read$/.test(event.path),
      )
      .map((event) => event.path);
  return {
    prefixBootstraps,
    issuesBootstraps,
    issuesBootstrapIds,
    chatBootstraps,
    canonicalChatGets,
    readReceipts,
    reset: () => {
      events.length = 0;
    },
  };
}

async function animationFrames(page: Page) {
  await page.evaluate(
    () =>
      new Promise<void>((resolve) => {
        requestAnimationFrame(() => requestAnimationFrame(() => resolve()));
      }),
  );
}

async function createChats(request: APIRequestContext, f: Fixture) {
  const chats = [];
  for (const agent of f.agents) {
    chats.push(
      await json(
        await request.post(`/api/companies/${f.company.id}/chats/${agent.id}`, {
          data: {},
        }),
      ),
    );
  }
  return chats;
}

async function seedThreadAnchors(request: APIRequestContext, f: Fixture, chats: any[]) {
  for (const [index, chat] of chats.entries()) {
    await json(
      await request.post(`/api/issues/${chat.id}/comments`, {
        data: {
          body: `Thread anchor ${f.agents[index]!.name}`,
          clientRequestId: `anchor-${chat.id}`,
        },
      }),
    );
  }
}

async function openChatFromSidebar(page: Page, agent: any, anchor: string) {
  await page.locator(`a[href$="/chats/${agent.urlKey}"]`).first().click();
  await expect(page).toHaveURL(new RegExp(`/chats/${agent.urlKey}$`));
  await expect(page.getByText(anchor, { exact: true })).toBeVisible({
    timeout: 30_000,
  });
  await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({
    timeout: 30_000,
  });
  await animationFrames(page);
}

async function waitForChatDirectory(page: Page, f: Fixture, agent: any) {
  await expect(page.getByRole("navigation", { name: "Workspace navigation" })).toBeVisible({
    timeout: 30_000,
  });
  await expect
    .poll(() => page.locator(`a[href$="/chats/${agent.urlKey}"]`).count())
    .toBeGreaterThan(0);
}

test("hard loading a chat makes one chat-bootstrap and no duplicate chat read", async ({
  page,
  request,
}) => {
  const f = await setup(request, { agentCount: 3 });
  try {
    await createChats(request, f);
    const rec = recordChatRequests(page, f.company);

    // Warm the root shell cache (the remembered company) on the task list.
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await waitForChatDirectory(page, f, f.agents[0]);
    await expect
      .poll(
        () =>
          page.evaluate(
            (prefix) =>
              Object.keys(localStorage).some(
                (key) =>
                  key.startsWith("paperclip:query-cache:v1:") &&
                  key.endsWith(":root") &&
                  (localStorage.getItem(key) ?? "").includes(prefix),
              ),
            f.company.issuePrefix,
          ),
        { timeout: 10_000 },
      )
      .toBe(true);

    // Leave the app first so its pagehide flush finishes, then drop
    // company-scoped saved reads before the hard load so the inline bootstrap
    // is the only source for this chat, as on a cold chat open.
    await page.goto("/api/health");
    await page.evaluate(() => {
      for (const key of Object.keys(localStorage)) {
        if (
          key.startsWith("paperclip:query-cache:v1:") &&
          !key.endsWith(":root")
        ) {
          localStorage.removeItem(key);
        }
      }
    });

    // Let the page's live socket open and finish its initial reconcile before
    // the early bootstrap answer lands, so the answer seeds the fresh chat
    // after that reconcile instead of racing it.
    let releaseBootstrap!: () => void;
    const bootstrapGate = new Promise<void>((resolve) => {
      releaseBootstrap = resolve;
    });
    page.on("websocket", (socket) => {
      socket.on("framereceived", () => releaseBootstrap());
    });
    await page.route(
      /\/api\/companies\/by-prefix\/[^/]+\/chats\/[^/]+\/bootstrap$/,
      async (route) => {
        await bootstrapGate;
        await route.continue();
      },
    );

    rec.reset();
    await page.goto(
      `/${f.company.issuePrefix}/chats/${f.agents[0].urlKey}`,
    );
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({
      timeout: 30_000,
    });
    await page.waitForLoadState("networkidle");
    await animationFrames(page);

    await expect.poll(() => rec.prefixBootstraps()).toEqual([
      `/api/companies/by-prefix/${f.company.issuePrefix}/chats/alpha/bootstrap`,
    ]);
    await expect.poll(() => rec.issuesBootstraps()).toEqual([]);
    await expect.poll(() => rec.chatBootstraps()).toHaveLength(1);
    await expect.poll(() => rec.canonicalChatGets()).toEqual([]);
  } finally {
    await f.restore();
  }
});

test("switching A -> B -> C sends one chat-bootstrap per thread and none on window focus", async ({
  page,
  request,
}) => {
  const f = await setup(request, { agentCount: 3 });
  try {
    const chats = await createChats(request, f);
    await seedThreadAnchors(request, f, chats);
    const rec = recordChatRequests(page, f.company);

    await page.goto(`/${f.company.issuePrefix}/issues`);
    await waitForChatDirectory(page, f, f.agents[0]);

    rec.reset();
    await openChatFromSidebar(page, f.agents[0], "Thread anchor Alpha");
    await expect.poll(() => rec.issuesBootstrapIds()).toEqual([chats[0]!.id]);
    await expect.poll(() => rec.canonicalChatGets()).toEqual([]);

    rec.reset();
    await openChatFromSidebar(page, f.agents[1], "Thread anchor Beta");
    await expect.poll(() => rec.issuesBootstrapIds()).toEqual([chats[1]!.id]);
    await expect.poll(() => rec.canonicalChatGets()).toEqual([]);

    rec.reset();
    await openChatFromSidebar(page, f.agents[2], "Thread anchor Gamma");
    await expect.poll(() => rec.issuesBootstrapIds()).toEqual([chats[2]!.id]);
    await expect.poll(() => rec.canonicalChatGets()).toEqual([]);

    const bootstrapsBeforeFocus = rec.chatBootstraps().length;
    const chatGetsBeforeFocus = rec.canonicalChatGets().length;
    await page.evaluate(async () => {
      window.dispatchEvent(new Event("focus"));
      await new Promise<void>((resolve) => {
        requestAnimationFrame(() => requestAnimationFrame(() => resolve()));
      });
    });
    await expect
      .poll(() => rec.chatBootstraps().length)
      .toBe(bootstrapsBeforeFocus);
    await expect
      .poll(() => rec.canonicalChatGets().length)
      .toBe(chatGetsBeforeFocus);
  } finally {
    await f.restore();
  }
});

test("switching back to a warm chat fires no redundant chat-bootstrap", async ({
  page,
  request,
}) => {
  const f = await setup(request, { agentCount: 3 });
  try {
    const chats = await createChats(request, f);
    await seedThreadAnchors(request, f, chats);
    const rec = recordChatRequests(page, f.company);

    await page.goto(`/${f.company.issuePrefix}/issues`);
    await waitForChatDirectory(page, f, f.agents[0]);

    rec.reset();
    await openChatFromSidebar(page, f.agents[0], "Thread anchor Alpha");
    await expect.poll(() => rec.issuesBootstrapIds()).toEqual([chats[0]!.id]);

    rec.reset();
    await openChatFromSidebar(page, f.agents[1], "Thread anchor Beta");
    await expect.poll(() => rec.issuesBootstrapIds()).toEqual([chats[1]!.id]);

    // Age the warm chat past the 30 s bootstrap freshness window.
    await page.clock.install();
    await page.clock.fastForward(31_000);

    rec.reset();
    await openChatFromSidebar(page, f.agents[0], "Thread anchor Alpha");
    await expect.poll(() => rec.chatBootstraps()).toEqual([]);
    await expect.poll(() => rec.issuesBootstrapIds()).toEqual([]);
  } finally {
    await f.restore();
  }
});

test("opening an already-read chat sends no read receipt", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 3 });
  try {
    await createChats(request, f);
    const rec = recordChatRequests(page, f.company);
    await page.goto(f.route);
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({
      timeout: 30_000,
    });

    await send(page, "Read once");
    const issue = await idle(request, f.chatPath);
    await expect(
      page.getByText("Reply generation 0: Read once", { exact: true }),
    ).toBeVisible({ timeout: 30_000 });
    const comments = await json(
      await request.get(`/api/issues/${issue.id}/comments`),
    );
    const reply = comments.find((comment: any) => comment.authorAgentId);
    await expect
      .poll(
        async () => {
          const chat = await json(await request.get(f.chatPath));
          return {
            readThroughReply:
              chat.myLastTouchAt !== null &&
              Date.parse(chat.myLastTouchAt) >= Date.parse(reply.createdAt),
            unread: chat.isUnreadForMe,
          };
        },
        { timeout: 15_000 },
      )
      .toEqual({ readThroughReply: true, unread: false });
    await expect.poll(() => rec.readReceipts().length).toBeGreaterThanOrEqual(1);

    rec.reset();
    await page
      .getByRole("navigation", { name: "Workspace navigation" })
      .locator('a[href$="/issues"]')
      .first()
      .click();
    await waitForChatDirectory(page, f, f.agents[0]);
    await expect.poll(() => page.locator('a[href$="/chats/alpha"]').count()).toBeGreaterThan(0);

    rec.reset();
    await page.locator('a[href$="/chats/alpha"]').first().click();
    await expect(
      page.getByText("Reply generation 0: Read once", { exact: true }),
    ).toBeVisible({ timeout: 30_000 });
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({
      timeout: 30_000,
    });
    await animationFrames(page);
    await animationFrames(page);
    await expect.poll(() => rec.readReceipts()).toEqual([]);
  } finally {
    await f.restore();
  }
});

test("reloading a draft chat makes no duplicate chat read", async ({
  page,
  request,
}) => {
  const f = await setup(request, { agentCount: 3 });
  try {
    const rec = recordChatRequests(page, f.company);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await waitForChatDirectory(page, f, f.agents[0]);

    await page.locator(`a[href$="/chats/${f.agents[0].urlKey}"]`).first().click();
    await expect(page).toHaveURL(new RegExp(`/chats/${f.agents[0].urlKey}$`));
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({
      timeout: 30_000,
    });
    await animationFrames(page);
    expect(await json(await request.get(f.chatPath))).toBeNull();

    rec.reset();
    await page.reload();
    await expect(page.getByTestId("task-chat-composer-input")).toBeVisible({
      timeout: 30_000,
    });
    await page.waitForLoadState("networkidle");
    await animationFrames(page);
    await animationFrames(page);

    await expect.poll(() => rec.prefixBootstraps()).toEqual([
      `/api/companies/by-prefix/${f.company.issuePrefix}/chats/alpha/bootstrap`,
    ]);
    await expect.poll(() => rec.issuesBootstraps()).toEqual([]);
    await expect.poll(() => rec.canonicalChatGets().length).toBeLessThanOrEqual(1);
  } finally {
    await f.restore();
  }
});
