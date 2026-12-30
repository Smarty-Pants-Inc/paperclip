import fs from "node:fs/promises";
import { expect, test, type Browser } from "@playwright/test";
import { agentChatCatchupFixture, CATCHUP_ANSWERED_CARDS } from "./agent-chat-catchup-fixture";

const RUNS = 5;

type CacheEvent = {
  t: number;
  key: string;
  type: string;
  action: string | null;
  manual: boolean;
  dataUpdatedAt: number | null;
  dataUpdateCount: number | null;
};

type Sample = {
  run: number;
  writes: CacheEvent[];
  commits: number;
  totalCommits: number;
  releaseAt: number;
  catchupHeld: { comments: boolean; interactions: boolean };
};

let fixture: Awaited<ReturnType<typeof agentChatCatchupFixture>>;
let chatPath: string;
let refs: string[];

test.beforeAll(async ({ request }) => {
  const experimental = await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableStreamlinedUi: true },
  });
  expect(experimental.ok(), await experimental.text()).toBeTruthy();
  fixture = await agentChatCatchupFixture(request, "catchup-writes");
  const preference = await request.put(`/api/companies/${fixture.company.id}/workspace-preferences/me`, {
    data: { coordinatorWorkspaceEnabled: true },
  });
  expect(preference.ok(), await preference.text()).toBeTruthy();
  const announcementResponse = await request.get("/api/announcements/current");
  const announcement = await announcementResponse.json();
  if (announcement) {
    const dismissed = await request.post(`/api/announcements/${announcement.id}/dismiss`, {
      data: { companyId: fixture.company.id },
    });
    expect(dismissed.ok()).toBeTruthy();
  }
  chatPath = `/${fixture.company.issuePrefix}/chats/${fixture.agent.id}`;
  refs = [...new Set([fixture.issue.id, fixture.issue.identifier].filter((value): value is string => typeof value === "string" && value.length > 0).flatMap((value) => [value, value.toLowerCase()]))];
});

async function openCold(browser: Browser, run: number): Promise<Sample> {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await context.newPage();
  try {
    await page.addInitScript(({ targetRefs }) => {
      const m = {
        commits: [] as number[],
        cacheEvents: [] as CacheEvent[],
        attached: false,
        pendingFetches: new Set<string>(),
        releaseAt: null as number | null,
        client: null as unknown,
      };
      Object.assign(window, { __catchupMeasure: m });

      const originalFetch = window.fetch.bind(window);
      window.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
        const raw = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
        const key = new URL(raw, location.href).pathname;
        m.pendingFetches.add(key);
        try {
          return await originalFetch(input, init);
        } finally {
          m.pendingFetches.delete(key);
        }
      };

      const isTargetKey = (key: readonly unknown[]) => {
        if (!Array.isArray(key) || key[0] !== "issues") return false;
        const ref = typeof key[2] === "string" ? key[2].toLowerCase() : "";
        if (!targetRefs.some((value) => value.toLowerCase() === ref)) return false;
        return (key[1] === "comments" && key[3] === "recent") || key[1] === "interactions";
      };

      const findClient = (fiber: Record<string, any> | null): Record<string, any> | null => {
        const stack: Record<string, any>[] = fiber ? [fiber] : [];
        while (stack.length) {
          const node = stack.pop()!;
          const props = node.memoizedProps;
          if (props && typeof props === "object") {
            const value = props.value;
            if (value && typeof value.getQueryCache === "function" && typeof value.setQueryData === "function") return value;
          }
          if (node.child) stack.push(node.child);
          if (node.sibling) stack.push(node.sibling);
        }
        return null;
      };

      const attach = (fiber: Record<string, any> | null) => {
        if (m.attached) return;
        const client = findClient(fiber);
        if (!client) return;
        m.attached = true;
        m.client = client;
        client.getQueryCache().subscribe((event: any) => {
          const key = event.query?.queryKey;
          if (!isTargetKey(key)) return;
          const state = event.query?.state;
          m.cacheEvents.push({
            t: performance.now(),
            key: JSON.stringify(key),
            type: String(event.type),
            action: event.action?.type ? String(event.action.type) : null,
            manual: !!event.action?.manual,
            dataUpdatedAt: typeof state?.dataUpdatedAt === "number" ? state.dataUpdatedAt : null,
            dataUpdateCount: typeof state?.dataUpdateCount === "number" ? state.dataUpdateCount : null,
          });
        });
      };

      const hook = {
        supportsFiber: true,
        isDisabled: false,
        renderers: new Map<number, unknown>(),
        inject(renderer: unknown) {
          const id = this.renderers.size + 1;
          this.renderers.set(id, renderer);
          return id;
        },
        onCommitFiberRoot(_id: number, root: { current: Record<string, any> }) {
          m.commits.push(performance.now());
          if (!m.attached) attach(root?.current ?? null);
        },
      };
      (window as unknown as { __REACT_DEVTOOLS_GLOBAL_HOOK__: typeof hook }).__REACT_DEVTOOLS_GLOBAL_HOOK__ = hook;
    }, { targetRefs: refs });

    const held = { comments: false, interactions: false };
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const isCatchupComments = (url: URL) =>
      url.pathname === `/api/issues/${fixture.issue.id}/comments` && url.searchParams.get("order") === "asc";
    const isCatchupInteractions = (url: URL) => url.pathname === `/api/issues/${fixture.issue.id}/interactions`;
    await page.route(isCatchupComments, async (route) => {
      held.comments = true;
      await gate;
      await route.continue();
    });
    await page.route(isCatchupInteractions, async (route) => {
      held.interactions = true;
      await gate;
      await route.continue();
    });

    // Hold the entry and chat chunks as the late-reply spec does: the early
    // bootstrap read settles and the live socket subscribes before the chat
    // chunk mounts, so the catch-up sees the document's inactive seeds.
    let releaseEntry!: () => void;
    let releaseChat!: () => void;
    const entry = new Promise<void>((resolve) => { releaseEntry = resolve; });
    const chat = new Promise<void>((resolve) => { releaseChat = resolve; });
    let chatHeld = false;
    await page.route(/\/assets\/index-[^/]+\.js$/, async (route) => {
      await entry;
      await route.continue();
    });
    await page.route(/\/assets\/AgentChat-[^/]+\.js$/, async (route) => {
      chatHeld = true;
      await chat;
      await route.continue();
    });

    const network = await context.newCDPSession(page);
    await network.send("Network.enable");
    let subscribed = false;
    network.on("Network.webSocketHandshakeResponseReceived", ({ response }) => {
      if (response.status === 101) subscribed = true;
    });

    const opening = `/api/companies/by-prefix/${fixture.company.issuePrefix}/chats/${fixture.agent.id}/bootstrap`;
    const early = page.waitForResponse((response) => new URL(response.url()).pathname === opening && response.ok());
    try {
      await page.goto(chatPath, { waitUntil: "commit" });
      await early;
      releaseEntry();
      await expect.poll(() => subscribed && chatHeld, { timeout: 20_000 }).toBe(true);
      await expect.poll(() => held, { timeout: 20_000 }).toEqual({ comments: true, interactions: true });
      releaseChat();
    } finally {
      releaseEntry();
      releaseChat();
    }

    await expect(page.getByTestId("task-chat-thread").locator(':scope > [aria-busy="false"]')).toBeVisible({ timeout: 20_000 });
    await expect(page.getByTestId("task-chat-composer-stack").locator('[contenteditable="true"]').last()).toBeEditable({ timeout: 20_000 });
    await expect(page.getByText(`Which approach should step ${CATCHUP_ANSWERED_CARDS + 1} take?`).first()).toBeVisible({ timeout: 20_000 });

    // Both catch-up reads are held and the thread is mounted. Wait until no
    // other request is in flight and React has stopped committing, so any
    // later write or commit belongs to the released catch-up reads alone.
    await page.waitForFunction((issueId) => {
      const m = (window as unknown as { __catchupMeasure: { attached: boolean; pendingFetches: Set<string>; commits: number[] } }).__catchupMeasure;
      const allowed = new Set([`/api/issues/${issueId}/comments`, `/api/issues/${issueId}/interactions`]);
      const pending = [...m.pendingFetches].filter((path) => !allowed.has(path));
      const lastCommit = m.commits.at(-1) ?? 0;
      return m.attached && pending.length === 0 && performance.now() - lastCommit > 120;
    }, fixture.issue.id, { timeout: 20_000 });

    const commentsDone = page.waitForResponse((response) => {
      const url = new URL(response.url());
      return isCatchupComments(url) && response.ok();
    });
    const interactionsDone = page.waitForResponse((response) => {
      const url = new URL(response.url());
      return isCatchupInteractions(url) && response.ok();
    });
    const releaseAt = await page.evaluate(() => {
      const m = (window as unknown as { __catchupMeasure: { releaseAt: number | null } }).__catchupMeasure;
      m.releaseAt = performance.now();
      return m.releaseAt;
    });
    release();
    await Promise.all([commentsDone, interactionsDone]);
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));

    const measured = await page.evaluate(() => {
      const m = (window as unknown as {
        __catchupMeasure: { commits: number[]; cacheEvents: CacheEvent[]; releaseAt: number };
      }).__catchupMeasure;
      return { commits: m.commits, cacheEvents: m.cacheEvents, releaseAt: m.releaseAt };
    });
    const writes = measured.cacheEvents.filter((event) =>
      event.t >= measured.releaseAt && event.type === "updated" && event.action === "success" && event.manual);
    return {
      run,
      writes,
      commits: measured.commits.filter((t) => t >= measured.releaseAt).length,
      totalCommits: measured.commits.length,
      releaseAt: measured.releaseAt,
      catchupHeld: held,
    };
  } finally {
    await context.close();
  }
}

test("five cold opens write nothing and commit nothing when the catch-up finds nothing missed", async ({ browser }, info) => {
  test.setTimeout(120_000);
  const samples: Sample[] = [];
  for (let run = 1; run <= RUNS; run++) samples.push(await openCold(browser, run));
  await fs.writeFile(info.outputPath("catchup-writes.json"), JSON.stringify(samples, null, 2));
  const summary = samples.map(({ run, writes, commits }) => ({ run, writes: writes.length, commits }));
  console.log(`catch-up writes/commits per cold open: ${JSON.stringify(summary)}`);
  for (const sample of samples) {
    expect(sample.catchupHeld).toEqual({ comments: true, interactions: true });
    expect(sample.writes.map((event) => event.key), `run ${sample.run} cache writes`).toEqual([]);
    expect(sample.commits, `run ${sample.run} React commits`).toBe(0);
  }
});
