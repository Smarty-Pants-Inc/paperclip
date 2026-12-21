import fs from "node:fs";
import { performance } from "node:perf_hooks";
import path from "node:path";
import { expect, test, type Browser, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

const HOLD_MS = 3_000;
const SAMPLE_MS = 100;
const SAMPLE_AFTER_RELEASE_MS = 1_000;
const SCREENSHOT_AT_MS = 1_000;

type HoldTarget = "chats" | "agents";

type RowState = {
  plannedMs: number;
  offsetMs: number;
  alpha: boolean;
  beta: boolean;
  gamma: boolean;
  visibleRows: number;
  skeleton: boolean;
  skeletonCount: number;
  status: string | null;
};

type NetworkEvent = {
  at: number;
  kind: "request" | "response" | "finished" | "failed";
  method?: string;
  path?: string;
  status?: number;
};

type HoldResult = {
  target: HoldTarget;
  holdStartedAt: number;
  holdReleasedAt: number | null;
  navigationToHoldMs: number;
  heldRequests: number;
  rowsVisibleDuringHold: boolean;
  skeletonDuringHold: boolean;
  screenshotAtMs: number | null;
  screenshotPath: string;
  afterScreenshotPath: string;
  samples: RowState[];
  network: NetworkEvent[];
  networkPath: string;
  samplesCsvPath: string;
  samplesJsonPath: string;
};

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function readRowState(page: Page, names: readonly string[]): Promise<Omit<RowState, "plannedMs" | "offsetMs">> {
  return page.evaluate((agentNames) => {
    const isVisible = (el: Element | null): boolean => {
      if (!el) return false;
      const rect = el.getBoundingClientRect();
      const style = window.getComputedStyle(el);
      return rect.width > 0 && rect.height > 0 && style.display !== "none" && style.visibility !== "hidden";
    };
    const links = Array.from(document.querySelectorAll('aside a[aria-label^="Open chat with "]'));
    const linkFor = (name: string) => links.find((link) => link.getAttribute("aria-label") === `Open chat with ${name}`) ?? null;
    const rowVisible = agentNames.map((name) => isVisible(linkFor(name)));
    const visibleRows = links.filter(isVisible).length;
    const skeletonNodes = document.querySelectorAll('aside [class~="motion-safe:animate-pulse"]');
    const statusNode = document.querySelector('aside span[role="status"]');
    return {
      alpha: rowVisible[0] ?? false,
      beta: rowVisible[1] ?? false,
      gamma: rowVisible[2] ?? false,
      visibleRows,
      skeleton: skeletonNodes.length > 0,
      skeletonCount: skeletonNodes.length,
      status: statusNode?.textContent ?? null,
    };
  }, names as string[]);
}

function csvFor(samples: readonly RowState[]): string {
  const header = "planned_ms,actual_offset_ms,alpha_row_visible,beta_row_visible,gamma_row_visible,visible_rows,skeleton,skeleton_count,status";
  const rows = samples.map((sample) => [
    sample.plannedMs,
    sample.offsetMs,
    sample.alpha,
    sample.beta,
    sample.gamma,
    sample.visibleRows,
    sample.skeleton,
    sample.skeletonCount,
    sample.status ?? "",
  ].join(","));
  return `${header}\n${rows.join("\n")}\n`;
}

function markdownTable(target: HoldTarget, samples: readonly RowState[]): string {
  const lines = [
    `### ${target} read held for ${HOLD_MS} ms`,
    "",
    `| planned ms from hold start | actual ms | Alpha row | Beta row | Gamma row | visible rows | skeleton | status |`,
    `| ---: | ---: | --- | --- | --- | ---: | --- | --- |`,
    ...samples.map((sample) => `| ${sample.plannedMs} | ${sample.offsetMs} | ${sample.alpha} | ${sample.beta} | ${sample.gamma} | ${sample.visibleRows} | ${sample.skeleton} (${sample.skeletonCount}) | ${sample.status ?? ""} |`),
    "",
  ];
  return lines.join("\n");
}

async function measureHold(options: {
  browser: Browser;
  baseURL: string;
  companyId: string;
  companyPrefix: string;
  agentNames: readonly string[];
  target: HoldTarget;
  outDir: string;
}): Promise<HoldResult> {
  const { browser, baseURL, companyId, companyPrefix, agentNames, target, outDir } = options;
  const context = await browser.newContext({
    baseURL,
    storageState: {
      cookies: [],
      origins: [{ origin: baseURL, localStorage: [{ name: "paperclip:browser-data-owner", value: "local-board" }] }],
    },
  });
  const page = await context.newPage();
  const network: NetworkEvent[] = [];
  const targetPath = target === "chats"
    ? `/api/companies/${companyId}/chats`
    : `/api/companies/${companyId}/agents`;

  page.on("request", (request) => {
    const url = new URL(request.url());
    if (url.pathname.startsWith("/api/")) {
      network.push({ at: Date.now(), kind: "request", method: request.method(), path: url.pathname });
    }
  });
  page.on("response", (response) => {
    const url = new URL(response.url());
    if (url.pathname.startsWith("/api/")) {
      network.push({ at: Date.now(), kind: "response", method: response.request().method(), path: url.pathname, status: response.status() });
    }
  });
  page.on("requestfinished", (request) => {
    const url = new URL(request.url());
    if (url.pathname.startsWith("/api/")) {
      network.push({ at: Date.now(), kind: "finished", method: request.method(), path: url.pathname });
    }
  });
  page.on("requestfailed", (request) => {
    const url = new URL(request.url());
    if (url.pathname.startsWith("/api/")) {
      network.push({ at: Date.now(), kind: "failed", method: request.method(), path: url.pathname });
    }
  });

  let holdStartedAt = 0;
  let holdStartedPerf = 0;
  let holdReleasedAt: number | null = null;
  let markHoldStarted: (() => void) | null = null;
  const holdStarted = new Promise<void>((resolve) => { markHoldStarted = resolve; });
  let heldRequests = 0;

  await page.route((url) => url.pathname === targetPath, async (route) => {
    const request = route.request();
    if (request.method() !== "GET") {
      await route.continue();
      return;
    }
    heldRequests += 1;
    if (holdStartedAt === 0) {
      holdStartedAt = Date.now();
      holdStartedPerf = performance.now();
      markHoldStarted?.();
    }
    const releaseAt = holdStartedAt + HOLD_MS;
    const remaining = releaseAt - Date.now();
    if (remaining > 0) await sleep(remaining);
    if (holdReleasedAt === null) holdReleasedAt = Date.now();
    await route.continue();
  });

  const navigationStartedAt = Date.now();
  const navigation = page.goto(`/${companyPrefix}/chats`, { waitUntil: "domcontentloaded" }).catch(() => null);
  await Promise.race([
    holdStarted,
    sleep(30_000).then(() => { throw new Error(`Timed out waiting for ${target} list GET`); }),
  ]);
  const navigationToHoldMs = holdStartedAt - navigationStartedAt;

  const samples: RowState[] = [];
  let screenshotAtMs: number | null = null;
  const screenshotPath = path.join(outDir, `${target}-hold-1s.png`);
  const screenshotPromise = (async () => {
    const wait = holdStartedAt + SCREENSHOT_AT_MS - Date.now();
    if (wait > 0) await sleep(wait);
    screenshotAtMs = Date.now() - holdStartedAt;
    await page.screenshot({ path: screenshotPath, fullPage: false });
  })();

  for (let plannedMs = 0; plannedMs <= HOLD_MS + SAMPLE_AFTER_RELEASE_MS; plannedMs += SAMPLE_MS) {
    const wait = holdStartedPerf + plannedMs - performance.now();
    if (wait > 0) await sleep(wait);
    const state = await readRowState(page, agentNames);
    const offsetMs = performance.now() - holdStartedPerf;
    samples.push({ plannedMs, offsetMs, ...state });
  }

  await screenshotPromise;
  await navigation;

  const afterScreenshotPath = path.join(outDir, `${target}-hold-after.png`);
  await page.screenshot({ path: afterScreenshotPath, fullPage: false });

  const duringHoldAfterWarmup = samples.filter((sample) => sample.offsetMs >= 500 && sample.offsetMs <= HOLD_MS - SAMPLE_MS);
  const rowsVisibleDuringHold = duringHoldAfterWarmup.length > 0
    && duringHoldAfterWarmup.every((sample) => sample.alpha && sample.beta && sample.gamma);
  const skeletonDuringHold = duringHoldAfterWarmup.length > 0
    && duringHoldAfterWarmup.every((sample) => sample.skeleton && !sample.alpha && !sample.beta && !sample.gamma);

  const samplesJsonPath = path.join(outDir, `${target}-hold-samples.json`);
  const samplesCsvPath = path.join(outDir, `${target}-hold-samples.csv`);
  const networkPath = path.join(outDir, `${target}-hold-network.json`);
  fs.writeFileSync(samplesJsonPath, JSON.stringify({ target, holdStartEpochMs: holdStartedAt, holdReleasedEpochMs: holdReleasedAt, navigationToHoldMs, heldRequests, samples }, null, 2));
  fs.writeFileSync(samplesCsvPath, csvFor(samples));
  fs.writeFileSync(networkPath, JSON.stringify({ target, holdStartEpochMs: holdStartedAt, holdReleasedEpochMs: holdReleasedAt, navigationToHoldMs, heldRequests, events: network }, null, 2));

  await context.close();
  return {
    target,
    holdStartedAt,
    holdReleasedAt,
    navigationToHoldMs,
    heldRequests,
    rowsVisibleDuringHold,
    skeletonDuringHold,
    screenshotAtMs,
    screenshotPath,
    afterScreenshotPath,
    samples,
    network,
    networkPath,
    samplesCsvPath,
    samplesJsonPath,
  };
}

test("chat list page keeps the already-loaded agent roster visible while the chat list read is slow", async ({ browser, request }, testInfo) => {
  test.setTimeout(180_000);
  const f = await setup(request, { agentCount: 3 });
  const outDir = process.env.CHAT_ROSTER_PROBE_OUT ?? path.join(testInfo.outputDir, "chat-roster-probe");
  fs.mkdirSync(outDir, { recursive: true });
  const baseURL = test.info().project.use.baseURL as string;
  const agentNames = f.agents.map((agent) => agent.name);
  try {
    for (const agent of f.agents) {
      await json(await request.post(`/api/companies/${f.company.id}/chats/${agent.id}`, { data: {} }));
    }
    const chats = await json(await request.get(`/api/companies/${f.company.id}/chats`));
    expect(Array.isArray(chats)).toBe(true);
    expect(chats).toHaveLength(3);
    expect(new Set(chats.map((chat: any) => chat.conversationAgentId))).toEqual(new Set(f.agents.map((agent) => agent.id)));

    const chatsHold = await measureHold({
      browser,
      baseURL,
      companyId: f.company.id,
      companyPrefix: f.company.issuePrefix,
      agentNames,
      target: "chats",
      outDir,
    });
    const agentsHold = await measureHold({
      browser,
      baseURL,
      companyId: f.company.id,
      companyPrefix: f.company.issuePrefix,
      agentNames,
      target: "agents",
      outDir,
    });

    const summary = {
      baseURL,
      companyId: f.company.id,
      companyPrefix: f.company.issuePrefix,
      agents: f.agents.map((agent) => ({ id: agent.id, name: agent.name })),
      chatsHold: {
        ...chatsHold,
        network: undefined,
        networkEvents: chatsHold.network,
      },
      agentsHold: {
        ...agentsHold,
        network: undefined,
        networkEvents: agentsHold.network,
      },
    };
    fs.writeFileSync(path.join(outDir, "probe-summary.json"), JSON.stringify(summary, null, 2));
    fs.writeFileSync(path.join(outDir, "tables.md"), [
      `BASE fix-line tip: ${process.env.CHAT_ROSTER_PROBE_BASE_SHA ?? "see report"}`,
      "",
      markdownTable("chats", chatsHold.samples),
      markdownTable("agents", agentsHold.samples),
    ].join("\n"));

    console.log(`CHAT_ROSTER_PROBE navigationToHoldMs chats=${chatsHold.navigationToHoldMs} agents=${agentsHold.navigationToHoldMs}`);
    console.log(`CHAT_ROSTER_PROBE rowsVisibleDuringHold chats=${chatsHold.rowsVisibleDuringHold} agents=${agentsHold.rowsVisibleDuringHold}`);
    console.log(`CHAT_ROSTER_PROBE skeletonDuringHold chats=${chatsHold.skeletonDuringHold} agents=${agentsHold.skeletonDuringHold}`);
    console.log(`\n${markdownTable("chats", chatsHold.samples)}`);
    console.log(`\n${markdownTable("agents", agentsHold.samples)}`);
    console.log(`CHAT_ROSTER_PROBE screenshotAtMs chats=${chatsHold.screenshotAtMs} agents=${agentsHold.screenshotAtMs}`);

    await testInfo.attach("chats-hold-samples", { path: chatsHold.samplesCsvPath, contentType: "text/csv" });
    await testInfo.attach("agents-hold-samples", { path: agentsHold.samplesCsvPath, contentType: "text/csv" });
    await testInfo.attach("chats-hold-1s", { path: chatsHold.screenshotPath, contentType: "image/png" });
    await testInfo.attach("agents-hold-1s", { path: agentsHold.screenshotPath, contentType: "image/png" });
    await testInfo.attach("probe-summary", { path: path.join(outDir, "probe-summary.json"), contentType: "application/json" });

    // Both holds held the intended GET for the full 3 s.
    expect(chatsHold.heldRequests).toBe(1);
    expect(agentsHold.heldRequests).toBe(1);
    expect((chatsHold.holdReleasedAt ?? 0) - chatsHold.holdStartedAt).toBeGreaterThanOrEqual(HOLD_MS - 50);
    expect((agentsHold.holdReleasedAt ?? 0) - agentsHold.holdStartedAt).toBeGreaterThanOrEqual(HOLD_MS - 50);
    expect(chatsHold.network.some((event) => event.kind === "response" && event.status === 200 && event.path === `/api/companies/${f.company.id}/chats` && event.at >= chatsHold.holdStartedAt + HOLD_MS - 100)).toBe(true);
    expect(agentsHold.network.some((event) => event.kind === "response" && event.status === 200 && event.path === `/api/companies/${f.company.id}/agents` && event.at >= agentsHold.holdStartedAt + HOLD_MS - 100)).toBe(true);

    // The roster had already arrived during the chat-list hold.
    const agentsResponseDuringChatsHold = chatsHold.network.find((event) => event.kind === "response" && event.status === 200 && event.path === `/api/companies/${f.company.id}/agents`);
    expect(agentsResponseDuringChatsHold, "agents list response arrived during the chat-list hold").toBeTruthy();
    expect(agentsResponseDuringChatsHold!.at - chatsHold.holdStartedAt).toBeLessThan(500);
    const chatsResponseDuringAgentsHold = agentsHold.network.find((event) => event.kind === "response" && event.status === 200 && event.path === `/api/companies/${f.company.id}/chats`);
    expect(chatsResponseDuringAgentsHold, "chats list response arrived during the agents hold").toBeTruthy();
    expect(chatsResponseDuringAgentsHold!.at - agentsHold.holdStartedAt).toBeLessThan(500);

    // Control: while the agents read is held, a skeleton is correct and no roster row can be shown.
    expect(agentsHold.skeletonDuringHold, "control agents hold showed the skeleton").toBe(true);
    expect(agentsHold.rowsVisibleDuringHold, "control agents hold kept all rows hidden").toBe(false);
    expect(agentsHold.samples.at(-1)).toMatchObject({ alpha: true, beta: true, gamma: true, skeleton: false });

    // Desired behavior: the slow chat-list read does not blank the already-loaded agent rows.
    expect(chatsHold.rowsVisibleDuringHold, "each agent's row stayed visible throughout the chat-list hold").toBe(true);
    expect(chatsHold.skeletonDuringHold, "chat-list hold did not show the roster skeleton").toBe(false);
  } finally {
    await f.restore();
  }
});

test("mobile picker shows no chat label while chat history loads and labels each agent once it settles", async ({ browser, request }) => {
  test.setTimeout(120_000);
  const f = await setup(request, { agentCount: 3 });
  const [alpha, beta, gamma] = f.agents;
  const baseURL = test.info().project.use.baseURL as string;
  const chatsPath = `/api/companies/${f.company.id}/chats`;
  const context = await browser.newContext({
    baseURL,
    viewport: { width: 390, height: 844 },
    isMobile: true,
    hasTouch: true,
    storageState: {
      cookies: [],
      origins: [{ origin: baseURL, localStorage: [{ name: "paperclip:browser-data-owner", value: "local-board" }] }],
    },
  });
  const page = await context.newPage();
  let release!: () => void;
  const chatsReleased = new Promise<void>((resolve) => { release = resolve; });
  let markHeld!: () => void;
  const chatsHeld = new Promise<void>((resolve) => { markHeld = resolve; });
  let heldRequests = 0;
  try {
    for (const agent of [alpha, beta]) {
      await json(await request.post(`${chatsPath}/${agent.id}`, { data: {} }));
    }
    const chats = await json(await request.get(chatsPath));
    expect(new Set(chats.map((chat: any) => chat.conversationAgentId))).toEqual(new Set([alpha.id, beta.id]));

    await page.route((url) => url.pathname === chatsPath, async (route) => {
      if (route.request().method() !== "GET") {
        await route.continue();
        return;
      }
      heldRequests += 1;
      markHeld();
      await chatsReleased;
      await route.continue();
    });

    await page.goto(`/${f.company.issuePrefix}/chats`, { waitUntil: "domcontentloaded" });
    await Promise.race([
      chatsHeld,
      sleep(30_000).then(() => { throw new Error("Timed out waiting for chats list GET"); }),
    ]);

    const browseChats = page.getByRole("button", { name: "Browse chats", exact: true });
    await expect(browseChats).toBeVisible({ timeout: 30_000 });
    await browseChats.click();
    const dialog = page.getByRole("dialog");
    await expect(dialog.getByRole("heading", { name: "Chat with an agent", exact: true })).toBeVisible();
    const rows = dialog.locator('[data-slot="command-item"]');
    await expect(rows).toHaveCount(3, { timeout: 30_000 });
    const rowFor = (name: string) => rows.filter({ hasText: name });

    expect(heldRequests).toBe(1);
    for (const agent of f.agents) {
      await expect(rowFor(agent.name), `${agent.name} has one picker row`).toHaveCount(1);
      await expect(rowFor(agent.name).getByText("New chat", { exact: true }), `${agent.name} must not guess New chat while chat history loads`).toHaveCount(0);
      await expect(rowFor(agent.name).getByText("Open chat", { exact: true }), `${agent.name} must not guess Open chat while chat history loads`).toHaveCount(0);
    }

    release();
    await expect(rowFor(alpha.name).getByText("Open chat", { exact: true })).toBeVisible();
    await expect(rowFor(beta.name).getByText("Open chat", { exact: true })).toBeVisible();
    await expect(rowFor(gamma.name).getByText("New chat", { exact: true })).toBeVisible();
  } finally {
    release();
    await context.close();
    await f.restore();
  }
});

test("historical chats do not show 'No chats yet' while the chat list read is pending", async ({ browser, request }, testInfo) => {
  test.setTimeout(180_000);
  const f = await setup(request, { agentCount: 3 });
  const outDir = process.env.CHAT_ROSTER_PROBE_OUT ?? path.join(testInfo.outputDir, "chat-roster-probe");
  fs.mkdirSync(outDir, { recursive: true });
  const baseURL = test.info().project.use.baseURL as string;
  const chatsPath = `/api/companies/${f.company.id}/chats`;
  const probes: Array<Record<string, unknown>> = [];
  try {
    for (const agent of f.agents) {
      await json(await request.post(`${chatsPath}/${agent.id}`, { data: {} }));
    }
    // Retire every agent, so the live roster is empty and every past chat belongs to a historical agent.
    for (const agent of f.agents) {
      await json(await request.post(`/api/agents/${agent.id}/terminate`, { data: {} }));
    }
    expect(await json(await request.get(`/api/companies/${f.company.id}/agents`))).toEqual([]);
    const chats = await json(await request.get(chatsPath));
    expect(new Set(chats.map((chat: any) => chat.conversationAgentId))).toEqual(new Set(f.agents.map((agent) => agent.id)));

    const viewports = [
      { name: "desktop", width: 1280, height: 800 },
      { name: "mobile", width: 390, height: 844, isMobile: true, hasTouch: true },
    ] as const;
    for (const viewport of viewports) {
      let release!: () => void;
      const chatsReleased = new Promise<void>((resolve) => { release = resolve; });
      let markHeld!: () => void;
      const chatsHeld = new Promise<void>((resolve) => { markHeld = resolve; });
      let heldRequests = 0;
      const context = await browser.newContext({
        baseURL,
        viewport: { width: viewport.width, height: viewport.height },
        ...(viewport.isMobile ? { isMobile: true, hasTouch: true } : {}),
        storageState: {
          cookies: [],
          origins: [{ origin: baseURL, localStorage: [{ name: "paperclip:browser-data-owner", value: "local-board" }] }],
        },
      });
      const page = await context.newPage();
      const heldPath = path.join(outDir, `historical-chats-${viewport.name}-held.png`);
      const releasedPath = path.join(outDir, `historical-chats-${viewport.name}-released.png`);
      try {
        await page.route((url) => url.pathname === chatsPath, async (route) => {
          if (route.request().method() !== "GET") {
            await route.continue();
            return;
          }
          heldRequests += 1;
          markHeld();
          await chatsReleased;
          await route.continue();
        });

        await page.goto(`/${f.company.issuePrefix}/chats`, { waitUntil: "domcontentloaded" });
        await Promise.race([
          chatsHeld,
          sleep(30_000).then(() => { throw new Error(`Timed out waiting for chats list GET at ${viewport.name}`); }),
        ]);

        const aside = page.getByRole("complementary", { name: "Chat contacts", exact: true });
        await expect(aside).toBeVisible({ timeout: 30_000 });
        // Wait for the roster and session reads to settle: with an empty roster the
        // sidebar's status announces 0 agents, and the only read still pending is chats.
        await expect(aside.locator('span[role="status"]')).toHaveText("0 agents", { timeout: 30_000 });
        await expect(aside.getByText("No chats yet", { exact: true })).toHaveCount(0);
        await page.screenshot({ path: heldPath, fullPage: false });
        probes.push({ viewport: viewport.name, phase: "held", heldRequests, noChatsYet: 0 });

        release();
        for (const agent of f.agents) {
          await expect(aside.getByRole("link", { name: `Open chat with ${agent.name}`, exact: true })).toBeVisible({ timeout: 30_000 });
        }
        await expect(aside.getByText("No chats yet", { exact: true })).toHaveCount(0);
        await page.screenshot({ path: releasedPath, fullPage: false });
        probes.push({ viewport: viewport.name, phase: "released", heldRequests, rows: f.agents.map((agent) => agent.name) });
        await testInfo.attach(`historical-chats-${viewport.name}-held`, { path: heldPath, contentType: "image/png" });
        await testInfo.attach(`historical-chats-${viewport.name}-released`, { path: releasedPath, contentType: "image/png" });
      } finally {
        release();
        await context.close();
      }
    }
    fs.writeFileSync(path.join(outDir, "historical-chat-list-probe.json"), JSON.stringify({ companyId: f.company.id, probes }, null, 2));
  } finally {
    await f.restore();
  }
});
