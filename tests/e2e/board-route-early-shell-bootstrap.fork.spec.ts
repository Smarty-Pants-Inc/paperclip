import { expect, test, type Page } from "@playwright/test";

const SHELL_READS = ["/api/health", "/api/auth/get-session"];

/** Counts the page's shell reads: one each means that the page used the early answers, or read them itself, but not both. */
function countShellReads(page: Page) {
  const counts = Object.fromEntries(SHELL_READS.map((path) => [path, 0]));
  page.on("request", (request) => {
    const { pathname } = new URL(request.url());
    if (pathname in counts) counts[pathname]! += 1;
  });
  return counts;
}

test("the Agents page starts the session read before the entry module finishes loading, and reads session and health once", async ({ browser, request, baseURL }) => {
  test.setTimeout(120_000);
  let companyId: string | null = null;
  try {
    const companyResponse = await request.post("/api/companies", {
      data: { name: `Board route bootstrap ${Date.now()}` },
    });
    expect(companyResponse.ok(), `${companyResponse.status()} ${await companyResponse.text()}`).toBe(true);
    const company = await companyResponse.json();
    companyId = company.id;
    const agentResponse = await request.post(`/api/companies/${company.id}/agents`, {
      data: {
        name: "Bootstrap verification agent",
        role: "engineer",
        adapterType: "process",
        adapterConfig: { command: "/bin/true", args: [] },
      },
    });
    expect(agentResponse.ok(), `${agentResponse.status()} ${await agentResponse.text()}`).toBe(true);

    const context = await browser.newContext({
      baseURL,
      viewport: { width: 1280, height: 720 },
      storageState: {
        cookies: [],
        origins: [{ origin: new URL(baseURL!).origin, localStorage: [{ name: "paperclip:browser-data-owner", value: "local-board" }] }],
      },
    });
    try {
      const page = await context.newPage();
      const shellReads = countShellReads(page);
      const cdp = await context.newCDPSession(page);
      await cdp.send("Network.enable");
      await cdp.send("Network.setCacheDisabled", { cacheDisabled: true });
      await cdp.send("Network.emulateNetworkConditions", {
        offline: false,
        latency: 100,
        downloadThroughput: -1,
        uploadThroughput: -1,
      });
      await page.goto(`/${company.issuePrefix}/agents`, { waitUntil: "domcontentloaded" });
      await expect(page.locator('[data-canonical-toolbar="agents"]')).toBeVisible();
      await page.waitForFunction(() => {
        const resources = performance.getEntriesByType("resource") as PerformanceResourceTiming[];
        const session = resources.find((entry) => new URL(entry.name).pathname === "/api/auth/get-session");
        const entrySrc = document.querySelector('script[type="module"][src]')?.getAttribute("src");
        const entry = entrySrc ? resources.find((item) => new URL(item.name).pathname === entrySrc) : undefined;
        return Boolean(session && session.responseEnd > 0 && entry && entry.responseEnd > 0);
      }, undefined, { timeout: 30_000 });

      const timing = await page.evaluate(() => {
        const resources = performance.getEntriesByType("resource") as PerformanceResourceTiming[];
        const pick = (pathname: string) => resources.find((entry) => new URL(entry.name).pathname === pathname);
        const session = pick("/api/auth/get-session");
        const entrySrc = document.querySelector('script[type="module"][src]')?.getAttribute("src") ?? null;
        const entry = entrySrc ? pick(entrySrc) : undefined;
        return {
          sessionStart: session?.startTime ?? null,
          entryFetchStart: entry?.fetchStart ?? null,
          entryResponseEnd: entry?.responseEnd ?? null,
          entrySrc,
        };
      });

      expect(timing.sessionStart, "missing /api/auth/get-session resource timing").not.toBeNull();
      expect(timing.entryResponseEnd, "missing entry module resource timing").not.toBeNull();
      // The entry module cannot begin evaluating before its response ends, so
      // a session request starting before responseEnd starts before evaluation.
      expect(
        timing.sessionStart!,
        `session started at ${timing.sessionStart} ms, after entry module ${timing.entrySrc} response ended at ${timing.entryResponseEnd} ms`,
      ).toBeLessThan(timing.entryResponseEnd!);
      expect(shellReads).toEqual({ "/api/health": 1, "/api/auth/get-session": 1 });
    } finally {
      await context.close();
    }

    // Only the app can make the operator's shell reads, both on the first visit and on return.
    for (const visit of ["first", "return"] as const) {
      await test.step(`operator: ${visit} visit`, async () => {
        const firstVisit = visit === "first";
        const operator = await browser.newContext({
          baseURL,
          viewport: { width: 1280, height: 720 },
          storageState: {
            cookies: [],
            origins: firstVisit ? [] : [{
              origin: new URL(baseURL!).origin,
              localStorage: [
                { name: "paperclip:browser-data-owner", value: "local-board" },
                { name: "paperclip.localOperatorToken", value: "synthetic-operator-token" },
              ],
            }],
          },
        });
        try {
          const page = await operator.newPage();
          const shellReads = countShellReads(page);
          const fragment = firstVisit ? "#paperclip-local-operator=synthetic-operator-token" : "";
          await page.goto(`/${company.issuePrefix}/agents${fragment}`, { waitUntil: "domcontentloaded" });
          await expect(page.locator('[data-canonical-toolbar="agents"]')).toBeVisible();
          expect(shellReads).toEqual({ "/api/health": 1, "/api/auth/get-session": 1 });
        } finally {
          await operator.close();
        }
      });
    }
  } finally {
    if (companyId) {
      await request.patch(`/api/companies/${companyId}`, { data: { status: "archived" } }).catch(() => {});
    }
  }
});

// The app's router ignores letter case, so a public address in any case is still public: the head must read nothing there.
test("a public page, in any letter case, and a simulated outage start no shell read before the entry module has loaded", async ({ browser, baseURL }) => {
  test.setTimeout(120_000);
  const context = await browser.newContext({ baseURL, viewport: { width: 1280, height: 720 } });
  try {
    // The outage that QA switches on in the browser is simulated by the app: the head must send nothing past it.
    const outage = "/E2E/agents";
    for (const pathname of [
      outage,
      "/auth",
      "/AUTH",
      "/Sign-In",
      "/sign-up",
      "/login",
      "/Invite/not-a-real-invite",
      "/Board-Claim/not-a-real-claim",
      "/cli-auth",
      "/Mcp-Connect",
      "/dot-connect",
      "/mcp-device",
      "/assistant-connections",
      "/OAuth-Handoff",
    ]) {
      const page = await context.newPage();
      if (pathname === outage) await page.addInitScript(() => localStorage.setItem("paperclipSimulateOutage", "503"));
      const early: string[] = [];
      let entryServed = false;
      // Hold the entry module, so that every read seen before it is released comes from the head script.
      let release = () => {};
      const held = new Promise<void>((resolve) => { release = resolve; });
      page.on("request", (request) => {
        const path = new URL(request.url()).pathname;
        if (!entryServed && SHELL_READS.includes(path)) early.push(path);
      });
      const entryModule = /\/assets\/index-[^/]+\.js$/;
      await page.route(entryModule, async (route) => {
        await held;
        await route.continue().catch(() => {});
      });
      try {
        await Promise.all([
          page.waitForRequest(entryModule),
          page.goto(pathname, { waitUntil: "commit" }),
        ]);
        // The preload scanner can request the module before the parser runs the inline script.
        await page.waitForFunction(() => document.readyState !== "loading");
        expect(early, `shell reads from the head on ${pathname}`).toEqual([]);
      } finally {
        if (pathname === outage) await page.evaluate(() => localStorage.clear());
        entryServed = true;
        release();
        await page.close();
      }
    }
  } finally {
    await context.close();
  }
});
