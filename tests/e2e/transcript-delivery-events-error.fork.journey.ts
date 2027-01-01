import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// Run it with playwright-transcript-delivery-events-error.fork.config.ts. The Fork journeys job builds no runnerd.
test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");

async function setupCompletedRun(page: Page, request: APIRequestContext, companyName: string) {
  const company = await json(await request.post("/api/companies", { data: { name: companyName } }));
  const original = await json(await request.get("/api/instance/settings/experimental"));
  const cleanup = async () => {
    const live = await json(await request.get(`/api/companies/${company.id}/live-runs`));
    for (const run of live) await json(await request.post(`/api/heartbeat-runs/${run.id}/cancel`));
    await json(await request.patch("/api/instance/settings/experimental", { data: {
      enableNativeRunner: original.enableNativeRunner,
      enableWorktreeRunExecution: original.enableWorktreeRunExecution,
    } }));
  };
  try {
    await json(await request.patch("/api/instance/settings/experimental", { data: { enableNativeRunner: true, enableWorktreeRunExecution: true } }));
    await json(await request.post(`/api/companies/${company.id}/user-secret-definitions`, { data: { key: "OPENAI_API_KEY", name: "Fixture credential" } }));
    await json(await request.post(`/api/companies/${company.id}/me/user-secrets`, { data: { definitionKey: "OPENAI_API_KEY", value: "not-a-real-model-key" } }));
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: { name: "CEO", role: "ceo", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini", env: {
        OPENAI_API_KEY: { type: "user_secret_ref", key: "OPENAI_API_KEY", version: "latest", required: true },
      } } } }));
    await expect.poll(async () => (await json(await request.get(`/api/agents/${agent.id}`))).lifecycleState,
      { timeout: 30_000 }).toBe("ready");
    await page.goto(`/${company.issuePrefix}/agents/${agent.id}/overview`);
    await page.getByRole("link", { name: "Tasks", exact: true }).click();
    await page.getByRole("button", { name: "New Task", exact: true }).last().click();
    const dialog = page.getByRole("dialog");
    await dialog.getByRole("textbox", { name: "editable markdown" }).fill("Summarize the launch decisions and include the source link");
    await expect(dialog.getByRole("button", { name: "Select assignee" })).toContainText("CEO");
    await dialog.getByRole("button", { name: "Create task", exact: true }).click();
    await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/issues`))).length).toBe(1);
    const [issue] = await json(await request.get(`/api/companies/${company.id}/issues`));
    const route = `/${company.issuePrefix}/issues/${issue.identifier}`;
    await page.goto(route);
    let runId = "";
    await expect.poll(async () => {
      const runs = await json(await request.get(`/api/companies/${company.id}/heartbeat-runs`));
      runId = runs[0]?.id ?? "";
      return runs[0]?.status;
    }).toBe("running");
    await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs`)))[0]?.status,
      { timeout: 70_000 }).toBe("succeeded");
    await expect(page.getByText("STREAM-42: The launch has two stages.", { exact: false }).first()).toBeVisible();
    await page.goto(`/${company.issuePrefix}/agents/${agent.id}/runs/${runId}`);
    const eventDetails = page.getByText(/^Events \(\d+\)$/).locator("..");
    await expect(eventDetails.getByText("STREAM-42: The launch has two stages.", { exact: false }).first()).toBeVisible();
    return { runId, cleanup };
  } catch (error) {
    await cleanup();
    throw error;
  }
}

async function emptyRunLog(page: Page, logRoute: string) {
  await page.route(logRoute, async route => {
    const response = await route.fetch();
    await route.fulfill({ json: { ...await response.json(), content: "", nextOffset: 0 } });
  });
}

test("non-transient events failure shows the inline error and Retry events recovers the transcript", async ({ page, request }) => {
  test.setTimeout(120_000);
  const { runId, cleanup } = await setupCompletedRun(page, request, "Native transcript events error");
  try {
    const eventsRoute = `**/api/heartbeat-runs/${runId}/events?*`;
    const logRoute = `**/api/heartbeat-runs/${runId}/log?*`;
    // 500 is not in TRANSIENT_STATUSES (ui/src/api/errors.ts:45).
    let answerEvents = () => {};
    const held = new Promise<void>(resolve => { answerEvents = resolve; });
    await page.route(eventsRoute, async route => {
      await held;
      await route.fulfill({ status: 500, json: { error: "Events history is unavailable" } });
    });
    await emptyRunLog(page, logRoute);
    // The viewer also re-reads the events without the button: 2 s after a failure, and on news from the
    // live socket (it opens, or reports the run's status). Either one hides a dead button. So before the
    // 500 arrives, open a socket that says nothing and pause the page clock.
    let liveOpened = () => {};
    const liveOpen = new Promise<void>(resolve => { liveOpened = resolve; });
    // The page's first message shows that its socket is open.
    await page.routeWebSocket(/\/events\/ws/, socket => socket.onMessage(() => liveOpened()));
    await page.clock.install();
    const eventsRequested = page.waitForRequest(eventsRoute);
    await page.reload();
    await eventsRequested;
    await liveOpen;
    await page.clock.pauseAt(await page.evaluate(() => Date.now()) + 5_000);
    answerEvents();
    const eventDetails = page.getByText(/^Events \(\d+\)$/).locator("..");
    await expect(page.getByText("Could not load events. Try again.", { exact: true })).toBeVisible();
    await expect(page.getByRole("button", { name: "Retry events", exact: true })).toBeVisible();
    await expect(page.getByText("No log events.", { exact: true })).toHaveCount(0);
    await page.unroute(eventsRoute);
    await page.unroute(logRoute);
    await page.getByRole("button", { name: "Retry events", exact: true }).click();
    await expect(eventDetails.getByText("STREAM-42: The launch has two stages.", { exact: false }).first()).toBeVisible();
    await expect(page.getByText("Could not load events. Try again.", { exact: true })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Retry events", exact: true })).toHaveCount(0);
  } finally {
    await cleanup();
  }
});

test("transient 503 events failure shows no inline error, keeps Loading run logs, and recovers by itself", async ({ page, request }) => {
  test.setTimeout(120_000);
  const { runId, cleanup } = await setupCompletedRun(page, request, "Native transcript transient events");
  try {
    const eventsRoute = `**/api/heartbeat-runs/${runId}/events?*`;
    const logRoute = `**/api/heartbeat-runs/${runId}/log?*`;
    let eventsAttempts = 0;
    await page.route(eventsRoute, route => {
      eventsAttempts += 1;
      return route.fulfill({ status: 503, json: { error: "History temporarily unavailable" } });
    });
    await emptyRunLog(page, logRoute);
    await page.addInitScript(() => {
      const seen = { error: false };
      Object.assign(window, { transcriptEventsErrorSeen: seen });
      new MutationObserver(() => {
        if (document.body?.textContent?.includes("Could not load events. Try again.")) seen.error = true;
      }).observe(document, { subtree: true, childList: true, characterData: true });
    });
    await page.reload();
    await expect(page.getByText("Loading run logs...", { exact: true })).toBeVisible();
    // The UI's own second request proves it treated the 503 as transient.
    await expect.poll(() => eventsAttempts, { timeout: 15_000 }).toBeGreaterThanOrEqual(2);
    await expect(page.getByText("Could not load events. Try again.", { exact: true })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Retry events", exact: true })).toHaveCount(0);
    expect(await page.evaluate(() => (window as unknown as { transcriptEventsErrorSeen: { error: boolean } }).transcriptEventsErrorSeen.error)).toBe(false);
    await expect(page.getByText("Loading run logs...", { exact: true })).toBeVisible();
    await page.unroute(eventsRoute);
    await page.unroute(logRoute);
    const eventDetails = page.getByText(/^Events \(\d+\)$/).locator("..");
    await expect(eventDetails.getByText("STREAM-42: The launch has two stages.", { exact: false }).first()).toBeVisible({ timeout: 15_000 });
    await expect(page.getByText("Could not load events. Try again.", { exact: true })).toHaveCount(0);
    expect(await page.evaluate(() => (window as unknown as { transcriptEventsErrorSeen: { error: boolean } }).transcriptEventsErrorSeen.error)).toBe(false);
    await expect(page.getByText("Loading run logs...", { exact: true })).toHaveCount(0);
  } finally {
    await cleanup();
  }
});
