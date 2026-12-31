import { expect, test, type APIRequestContext, type APIResponse, type Page, type WebSocketRoute } from "@playwright/test";

// The three cases of disconnect-resilience.spec.ts that read or edit the task's title and text, with the steps of the
// title card: the text is read on its own page, and a restored title draft is found in the field there. That spec stays
// as upstream wrote it, so these cases fail there on purpose and keep their checks here (scripts/ci/known-reds.json).
// Two names are spelled another way here than there, with the same effect.
test.describe.configure({ timeout: 90_000 });
test.use({ actionTimeout: 10_000 });

type SocketBridge = { client: WebSocketRoute; server: WebSocketRoute };
type RealtimeControl = { until: number; sockets: Set<SocketBridge> };
const realtime = new WeakMap<Page, RealtimeControl>();
const outageClose = { code: 1013, reason: "Simulated outage" };

async function closeSockets(control: RealtimeControl) {
  const sockets = [...control.sockets];
  control.sockets.clear();
  await Promise.all(sockets.flatMap(({ client, server }) => [client.close(outageClose), server.close(outageClose)]));
}

test.beforeEach(async ({ page }) => {
  const control: RealtimeControl = { until: 0, sockets: new Set() };
  realtime.set(page, control);
  // Intercept before navigation, including the first connection while its
  // server handshake is still pending. Reloads use the same outage deadline.
  await page.routeWebSocket("**/api/companies/*/events/ws", async client => {
    if (Date.now() < control.until) { await client.close(outageClose); return; }
    const server = client.connectToServer();
    const socketBridge = { client, server };
    control.sockets.add(socketBridge);
    // Custom close handlers must preserve Playwright's normal forwarding.
    client.onClose((code, reason) => control.sockets.delete(socketBridge) ? server.close({ code, reason }) : undefined);
    server.onClose((code, reason) => control.sockets.delete(socketBridge) ? client.close({ code, reason }) : undefined);
  });
});

test.afterEach(async ({ page }) => {
  const control = realtime.get(page);
  if (!control) return;
  control.until = Infinity;
  await closeSockets(control);
  realtime.delete(page);
});

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

async function fixture(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `Disconnect recovery ${Date.now()}` } }));
  const issue = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Keep this task visible", description: "Saved task context stays visible.", status: "backlog", assigneeAgentId: null, assigneeUserId: null },
  }));
  return { company, issue, route: `/${company.issuePrefix}/issues/${issue.identifier}` };
}

async function expectTaskText(page: Page, issue: { title: string; description: string }) {
  await page.getByTestId("issue-detail-header").getByRole("heading", { name: issue.title, exact: true }).click();
  await expect(page.getByRole("dialog").getByText(issue.description, { exact: true })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
}

async function outage(page: Page) {
  let until = Date.now() + 20_000;
  let failures = 0;
  const control = realtime.get(page);
  if (!control) throw new Error("Realtime interception must be installed before navigation");
  control.until = until;
  await page.route("**/api/**", async route => {
    if (Date.now() >= until) return route.fallback();
    failures += 1;
    await route.fulfill({ status: 503, json: { error: "tenant_app_unavailable" } });
  });
  await closeSockets(control);
  return {
    get until() { return until; },
    end() {
      until = Date.now();
      control.until = 0;
    },
    failures: () => failures,
  };
}

async function expectReconnecting(page: Page) {
  await expect(page.locator('[data-connection-status="reconnecting"]')).toHaveCount(1, { timeout: 10_000 });
  await expect(page.getByText("tenant_app_unavailable", { exact: false })).toHaveCount(0);
  await expect(page.locator('p.text-destructive, span.text-destructive, div.text-destructive, [role="alert"]')
    .filter({ hasNotText: /^Danger Zone$/ }).filter({ visible: true })).toHaveCount(0);
}

async function expectCachedTask(page: Page, issue: { id: string; title: string }) {
  await expect.poll(() => page.evaluate(task => Object.entries(localStorage).some(([key, value]) => {
    if (!key.startsWith("paperclip:query-cache:v1:")) return false;
    try {
      const record = JSON.parse(value) as { state?: { queries?: Array<{ state?: { data?: { id?: string; title?: string } } }> } };
      return record.state?.queries?.some(query => query.state?.data?.id === task.id && query.state.data.title === task.title) ?? false;
    } catch { return false; }
  }), issue)).toBe(true);
}

test("a comment typed during a 20-second outage posts once and loaded task content stays visible", async ({ page, request }) => {
  const data = await fixture(request);
  const body = "A comment retained through the disconnect";
  let successfulPosts = 0;
  page.on("response", response => {
    if (response.request().method() === "POST" && response.url().endsWith("/comments")
      && response.request().postDataJSON()?.body === body && response.ok()) successfulPosts += 1;
  });
  try {
    await page.goto(data.route);
    const header = page.getByTestId("issue-detail-header");
    await expect(page.getByTestId("task-chat-history-content")).toBeVisible({ timeout: 30_000 });
    await expect(header.getByRole("heading", { name: data.issue.title, exact: true })).toBeVisible();
    await expectTaskText(page, data.issue);
    const interruption = await outage(page);
    await page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]').fill(body);
    await page.getByTestId("task-chat-composer-send").click();
    await expect.poll(interruption.failures).toBeGreaterThan(0);
    await expectReconnecting(page);
    await expect(header.getByRole("heading", { name: data.issue.title, exact: true })).toBeVisible();
    await expect(page.getByText(body, { exact: true }).first()).toBeVisible();
    expect((await json(await request.get(`/api/issues/${data.issue.id}/comments`))).filter((comment: { body: string }) => comment.body === body)).toHaveLength(0);
    interruption.end();
    await expect(page.locator('[data-connection-status="back_online"]')).toBeVisible({ timeout: 35_000 });
    expect(Date.now()).toBeGreaterThanOrEqual(interruption.until);
    await expect.poll(async () => (await json(await request.get(`/api/issues/${data.issue.id}/comments`)))
      .filter((comment: { body: string }) => comment.body === body).length).toBe(1);
    await expect.poll(() => successfulPosts).toBe(1);
    await page.reload();
    await expect(page.getByText(body, { exact: true })).toBeVisible();
    expect((await json(await request.get(`/api/issues/${data.issue.id}`))).assigneeAgentId).toBeNull();
  } finally {
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

test("a reload during a 20-second outage restores settings, sidebar and a recent task", async ({ page, request }) => {
  const data = await fixture(request);
  try {
    await page.goto(data.route);
    await expect(page.getByTestId("task-chat-history-content")).toBeVisible({ timeout: 30_000 });
    await expect(page.getByTestId("issue-detail-header").getByRole("heading", { name: data.issue.title, exact: true })).toBeVisible();
    await expectCachedTask(page, data.issue);
    await page.getByRole("button", { name: "Open account menu", exact: true }).click();
    await page.getByRole("link", { name: "Settings", exact: true }).click();
    await expect(page.getByRole("heading", { name: "General", exact: true })).toBeVisible();
    await expect(page.locator('input[type="text"]').first()).toHaveValue(data.company.name);
    await expect.poll(() => page.evaluate(() => Object.keys(localStorage).some(key => key.startsWith("paperclip:query-cache:v1:") && key.endsWith(":root")))).toBe(true);
    const interruption = await outage(page);
    await page.reload();
    await expect(page.getByRole("heading", { name: "General", exact: true })).toBeVisible();
    await expect(page.locator('input[type="text"]').first()).toHaveValue(data.company.name);
    await expectReconnecting(page);
    await page.goBack();
    await expect(page.getByRole("link").filter({ hasText: data.issue.title }).first()).toBeVisible();
    await expect(page.getByTestId("issue-detail-header").getByRole("heading", { name: data.issue.title, exact: true })).toBeVisible();
    await expectReconnecting(page);
    await expectTaskText(page, data.issue);
    interruption.end();
    await expect(page.locator('[data-connection-status="back_online"]')).toBeVisible({ timeout: 35_000 });
  } finally {
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

test("a restored title draft cannot overwrite an edit made after its cached base", async ({ page, request }) => {
  const data = await fixture(request);
  const draft = "My restored title B";
  const newer = "A newer server title C";
  let releaseReads!: () => void;
  const gate = new Promise<void>(resolve => { releaseReads = resolve; });
  let replayWrites = 0;
  page.on("request", incoming => {
    if (incoming.method() === "PATCH" && incoming.postDataJSON()?.title === draft) replayWrites += 1;
  });
  try {
    await page.goto(data.route);
    await expect(page.getByTestId("task-chat-history-content")).toBeVisible({ timeout: 30_000 });
    await expectCachedTask(page, data.issue);
    const session = await json(await request.get("/api/auth/get-session"));
    const owner = session.user.id as string;
    const key = `paperclip:inline-draft:v2:${owner}:issue:${data.issue.id}:title`;
    await page.evaluate(({ key, draft, base }) => localStorage.setItem(key, JSON.stringify({ version: 1, draft, base })), { key, draft, base: data.issue.title });
    const paths = new Set([data.issue.id, data.issue.identifier].map(ref => `/api/issues/${ref}`.toLowerCase()));
    await page.route("**/api/issues/**", async route => {
      if (route.request().method() === "GET" && paths.has(new URL(route.request().url()).pathname.toLowerCase())) await gate;
      await route.fallback();
    });
    await json(await request.fetch(`/api/issues/${data.issue.id}`, { method: "PATCH", data: { title: newer } }));
    const verifiedSession = page.waitForResponse(response => new URL(response.url()).pathname === "/api/auth/get-session" && response.ok());
    await page.reload();
    await verifiedSession;
    await page.getByTestId("issue-detail-header").getByRole("heading", { name: draft, exact: true }).click();
    const editor = page.getByRole("dialog").getByRole("textbox", { name: "Task title" });
    await expect(editor).toHaveValue(draft, { timeout: 30_000 });
    expect(replayWrites).toBe(0);
    releaseReads();
    await expect(editor).toHaveAttribute("aria-invalid", "true", { timeout: 30_000 });
    await expect(editor).toHaveValue(draft);
    expect((await json(await request.get(`/api/issues/${data.issue.id}`))).title).toBe(newer);
    expect(await page.evaluate(key => localStorage.getItem(key), key)).toContain(draft);
    expect(replayWrites).toBe(0);
  } finally {
    releaseReads();
    await page.unroute("**/api/issues/**");
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});
