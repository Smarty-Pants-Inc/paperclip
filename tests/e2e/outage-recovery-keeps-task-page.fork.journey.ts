import { expect, test, type APIRequestContext, type APIResponse, type Page, type WebSocketRoute } from "@playwright/test";

test.describe.configure({ timeout: 90_000 });
test.use({ actionTimeout: 10_000 });

type SocketPair = { client: WebSocketRoute; server: WebSocketRoute };
type RealtimeControl = { until: number; sockets: Set<SocketPair> };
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
    const pair = { client, server };
    control.sockets.add(pair);
    // Custom close handlers must preserve Playwright's normal forwarding.
    client.onClose((code, reason) => control.sockets.delete(pair) ? server.close({ code, reason }) : undefined);
    server.onClose((code, reason) => control.sockets.delete(pair) ? client.close({ code, reason }) : undefined);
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

// A task page restored during a declared outage stays mounted when the connection
// returns while the identity read is still pending: the hold for unverified saved
// content must not hide it again, or the composer's typed text and attachments go.
test("a task page restored in an outage stays mounted when the connection returns before identity answers", async ({ page, request }) => {
  const data = await fixture(request);
  const draft = "A draft typed while the server was away";
  let sessionHeld = false;
  let releaseSession!: () => void;
  const sessionGate = new Promise<void>(resolve => { releaseSession = resolve; });
  try {
    await page.goto(data.route);
    await expect(page.getByTestId("task-chat-history-content")).toBeVisible({ timeout: 30_000 });
    const interruption = await outage(page);
    await page.route("**/api/auth/get-session", async route => {
      if (Date.now() < interruption.until) return route.fallback();
      sessionHeld = true;
      await sessionGate;
      await route.continue();
    });
    await page.reload();
    const header = page.getByTestId("issue-detail-header").getByRole("heading", { name: data.issue.title, exact: true });
    await expect(header).toBeVisible();
    await expectReconnecting(page);
    const editor = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    await editor.fill(draft);
    const editorHandle = await editor.elementHandle();
    if (!editorHandle) throw new Error("The composer editor should be on the page during the outage");
    interruption.end();
    await expect(page.locator('[data-connection-status="back_online"]')).toBeVisible({ timeout: 35_000 });
    await expect.poll(() => sessionHeld).toBe(true);
    // The connection is back and identity is still pending: the restored page and
    // the same composer stay on screen, with the typed text.
    await expect(header).toBeVisible();
    expect(await editorHandle.evaluate(node => node.isConnected)).toBe(true);
    await expect(editor).toContainText(draft);
    releaseSession();
    await expect(header).toBeVisible();
    expect(await editorHandle.evaluate(node => node.isConnected)).toBe(true);
  } finally {
    releaseSession();
    await request.patch(`/api/companies/${data.company.id}`, { data: { status: "archived" } });
  }
});
