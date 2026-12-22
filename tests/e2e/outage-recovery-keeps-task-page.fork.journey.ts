import { expect, test, type APIRequestContext, type APIResponse, type Page, type WebSocketRoute } from "@playwright/test";

test.describe.configure({ timeout: 90_000 });
test.use({ actionTimeout: 10_000 });

type TaskFrame = { path: string; shown: string[] };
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
  await page.routeWebSocket("**/api/companies/*/events/ws*", async client => {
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
  const other = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Another saved task", description: "Saved before the outage.", status: "backlog", assigneeAgentId: null, assigneeUserId: null },
  }));
  // The same title as the first task: only its address and identifier tell them apart.
  const twin = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: issue.title, description: "The same title, saved before the outage.", status: "backlog", assigneeAgentId: null, assigneeUserId: null, allowDuplicate: true },
  }));
  expect(twin.identifier).not.toBe(issue.identifier);
  const route = (item: { identifier: string }) => `/${company.issuePrefix}/issues/${item.identifier}`;
  return { company, issue, other, twin, route: route(issue), otherRoute: route(other), twinRoute: route(twin) };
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
// The release is that page's alone, for as long as it stays open: another saved task
// opened before identity answers waits for the answer, and so does the first one
// when the person goes back to it.
test("a task page restored in an outage stays mounted, and another saved task waits, until identity answers", async ({ page, request }) => {
  const data = await fixture(request);
  const draft = "A draft typed while the server was away";
  let sessionHeld = false;
  let releaseSession!: () => void;
  const sessionGate = new Promise<void>(resolve => { releaseSession = resolve; });
  const heading = (title: string) => page.getByTestId("issue-detail-header").getByRole("heading", { name: title, exact: true });
  try {
    for (const route of [data.twinRoute, data.otherRoute, data.route]) {
      await page.goto(route);
      await expect(page.getByTestId("task-chat-history-content")).toBeVisible({ timeout: 30_000 });
      // The composer opens once the page has read whether the task is paused; that read is then saved too.
      await expect(page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]')).toBeVisible({ timeout: 30_000 });
    }
    const interruption = await outage(page);
    await page.route("**/api/auth/get-session", async route => {
      if (Date.now() < interruption.until) return route.fallback();
      sessionHeld = true;
      await sessionGate;
      await route.continue();
    });
    await page.reload();
    const header = heading(data.issue.title);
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
    // Move inside the same page load, still before identity answers.
    const open = (route: string) => page.evaluate(next => {
      history.pushState(null, "", next);
      dispatchEvent(new PopStateEvent("popstate"));
    }, route);
    // Record every frame from here until the answer, through each move: which tasks the page header, the
    // breadcrumbs and the browser title name.
    const names = [data.issue.identifier, data.issue.title, data.twin.identifier, data.other.title];
    await page.evaluate(wanted => {
      const frames: TaskFrame[] = [];
      const sample = () => {
        const text = [document.querySelector('[data-testid="issue-detail-header"]')?.textContent,
          document.querySelector('nav[aria-label="breadcrumb"]')?.textContent, document.title].join("\n");
        frames.push({ path: location.pathname, shown: wanted.filter(name => text.includes(name)) });
        requestAnimationFrame(sample);
      };
      Object.assign(window, { taskFrames: frames });
      requestAnimationFrame(sample);
    }, names);
    const readFrames = () => page.evaluate(() => (window as unknown as { taskFrames: TaskFrame[] }).taskFrames.slice());
    const ninetyMoreFrames = async () => {
      const from = (await readFrames()).length;
      await expect.poll(async () => (await readFrames()).length, { timeout: 20_000 }).toBeGreaterThan(from + 90);
    };
    await expect.poll(async () => (await readFrames()).length).toBeGreaterThan(5);
    // A task with the same title as the one on screen.
    await open(data.twinRoute);
    await ninetyMoreFrames();
    const twinVisit = (await readFrames()).filter(frame => frame.path === data.twinRoute);
    expect.soft(twinVisit.some(frame => frame.shown.length === 0), "the first task is hidden before going back to it").toBe(true);
    expect.soft(twinVisit.at(-1)?.shown, "no task is named at the end of the same-titled task's visit").toEqual([]);
    // Back to the first task: its page was closed in between, so it is a new view and waits too.
    await page.goBack();
    await expect(page).toHaveURL(new RegExp(`${data.route}$`));
    await ninetyMoreFrames();
    await open(data.otherRoute);
    await ninetyMoreFrames();
    await page.goBack();
    await expect(page).toHaveURL(new RegExp(`${data.route}$`));
    await ninetyMoreFrames();
    const frames = await readFrames();
    expect(frames[0].shown, "the task open in the outage is on screen before the first move").toContain(data.issue.identifier);
    const left = frames.findIndex(frame => frame.path !== data.route);
    const hidden = frames.findIndex((frame, index) => index >= left && frame.shown.length === 0);
    const during = frames.slice(left, hidden < 0 ? frames.length : hidden);
    const after = hidden < 0 ? [] : frames.slice(hidden);
    console.log("outage-recovery", JSON.stringify({
      utc: new Date().toISOString(), frames: frames.length, beforeFirstMove: left, untilHidden: hidden < 0 ? null : hidden - left,
      afterHidden: after.length, namedAfterHidden: after.filter(frame => frame.shown.length > 0).length,
      sameTitle: frames.filter(frame => frame.shown.includes(data.twin.identifier)).length,
      third: frames.filter(frame => frame.shown.includes(data.other.title)).length,
    }));
    expect.soft(hidden, "the first move hides the task that was open").toBeGreaterThan(-1);
    // Until then the page can only still show the task it showed before.
    expect.soft(during.flatMap(frame => frame.shown).filter(name => name === data.twin.identifier || name === data.other.title),
      "another task named while the first one leaves").toEqual([]);
    expect.soft(after.filter(frame => frame.shown.length > 0).length, "frames naming any task before identity answered").toBe(0);
    releaseSession();
    await expect(header).toBeVisible();
    await expect(editor).toContainText(draft);
    await page.goForward();
    await expect(heading(data.other.title)).toBeVisible();
    // A chat that does not exist names itself, not the task left before it.
    await open(`/${data.company.issuePrefix}/chats/${crypto.randomUUID()}`);
    await expect(page.locator("main").getByText(/not found|could not|couldn.t/i).first()).toBeVisible({ timeout: 20_000 });
    await expect.poll(() => page.title()).not.toContain(data.other.title);
  } finally {
    releaseSession();
    await request.patch(`/api/companies/${data.company.id}`, { data: { status: "archived" } });
  }
});

// A task held behind the identity check is marked read only once the person can see it. A tab in the
// background paints no frame, so the check stands in for one by withholding animation frames.
test("a held saved task is marked read only after it is painted in front", async ({ page, request }) => {
  const data = await fixture(request);
  const heading = page.getByTestId("issue-detail-header").getByRole("heading", { name: data.issue.title, exact: true });
  const content = page.getByTestId("task-chat-history-content");
  let releaseSession!: () => void;
  const sessionGate = new Promise<void>(resolve => { releaseSession = resolve; });
  try {
    // The first visit marks the task read by itself; its request must be over before the later ones are counted.
    const isRead = (sent: { method(): string; url(): string }) =>
      sent.method() === "POST" && new URL(sent.url()).pathname === `/api/issues/${data.issue.id}/read`;
    const firstVisitRead = page.waitForResponse(response => isRead(response.request()), { timeout: 45_000 });
    await page.goto(data.route);
    await expect(content).toBeVisible({ timeout: 30_000 });
    await expect(page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]')).toBeVisible({ timeout: 30_000 });

    await firstVisitRead;
    const reads: string[] = [];
    const archives: string[] = [];
    page.on("request", sent => {
      if (new URL(sent.url()).pathname === `/api/issues/${data.issue.id}/inbox-archive`) archives.push(sent.method());
      if (isRead(sent)) reads.push(sent.url());
    });
    await page.addInitScript(() => {
      const frame = window.requestAnimationFrame.bind(window);
      const waiting: FrameRequestCallback[] = [];
      let background = false;
      window.requestAnimationFrame = callback => frame(time => { if (background) waiting.push(callback); else callback(time); });
      Object.assign(window, { setBackgroundTab: (value: boolean) => {
        background = value;
        if (!value) for (const callback of waiting.splice(0)) frame(callback);
      } });
    });
    const setBackground = (value: boolean) => page.evaluate(next =>
      (window as unknown as { setBackgroundTab: (value: boolean) => void }).setBackgroundTab(next), value);
    let sessionHeld = false;
    await page.route("**/api/auth/get-session", async route => {
      sessionHeld = true;
      await sessionGate;
      await route.continue();
    });
    await page.reload();
    await expect.poll(() => sessionHeld).toBe(true);
    await expect(page.getByRole("status", { name: "Loading conversation" }).first()).toBeVisible();
    // Stay held for longer than the page's own 1.5 s read fallback.
    const heldAt = Date.now();
    await expect.poll(() => Date.now() - heldAt, { timeout: 10_000 }).toBeGreaterThan(3_000);
    await expect(heading).toHaveCount(0);
    expect(reads, "read receipts while the task is held").toEqual([]);
    // A word typed while the composer is not on screen does not act on the task: "y" archives an open one.
    await page.keyboard.type("yes");

    await setBackground(true);
    releaseSession();
    await expect(content).toBeAttached({ timeout: 20_000 });
    await expect(content).not.toBeVisible();
    const releasedAt = Date.now();
    await expect.poll(() => Date.now() - releasedAt, { timeout: 10_000 }).toBeGreaterThan(3_000);
    expect(reads, "read receipts before the released task is painted").toEqual([]);

    expect.soft(archives, "archive requests from a word typed while the task was held").toEqual([]);
    await setBackground(false);
    await expect(content).toBeVisible();
    await expect.poll(() => reads.length, { timeout: 20_000 }).toBeGreaterThan(0);
  } finally {
    releaseSession();
    await page.unrouteAll({ behavior: "ignoreErrors" });
    await request.patch(`/api/companies/${data.company.id}`, { data: { status: "archived" } });
  }
});
