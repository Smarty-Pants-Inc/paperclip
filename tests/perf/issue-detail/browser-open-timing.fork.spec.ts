import { createHash, randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";

const database = "paperclip:open-timings";

type Timing = {
  page: "chat" | "task";
  navigation: "direct" | "reload";
  outcome: string;
  newestMs: number;
  editableMs: number;
  longTaskCount: number;
  longTaskMs: number;
  longestTaskMs: number;
  build: string | null;
};

type TimingWindow = Window & {
  chatOpen?: { read(): Promise<Timing[]>; clear(): Promise<void> };
};

test.use({
  serviceWorkers: "block",
  viewport: { width: 1440, height: 900 },
  launchOptions: process.env.PAPERCLIP_E2E_CHROMIUM ? { executablePath: process.env.PAPERCLIP_E2E_CHROMIUM } : {},
});

for (const kind of ["task", "chat"] as const) {
  test(`${kind}: one local numeric sample per hard open, no outbound copy`, async ({ request, page }) => {
    const marker = `PrivateProbe${randomUUID()}`;
    const company = await request.post("/api/companies", { data: { name: `Open times ${randomUUID()}` } });
    expect(company.ok()).toBeTruthy();
    const { id, issuePrefix } = await company.json();
    const workspace = await request.put(`/api/companies/${id}/workspace-preferences/me`, {
      data: { coordinatorWorkspaceEnabled: true },
    });
    expect(workspace.ok()).toBeTruthy();
    const agent = await request.post(`/api/companies/${id}/agents`, {
      data: { name: "Timing fixture", role: "engineer", status: "paused", adapterType: "process", adapterConfig: { command: "/usr/bin/true" } },
    });
    expect(agent.ok()).toBeTruthy();
    const agentId = (await agent.json()).id;
    const issue = kind === "chat"
      ? await request.post(`/api/companies/${id}/chats/${agentId}`, { data: {} })
      : await request.post(`/api/companies/${id}/issues`, { data: { title: `Sample ${marker}`, status: "backlog" } });
    expect(issue.ok()).toBeTruthy();
    const { id: issueId, identifier } = await issue.json();
    const comment = await request.post(`/api/issues/${issueId}/comments`, {
      data: { body: marker, clientRequestId: randomUUID() },
    });
    expect(comment.ok()).toBeTruthy();
    const commentId = (await comment.json()).id;
    const path = kind === "chat" ? `/${issuePrefix}/chats/${agentId}` : `/${issuePrefix}/issues/${identifier}`;

    // The seed writes above use the API context. Watch the browser itself, not the responses
    // that necessarily deliver the fixture to it. Never dump request payloads on a failure.
    const sent: string[] = [];
    page.context().on("request", (req) => sent.push(req.url(), req.postData() ?? ""));
    const watchSocket = (tab: typeof page) => tab.on("websocket", (ws) => {
      ws.on("framesent", ({ payload }) => sent.push(payload.toString()));
    });
    watchSocket(page);
    const cdp = await page.context().newCDPSession(page);
    await cdp.send("Network.enable");
    const forbidden = [marker, database, "chatOpen.read"];
    const read = () => page.evaluate(() => (window as TimingWindow).chatOpen?.read());
    const stored = () => page.evaluate((name) => new Promise<number[][]>((resolve, reject) => {
      const db = indexedDB.open(name);
      db.onerror = () => reject(db.error);
      db.onsuccess = () => {
        const tx = db.result.transaction(["opens", "next"]);
        const cursor = tx.objectStore("next").getAll();
        const rows = tx.objectStore("opens").getAll();
        tx.onabort = () => reject(tx.error);
        tx.oncomplete = () => {
          if (cursor.result.length !== 1 || !Number.isInteger(cursor.result[0])) reject(new Error("Expected a numeric ring cursor"));
          else resolve(rows.result);
        };
        db.result.close();
      };
    }), database);
    for (const navigation of ["direct", "reload"] as const) {
      await cdp.send("Network.setCacheDisabled", { cacheDisabled: navigation === "direct" });
      const response = navigation === "direct" ? await page.goto(path) : await page.reload();
      await expect(page.locator(`#comment-${commentId}`)).toContainText(marker);
      await expect(page.getByTestId("task-chat-composer-input").locator('textarea, [contenteditable="true"]').first()).toBeEditable();
      const count = navigation === "direct" ? 1 : 2;
      await expect.poll(async () => (await read())?.filter(row => row.outcome === "complete").length, {
        message: "one sample after each complete open", timeout: 15_000,
      }).toBe(count);
      const script = await page.locator("script[data-open-timing]").textContent();
      const csp = await response!.headerValue("content-security-policy");
      expect(csp).toContain(`'sha256-${createHash("sha256").update(script!).digest("base64")}'`);
      const rows = (await read())!;
      const { build, elapsed } = await page.evaluate(() => ({
        build: document.querySelector<HTMLMetaElement>('meta[name="paperclip-build-commit"]')?.content,
        elapsed: performance.now(),
      }));
      expect(rows.map((row) => row.navigation)).toEqual(count === 1 ? ["direct"] : ["direct", "reload"]);
      const row = rows.at(-1)!;
      expect(row.page).toBe(kind);
      expect(row.outcome).toBe("complete");
      if (build) expect(row.build).toBe(build);
      for (const value of [row.newestMs, row.editableMs]) {
        expect(value).toBeGreaterThan(0);
        expect(value).toBeLessThanOrEqual(elapsed);
      }
      expect(row.longTaskCount).toBeGreaterThanOrEqual(0);
      expect(row.longestTaskMs).toBeGreaterThanOrEqual(row.longTaskCount ? 50 : 0);
      expect(row.longTaskMs).toBeGreaterThanOrEqual(row.longestTaskMs);
      expect(row.longTaskMs).toBeLessThanOrEqual(elapsed);
      const entries = await stored();
      expect(entries).toHaveLength(count);
      expect(entries.every((entry) => Array.isArray(entry) && entry.length === 13 && entry.every(Number.isSafeInteger))).toBe(true);
      const raw = JSON.stringify(entries);
      for (const token of [marker, agentId, issueId, commentId]) expect(raw.includes(token)).toBe(false);
      forbidden.push(raw, JSON.stringify(entries.at(-1)), JSON.stringify(row));
    }
    const second = await page.context().newPage();
    watchSocket(second);
    await Promise.all([page.reload(), second.goto(path)]);
    await expect.poll(async () => (await read())?.filter(row => row.outcome === "complete").length, { timeout: 15_000 }).toBe(4);
    expect((await read())!.slice(2).map((sample) => sample.navigation).sort()).toEqual(["direct", "reload"]);
    // Leave after the newest body is showing but before the quiet window ends.
    // Neither a quick reload nor leaving the page should look like a fast open.
    await second.reload();
    await expect(second.locator('[data-conversation-text][data-newest]')).toBeVisible();
    await expect.poll(async () => (await read())?.[4]).toMatchObject({
      outcome: "missing", newestMs: -1, editableMs: -1, longTaskMs: -1,
    });
    await Promise.all([second.waitForEvent("framenavigated"), second.evaluate(() => location.reload())]);
    await expect(second.locator('[data-conversation-text][data-newest]')).toBeVisible();
    await expect.poll(async () => (await read())?.[5]?.outcome).toBe("missing");
    await second.goto("about:blank");
    await expect.poll(async () => (await read())?.slice(4).map(row => row.outcome)).toEqual([
      "reload-before-quiet", "navigated-away",
    ]);
    for (const row of (await read())!.slice(4)) {
      expect(row.newestMs).toBeGreaterThan(0);
      expect([row.longTaskCount, row.longTaskMs, row.longestTaskMs]).toEqual([-1, -1, -1]);
    }
    await page.evaluate(() => (window as TimingWindow).chatOpen!.clear());
    expect(await read()).toEqual([]);
    expect(await stored()).toEqual([]);
    await second.close();
    await page.goto("about:blank");
    expect(sent.some((data) => forbidden.some((token) => data.includes(token) || data.includes(encodeURIComponent(token))))).toBe(false);
  });
}
