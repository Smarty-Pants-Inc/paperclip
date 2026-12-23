import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { expect, test, type Browser, type BrowserContext, type Page, type TestInfo } from "@playwright/test";

type Preference = { reasoningDisplay?: Record<string, string> };

// A person's Show reasoning choice for one agent holds wherever they open that
// agent's chat again. The server here is a real authenticated instance on a
// persistent embedded database, so it can be restarted mid-journey.
const ROOT = path.resolve(import.meta.dirname, "../..");
const HOME = fs.mkdtempSync(path.join(os.tmpdir(), "paperclip-reasoning-display-"));
const INSTANCE = path.join(HOME, "instances", "default");
// The server prints its first invitation, token included, so its output stays in memory. Only a copy without tokens is written.
const LOG = path.join(ROOT, "test-results", "reasoning-display-server.log");
let output = "";
const OWNER = { name: "Reasoning Owner", email: "owner@reasoning.test", password: "reasoning-owner-password" };
const OTHER = { name: "Other Person", email: "other@reasoning.test", password: "reasoning-other-password" };
const VIEWER = { name: "Viewer Person", email: "viewer@reasoning.test", password: "reasoning-viewer-password" };
const OWNER_KEY = "paperclip:browser-data-owner";
// One throwaway signing secret per run, the same across restarts so sessions survive them.
const AUTH_SECRET = randomBytes(32).toString("hex");
let server: ChildProcess | undefined;
let port = 0;
let databasePort = 0;
const soft = expect.configure({ soft: true });

const freePort = () => new Promise<number>((resolve, reject) => {
  const probe = net.createServer().once("error", reject);
  probe.listen(0, "127.0.0.1", () => {
    const { port: free } = probe.address() as net.AddressInfo;
    probe.close(() => resolve(free));
  });
});

const listening = (target: number) => new Promise<boolean>(resolve => {
  const socket = net.connect(target, "127.0.0.1");
  socket.once("connect", () => { socket.destroy(); resolve(true); });
  socket.once("error", () => resolve(false));
});

/** `operator`: settings the operator gives the whole install in its environment. */
async function startServer(operator: Record<string, string> = {}) {
  const env = Object.fromEntries(Object.entries(process.env)
    .filter(([key]) => !key.startsWith("PAPERCLIP_") && !["PORT", "HOST", "DATABASE_URL", "BETTER_AUTH_URL", "BETTER_AUTH_BASE_URL"].includes(key)));
  server = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "cli/src/index.ts", "run", "--data-dir", HOME], {
    cwd: ROOT, detached: true, stdio: ["ignore", "pipe", "pipe"],
    env: { ...env, BETTER_AUTH_SECRET: AUTH_SECRET, PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1", ...operator },
  });
  for (const stream of [server.stdout, server.stderr]) stream?.setEncoding("utf8").on("data", (text: string) => { output += text; });
  await expect.poll(() => fetch(`http://127.0.0.1:${port}/api/health`).then(r => r.ok, () => false), { timeout: 180_000 }).toBe(true);
}

async function stopServer() {
  const child = server;
  server = undefined;
  if (!child?.pid || child.exitCode !== null) return;
  const exited = new Promise(resolve => child.once("exit", resolve));
  process.kill(-child.pid, "SIGTERM");
  await exited;
  await expect.poll(async () => await listening(port) || await listening(databasePort), { timeout: 60_000 }).toBe(false);
}

test.beforeAll(async () => {
  [port, databasePort] = [await freePort(), await freePort()];
  fs.mkdirSync(INSTANCE, { recursive: true });
  fs.writeFileSync(path.join(INSTANCE, "config.json"), JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: {
      mode: "embedded-postgres", embeddedPostgresDataDir: path.join(INSTANCE, "db"), embeddedPostgresPort: databasePort,
      backup: { enabled: false, intervalMinutes: 60, retentionDays: 30, dir: path.join(INSTANCE, "data", "backups") },
    },
    logging: { mode: "file", logDir: path.join(INSTANCE, "logs") },
    server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, allowedHostnames: [], serveUi: true },
    telemetry: { enabled: false },
    updates: { checkEnabled: false },
    auth: { baseUrlMode: "auto", disableSignUp: false },
    storage: {
      provider: "local_disk", localDisk: { baseDir: path.join(INSTANCE, "data", "storage") },
      s3: { bucket: "paperclip", region: "us-east-1", prefix: "", forcePathStyle: false },
    },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: path.join(INSTANCE, "secrets", "master.key") } },
  }, null, 2));
  await startServer();
});

test.afterAll(async () => {
  await stopServer();
  fs.mkdirSync(path.dirname(LOG), { recursive: true });
  fs.writeFileSync(LOG, output.replace(/pcp_[A-Za-z0-9_-]+/g, "pcp_removed"));
  fs.rmSync(HOME, { recursive: true, force: true });
});

async function browserAt(browser: Browser, info: TestInfo, host = "127.0.0.1") {
  return browser.newContext({ baseURL: `http://${host}:${port}`, recordVideo: { dir: info.outputPath("videos") } });
}

async function signUp(page: Page, person: typeof OWNER) {
  await page.goto("/auth");
  await page.getByRole("button", { name: "Create one" }).click();
  await page.getByLabel("Name").fill(person.name);
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  await page.getByRole("button", { name: "Create Account" }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
}

async function signIn(page: Page) {
  if (!new URL(page.url()).pathname.startsWith("/auth")) await page.goto("/auth");
  await page.getByLabel("Email").fill(OWNER.email);
  await page.getByLabel("Password").fill(OWNER.password);
  await page.getByRole("button", { name: /^Sign in$/i }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
}

async function api<T>(page: Page, url: string, method = "GET", data?: unknown): Promise<T> {
  const origin = new URL(page.url()).origin;
  const response = await page.request.fetch(new URL(url, origin).href, { method, data, headers: { Origin: origin } });
  // The message is a step title even when the check passes, so it names the call and its status, never a body.
  expect(response.ok(), `${method} ${url.replace(/[0-9a-f-]{36}/gi, ":id")}: ${response.status()}`).toBe(true);
  return response.json();
}

/** An invitation's path and answer carry its token. Send them with Node's own fetch, as the page's signed-in person, so
 * they reach no step title, trace or video; an error names only the operation and its status. */
async function sendInvitation<T>(page: Page, operation: string, url: string, data: unknown): Promise<T> {
  const origin = new URL(page.url()).origin;
  const cookie = (await page.context().cookies(origin)).map(({ name, value }) => `${name}=${value}`).join("; ");
  const response = await fetch(new URL(url, origin), {
    method: "POST", headers: { "Content-Type": "application/json", Origin: origin, Cookie: cookie }, body: JSON.stringify(data),
  });
  if (!response.ok) throw new Error(`${operation}: ${response.status}`);
  return response.json() as Promise<T>;
}

const acceptInvitation = (page: Page, inviteUrl: string) => sendInvitation(page, "accept an invitation",
  `/api/invites/${new URL(inviteUrl, page.url()).pathname.split("/").at(-1)}/accept`, { requestType: "human" });

async function inviteToCompany(from: Page, to: Page, companyId: string, humanRole: string) {
  const { inviteUrl } = await sendInvitation<{ inviteUrl: string }>(from, "create an invitation", `/api/companies/${companyId}/invites`, {
    allowedJoinTypes: "human", humanRole,
  });
  await acceptInvitation(to, inviteUrl);
}

const THOUGHT = "The first list has eight names in it.";
const WORKING = ["The second list is longer than the first.", "The third list is still to be read."];
const ANSWER = "Eight of them came.";

/** A finished reply with a thought before its answer and, after it, a running reply with two thoughts, written into the
 * throwaway instance's own database: no provider is behind these agents. */
async function seedReplies(companyId: string, agentId: string, chat: { id: string; conversationSessionGeneration: number; conversationUserId: string }) {
  const sql = createRequire(path.join(ROOT, "packages/db/package.json"))("postgres")(`postgres://paperclip:paperclip@127.0.0.1:${databasePort}/paperclip`, { max: 1 });
  try {
    for (const [index, thoughts] of [[THOUGHT], WORKING].entries()) {
      const live = index === 1, runId = randomUUID(), questionId = randomUUID();
      // A page reads a reply whole, thoughts included, when the reply began after the page was opened. Nothing could tell an
      // open page of these replies, so they begin a little later than now.
      const at = new Date(Date.now() + (live ? 120_000 : 60_000)), asked = new Date(+at - 1_000);
      await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, created_at, updated_at)
        values (${questionId}, ${companyId}, ${chat.id}, 'user', ${chat.conversationUserId}, ${live ? "And the others?" : "How many came?"}, ${asked}, ${asked})`;
      await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, finished_at, updated_at, context_snapshot)
        values (${runId}, ${companyId}, ${agentId}, ${chat.id}, ${chat.id}, 'native', ${live ? "running" : "succeeded"}, ${at}, ${at}, ${live ? null : new Date(+at + 9_000)}, ${new Date()},
          ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: questionId })})`;
      const items = [...thoughts.map(text => ({ kind: "reasoning", text })), ...(live ? [] : [{ kind: "agentMessage", text: ANSWER }])];
      for (const [seq, payload] of items.entries()) await sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
        values (${companyId}, ${agentId}, ${runId}, ${seq + 1}, 'item.completed', ${at}, ${sql.json({ prpEvent: {
          schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId, emittedAt: at.toISOString(), itemId: `item-${seq}`, payload } })})`;
      if (!live) await sql`insert into issue_comments (company_id, issue_id, author_type, author_agent_id, created_by_run_id, body, created_at, updated_at)
        values (${companyId}, ${chat.id}, 'agent', ${agentId}, ${runId}, ${ANSWER}, ${new Date(+at + 9_000)}, ${new Date(+at + 9_000)})`;
    }
  } finally { await sql.end(); }
}

/** Opens a chat in a new tab and says which of the thoughts were drawn, in any frame since the tab was opened and in the end. */
async function drawnThoughts(context: BrowserContext, url: string) {
  const tab = await context.newPage();
  try {
    await tab.addInitScript(thoughts => {
      const drawn: string[] = (window as unknown as { __drawn: string[] }).__drawn = [];
      const look = () => {
        const text = document.body?.innerText ?? "";
        for (const thought of thoughts) if (text.includes(thought) && !drawn.includes(thought)) drawn.push(thought);
        requestAnimationFrame(look);
      };
      requestAnimationFrame(look);
    }, [THOUGHT, ...WORKING]);
    await tab.goto(url);
    await expect(tab.getByText(ANSWER, { exact: true })).toBeVisible({ timeout: 45_000 });
    await expect(tab.getByText(WORKING[1]!, { exact: true }).first()).toBeVisible({ timeout: 45_000 });
    await tab.waitForTimeout(1_500); // What is drawn first and folded after would be seen in the frames before.
    const settled = await tab.locator("body").innerText();
    return {
      everDrawn: (await tab.evaluate(() => (window as unknown as { __drawn: string[] }).__drawn)).sort(),
      drawn: [THOUGHT, ...WORKING].filter(thought => settled.includes(thought)).sort(),
    };
  } finally { await tab.close(); }
}

/** Opens the composer's settings on the page already showing a chat. */
async function showReasoning(page: Page) {
  await page.getByRole("button", { name: "Select model and effort" }).click();
  return page.locator('select[aria-label="Show reasoning"]');
}

test("a person's Show reasoning choice holds per agent across reloads, restarts, browsers, addresses, installs and sign-ins", async ({ browser }, info) => {
  const owner = await browserAt(browser, info);
  const page = await owner.newPage();
  const contexts: BrowserContext[] = [owner];
  const chat = (agentId: string) => `/${company.issuePrefix}/chats/${agentId}`;
  const openChat = async (tab: Page, agentId: string) => {
    await tab.goto(chat(agentId));
    return showReasoning(tab);
  };

  await signUp(page, OWNER);
  const invite = output.match(/http:\/\/\S+\/invite\/pcp_bootstrap_\w+/g)?.at(-1);
  if (!invite) throw new Error("The server printed no bootstrap invite");
  await acceptInvitation(page, invite);
  await expect.poll(async () => (await api<{ bootstrapStatus: string }>(page, "/api/health")).bootstrapStatus).toBe("ready");
  await api(page, "/api/instance/settings/experimental", "PATCH", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true });
  const company = await api<{ id: string; issuePrefix: string }>(page, "/api/companies", "POST", { name: "Reasoning journey" });
  const agent = (name: string, companyId = company.id) => api<{ id: string }>(page, `/api/companies/${companyId}/agents`, "POST", {
    name, role: "general", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  });
  const [first, second, earlier, newer, failing, racing, original, replacement] = [
    await agent("First"), await agent("Second"), await agent("Earlier"), await agent("Newer"), await agent("Failing"), await agent("Racing"),
    await agent("Original"), await agent("Replacement"),
  ];
  const savedChoice = async (agentId: string) => (await api<{ reasoningDisplay?: Record<string, string> }>(page, "/api/workspace-preferences/me")).reasoningDisplay?.[agentId];
  const earlierKey = (agentId: string) => `paperclip.reasoning-display.${userId}.${agentId}`;
  const isSave = (request: { url(): string; method(): string }) => request.url().endsWith("/workspace-preferences/me") && request.method() === "PUT";
  const saveError = page.getByRole("alert").filter({ hasText: "Couldn’t save Show reasoning" });
  const userId = (await api<{ user: { id: string } }>(page, "/api/auth/get-session")).user.id;

  try {
    await test.step("set Folded for the first agent", async () => {
      const select = await openChat(page, first.id);
      await expect(select).toBeEnabled();
      // A build that keeps the choice only in this browser sends no request: the wait ends at its deadline.
      const saved = page.waitForResponse(r => r.url().endsWith("/workspace-preferences/me") && r.request().method() === "PUT", { timeout: 10_000 }).catch(() => null);
      await select.selectOption("folded");
      await expect(select).toHaveValue("folded");
      await saved;
    });

    await test.step("(a) a reload", async () => {
      await page.reload();
      await soft(await showReasoning(page), "after a reload").toHaveValue("folded");
    });

    await test.step("(b) a server restart", async () => {
      await stopServer();
      await startServer();
      await page.reload();
      await soft(await showReasoning(page), "after a server restart").toHaveValue("folded");
    });

    let secondTab: Page | undefined;
    await test.step("(c) a second browser", async () => {
      const other = await browserAt(browser, info);
      contexts.push(other);
      const tab = secondTab = await other.newPage();
      await signIn(tab);
      await soft(await openChat(tab, first.id), "in a second browser").toHaveValue("folded");
    });

    await test.step("(d) a second address", async () => {
      const local = await browserAt(browser, info, "localhost");
      contexts.push(local);
      const tab = await local.newPage();
      await signIn(tab);
      await soft(await openChat(tab, first.id), "at localhost after choosing at 127.0.0.1").toHaveValue("folded");
    });

    await test.step("(e) the first load of a new build", async () => {
      // The browser-data guard treats a browser with no recorded owner as an install's first load.
      await page.evaluate(key => localStorage.removeItem(key), OWNER_KEY);
      await page.reload();
      await expect.poll(() => page.evaluate(key => localStorage.getItem(key), OWNER_KEY)).toBe(userId);
      await soft(await openChat(page, first.id), "after an install's first load").toHaveValue("folded");
    });

    await test.step("a choice an earlier build kept in this browser is imported once", async () => {
      const key = `paperclip.reasoning-display.${userId}.${earlier.id}`;
      await page.evaluate(([choice, owner]) => {
        localStorage.setItem(choice, "folded");
        localStorage.removeItem(owner);
      }, [key, OWNER_KEY]);
      await page.reload();
      await expect.poll(() => page.evaluate(owner => localStorage.getItem(owner), OWNER_KEY)).toBe(userId);
      await soft(await openChat(page, earlier.id), "the earlier build's choice").toHaveValue("folded");
      await soft.poll(async () => (await api<{ reasoningDisplay?: Record<string, string> }>(page, "/api/workspace-preferences/me")).reasoningDisplay?.[earlier.id]).toBe("folded");
      await soft.poll(() => page.evaluate(choice => localStorage.getItem(choice), key)).toBeNull();
    });

    await test.step("an earlier build's choice in another browser does not replace a newer one", async () => {
      // The second browser read the preference before the choice below, and holds an earlier build's Inline.
      const tab = secondTab!;
      const key = `paperclip.reasoning-display.${userId}.${newer.id}`;
      await tab.evaluate(choice => localStorage.setItem(choice, "inline"), key);
      await tab.keyboard.press("Escape");
      await (await openChat(page, newer.id)).selectOption("folded");
      await soft.poll(async () => (await api<{ reasoningDisplay?: Record<string, string> }>(page, "/api/workspace-preferences/me")).reasoningDisplay?.[newer.id], "the first browser's choice").toBe("folded");
      // Opened inside the page, without a reload, the chat starts from the page's earlier read and imports.
      const imported = tab.waitForResponse(r => r.url().endsWith("/workspace-preferences/me") && r.request().method() === "PUT", { timeout: 15_000 }).catch(() => null);
      await tab.evaluate(path => { history.pushState({}, "", path); dispatchEvent(new PopStateEvent("popstate")); }, chat(newer.id));
      await imported;
      await soft(await showReasoning(tab), "the other browser after its import").toHaveValue("folded");
      soft((await api<{ reasoningDisplay?: Record<string, string> }>(page, "/api/workspace-preferences/me")).reasoningDisplay?.[newer.id], "the saved choice after the other browser's import").toBe("folded");
      await soft.poll(() => tab.evaluate(choice => localStorage.getItem(choice), key), "the other browser's earlier key").toBeNull();
      await page.reload();
      await soft(await showReasoning(page), "the browser that chose, after the other one opened the chat").toHaveValue("folded");
    });

    await test.step("a browser that already read the saved choice drops an earlier build's key", async () => {
      const tab = secondTab!;
      await tab.evaluate(key => localStorage.setItem(key, "inline"), earlierKey(first.id));
      await tab.keyboard.press("Escape");
      await tab.evaluate(path => { history.pushState({}, "", path); dispatchEvent(new PopStateEvent("popstate")); }, chat(first.id));
      await soft(await showReasoning(tab), "the second browser with an earlier key for a saved choice").toHaveValue("folded");
      await soft.poll(() => tab.evaluate(key => localStorage.getItem(key), earlierKey(first.id)), "the earlier key next to a saved choice").toBeNull();
      soft(await savedChoice(first.id), "the saved choice next to an earlier key").toBe("folded");
    });

    await test.step("two saves that fail leave the saved choice showing", async () => {
      const select = await openChat(page, first.id);
      await soft(select, "the row before two failed saves").toHaveValue("folded");
      let failed = 0;
      const countFailure = (request: { url(): string; method(): string }) => { if (isSave(request)) failed += 1; };
      page.on("requestfailed", countFailure);
      // The first save waits for this release, so the second choice is made while both saves are outstanding.
      let release = () => {};
      const released = new Promise<void>(resolve => { release = resolve; });
      const sent: string[] = [];
      await page.route("**/workspace-preferences/me", async route => {
        if (route.request().method() !== "PUT") return route.fallback();
        sent.push(route.request().postDataJSON()?.reasoningDisplay?.display);
        if (sent.length === 1) await released;
        await route.abort();
      });
      try {
        await select.selectOption("inline");
        await expect.poll(() => sent, { message: "the first save, held" }).toEqual(["inline"]);
        await select.selectOption("folded");
        await expect(select, "the second choice, made while the first save is held").toHaveValue("folded");
        // Saves run one at a time: the second waits behind the held first, so both are outstanding.
        expect(sent, "the saves sent while the first is held").toEqual(["inline"]);
      } finally {
        release();
      }
      await soft.poll(() => failed, { message: "the failed saves", timeout: 15_000 }).toBe(2);
      soft(sent, "the two saves, in the order chosen").toEqual(["inline", "folded"]);
      soft(await savedChoice(first.id), "the saved choice after two failed saves").toBe("folded");
      await page.unroute("**/workspace-preferences/me");
      page.off("requestfailed", countFailure);
      await soft(saveError, "the error after two failed saves").toBeVisible();
      await soft(select, "the row after two failed saves").toHaveValue("folded");
      await select.selectOption("inline");
      await soft.poll(() => savedChoice(first.id), "a save after the failures").toBe("inline");
      await select.selectOption("folded");
      await soft.poll(() => savedChoice(first.id), "the next save").toBe("folded");
    });

    await test.step("an import that fails keeps the earlier key and shows no error, and the next load imports it", async () => {
      await page.evaluate(key => localStorage.setItem(key, "folded"), earlierKey(failing.id));
      await page.route("**/workspace-preferences/me", route => route.request().method() === "PUT" ? route.abort() : route.fallback());
      const failedImport = page.waitForEvent("requestfailed", { predicate: isSave, timeout: 15_000 }).catch(() => null);
      const select = await openChat(page, failing.id);
      await failedImport;
      await page.unroute("**/workspace-preferences/me");
      await soft(select, "the row after a failed import").toHaveValue("inline");
      await soft(saveError, "the error after a failed import").toBeHidden();
      soft(await page.evaluate(key => localStorage.getItem(key), earlierKey(failing.id)), "the earlier key after a failed import").toBe("folded");
      await page.reload();
      await soft(await showReasoning(page), "the row after the next load's import").toHaveValue("folded");
      await soft.poll(() => savedChoice(failing.id), "the saved choice after the next load's import").toBe("folded");
      await soft.poll(() => page.evaluate(key => localStorage.getItem(key), earlierKey(failing.id)), "the earlier key after the next load's import").toBeNull();
    });

    await test.step("a choice made while an import is on its way wins", async () => {
      await page.evaluate(key => localStorage.setItem(key, "folded"), earlierKey(racing.id));
      // The import waits for this release, so the choice below is made while the import is held.
      let release = () => {};
      const released = new Promise<void>(resolve => { release = resolve; });
      let held: unknown;
      await page.route("**/workspace-preferences/me", async route => {
        if (route.request().method() !== "PUT" || held) return route.fallback();
        held = route.request().postDataJSON();
        await released;
        await route.fallback();
      });
      const select = page.locator('select[aria-label="Show reasoning"]');
      try {
        await openChat(page, racing.id);
        await expect.poll(() => held, "the import on its way").toEqual({ reasoningDisplay: { agentId: racing.id, display: "folded", onlyIfUnset: true } });
        await select.selectOption("inline");
        await expect(select, "the choice made while the import is held").toHaveValue("inline");
        expect(await savedChoice(racing.id), "the saved choice while the import is held").toBeUndefined();
      } finally {
        release();
      }
      await soft.poll(() => savedChoice(racing.id), "the saved choice after an edit during the import").toBe("inline");
      await soft(select, "the row after an edit during the import").toHaveValue("inline");
      await page.unroute("**/workspace-preferences/me");
      await page.reload();
      await soft(await showReasoning(page), "the row after a reload, after an edit during the import").toHaveValue("inline");
    });

    await test.step("a failed save's error stays with its agent when the task's assignee changes", async () => {
      const task = await api<{ identifier: string }>(page, `/api/companies/${company.id}/issues`, "POST", {
        title: "Show reasoning across assignees", status: "backlog", assigneeAgentId: original.id,
      });
      await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
      const select = await showReasoning(page);
      await expect(select).toHaveValue("inline");
      await page.route("**/workspace-preferences/me", route => route.request().method() === "PUT" ? route.abort() : route.fallback());
      const failedSave = page.waitForEvent("requestfailed", { predicate: isSave, timeout: 15_000 });
      await select.selectOption("folded");
      await failedSave;
      await page.unroute("**/workspace-preferences/me");
      await expect(saveError, "the error under the agent whose save failed").toBeVisible();
      // The task chat keeps its composer, and its settings, while the person picks another assignee.
      const assign = async (name: string) => {
        await page.getByRole("button", { name: "Choose assignee" }).click();
        await page.getByRole("listbox", { name: "Assignees" }).getByRole("option", { name }).click();
        const row = await showReasoning(page);
        await expect(page.getByRole("button", { name: "Choose assignee" })).toContainText(name);
        return row;
      };
      await soft(await assign("Replacement"), "the new assignee's row after the other agent's failed save").toHaveValue("inline");
      await soft(saveError, "the other agent's error under the new assignee").toBeHidden();
      await soft(await assign("Original"), "the row of the agent whose save failed, shown again").toHaveValue("inline");
      await soft(saveError, "the error when the agent whose save failed is shown again").toBeVisible();
      soft(await savedChoice(replacement.id), "the new assignee's saved choice").toBeUndefined();
    });

    await test.step("(f) a sign-out and sign-in", async () => {
      await page.goto("/instance/settings/general");
      await page.getByRole("button", { name: "Sign out", exact: true }).click();
      await expect(page).toHaveURL(/\/auth/);
      await signIn(page);
      await soft(await openChat(page, first.id), "after signing in again").toHaveValue("folded");
    });

    await test.step("the second agent stays Inline", async () => {
      await expect(await openChat(page, second.id)).toHaveValue("inline");
    });

    await test.step("an operator's default folds the thoughts of a person who has not chosen, from the first frame", async () => {
      const newest = [WORKING[1]!], all = [THOUGHT, ...WORKING].sort();
      const operator = { PAPERCLIP_SETTING_DEFAULTS: JSON.stringify({ reasoningDisplayDefault: "folded" }) };
      await stopServer();
      await startServer(operator);
      for (const { id } of [second, racing]) await seedReplies(company.id, id, await api(page, `/api/companies/${company.id}/chats/${id}`, "POST", {}));
      soft(await drawnThoughts(owner, chat(second.id)), "no choice, operator default Folded: only the newest thought of the running reply").toEqual({ everDrawn: newest, drawn: newest });
      soft(await drawnThoughts(owner, chat(racing.id)), "Inline chosen, operator default Folded: every thought").toEqual({ everDrawn: all, drawn: all });
      soft(await savedChoice(second.id), "the default is not saved as a choice").toBeUndefined();
      await soft(await openChat(page, second.id), "the row of an agent without a choice, operator default Folded").toHaveValue("folded");
      // The operator's value is never written down: without it the app's own default is back.
      await stopServer();
      await startServer();
      await soft(await openChat(page, second.id), "the row of an agent without a choice, the operator's default taken away").toHaveValue("inline");
    });

    await test.step("the server's own default shows only where the person has not chosen", async () => {
      const general = "/api/instance/settings/general";
      await api(page, general, "PATCH", { reasoningDisplayDefault: "folded" });
      await soft(await openChat(page, second.id), "an agent without a choice, server default Folded").toHaveValue("folded");
      soft(await savedChoice(second.id), "the default is not saved as a choice").toBeUndefined();
      await soft(await openChat(page, racing.id), "an agent with Inline chosen, server default Folded").toHaveValue("inline");
      await api(page, general, "PATCH", { reasoningDisplayDefault: "inline" });
      await soft(await openChat(page, second.id), "an agent without a choice, server default Inline").toHaveValue("inline");
    });

    await test.step("an agent's id in upper case changes that agent's one entry", async () => {
      const [edited, imported] = [await agent("Edited"), await agent("Imported")];
      const save = (agentId: string, display: string, onlyIfUnset?: true) =>
        api(page, `/api/companies/${company.id}/workspace-preferences/me`, "PUT", { reasoningDisplay: { agentId, display, onlyIfUnset } });
      await save(edited.id, "folded");
      await save(edited.id.toUpperCase(), "inline");
      await save(imported.id, "folded");
      await save(imported.id.toUpperCase(), "inline", true);
      const entries = (choices: Record<string, string> | undefined, agentId: string) =>
        Object.entries(choices ?? {}).filter(([key]) => key.toLowerCase() === agentId.toLowerCase());
      const preference = await api<Preference>(page, "/api/workspace-preferences/me");
      const { boardBootstrap } = await api<{ boardBootstrap: { workspacePreference: Preference } }>(page, "/api/auth/get-session");
      for (const [label, choices] of [["GET", preference.reasoningDisplay], ["bootstrap", boardBootstrap.workspacePreference.reasoningDisplay]] as const) {
        soft(entries(choices, edited.id), `an edit in upper case: ${label}`).toEqual([[edited.id, "inline"]]);
        soft(entries(choices, imported.id), `an import in upper case after a saved choice: ${label}`).toEqual([[imported.id, "folded"]]);
      }
      await soft(await openChat(page, edited.id), "the row after an edit in upper case").toHaveValue("inline");
    });

    const member = await test.step("another account never sees it", async () => {
      const other = await browserAt(browser, info);
      contexts.push(other);
      const tab = await other.newPage();
      await signUp(tab, OTHER);
      const preference = await api<{ userId: string; reasoningDisplay?: Record<string, string> }>(tab, "/api/workspace-preferences/me");
      expect(preference.userId).not.toBe(userId);
      expect(preference.reasoningDisplay ?? {}).toEqual({});
      return tab;
    });

    await test.step("a scoped key and a suspended membership limit which choices the same person sees", async () => {
      const a = company.id;
      const { id: b } = await api<{ id: string }>(page, "/api/companies", "POST", { name: "Other workspace" });
      await agent("Primary", b);
      const shared = await agent("Shared", b);
      for (const id of [a, b]) await inviteToCompany(page, member, id, "operator");

      const read = "/api/workspace-preferences/me";
      const save = (id: string) => `/api/companies/${id}/workspace-preferences/me`;
      const choice = (agentId: string, display: string) => ({ reasoningDisplay: { agentId, display } });
      const sessionChoices = async (label: string, expected: Record<string, string>) => {
        const preference = await api<Preference>(member, read);
        const { boardBootstrap } = await api<{ boardBootstrap: { workspacePreference: Preference } }>(member, "/api/auth/get-session");
        soft(preference.reasoningDisplay, `${label}: GET`).toEqual(expected);
        soft(boardBootstrap.workspacePreference.reasoningDisplay, `${label}: bootstrap`).toEqual(expected);
      };
      await api(member, save(a), "PUT", choice(second.id, "inline"));
      await api(member, save(b), "PUT", choice(shared.id, "folded"));
      await sessionChoices("both memberships", { [second.id]: "inline", [shared.id]: "folded" });

      // Keep the throwaway key out of Playwright's network trace. Use it without the session cookie.
      const { origin } = new URL(member.url());
      const cookies = await member.context().cookies(origin);
      const created = await fetch(`${origin}/api/board-api-keys`, {
        method: "POST",
        headers: { Origin: origin, "Content-Type": "application/json", Cookie: cookies.map(c => `${c.name}=${c.value}`).join("; ") },
        body: JSON.stringify({ name: "One workspace", companyId: a }),
      });
      expect(created.status).toBe(201);
      const key = await created.json();
      expect(key.companyId).toBe(a);
      const headers = { Authorization: `Bearer ${key.token}`, "Content-Type": "application/json", Origin: origin };
      const scoped = await fetch(origin + read, { headers });
      expect(scoped.status).toBe(200);
      soft((await scoped.json()).reasoningDisplay, "scoped key: GET").toEqual({ [second.id]: "inline" });
      const saved = await fetch(origin + save(a), { method: "PUT", headers, body: JSON.stringify(choice(second.id, "folded")) });
      expect(saved.status).toBe(200);
      const onlyA = { [second.id]: "folded" };
      soft((await saved.json()).reasoningDisplay, "scoped key: PUT").toEqual(onlyA);

      const { members } = await api<{ members: { id: string; user: { email: string } | null }[] }>(page, `/api/companies/${b}/members`);
      const membership = members.find(row => row.user?.email === OTHER.email);
      if (!membership) throw new Error("Missing membership in the second company");
      const path = `/api/companies/${b}/members/${membership.id}`;
      await api(page, path, "PATCH", { status: "suspended" });
      await sessionChoices("suspended membership", onlyA);
      const updated = await api<Preference>(member, save(a), "PUT", { timeZone: "UTC" });
      soft(updated.reasoningDisplay, "suspended membership: PUT").toEqual(onlyA);
      await api(page, path, "PATCH", { status: "active" });
      await sessionChoices("restored membership", { ...onlyA, [shared.id]: "folded" });

      // A key restricted by channels or actions is refused every unrestricted company route, and this one's choices.
      const before = (await api<Preference>(member, read)).reasoningDisplay;
      expect(before, "the session's choices before the restricted keys").toEqual({ [second.id]: "folded", [shared.id]: "folded" });
      for (const [label, scopes] of [["actions", { actions: ["issues.read"] }], ["channels", { channels: ["general"] }]] as const) {
        const minted = await fetch(`${origin}/api/board-api-keys`, {
          method: "POST",
          headers: { Origin: origin, "Content-Type": "application/json", Cookie: cookies.map(c => `${c.name}=${c.value}`).join("; ") },
          body: JSON.stringify({ name: `Restricted by ${label}`, scopes }),
        });
        expect(minted.status).toBe(201);
        const restricted = await minted.json();
        expect(restricted.scopes).toEqual(scopes);
        const auth = { Authorization: `Bearer ${restricted.token}`, "Content-Type": "application/json", Origin: origin };
        const own = await fetch(origin + read, { headers: auth });
        expect(own.status).toBe(200);
        soft((await own.json()).reasoningDisplay, `key restricted by ${label}: GET`).toBeUndefined();
        const zone = await fetch(origin + save(a), { method: "PUT", headers: auth, body: JSON.stringify({ timeZone: "UTC" }) });
        expect(zone.status).toBe(200);
        soft((await zone.json()).reasoningDisplay, `key restricted by ${label}: time zone PUT`).toBeUndefined();
        const edit = await fetch(origin + save(a), { method: "PUT", headers: auth, body: JSON.stringify(choice(second.id, "inline")) });
        soft({ status: edit.status, code: (await edit.json()).code }, `key restricted by ${label}: choice PUT`).toEqual({ status: 403, code: "scope_denied" });
        soft((await api<Preference>(member, read)).reasoningDisplay, `key restricted by ${label}: the session's choices after`).toEqual(before);
      }
    });

    await test.step("a viewer's own session saves and reads back its own choice", async () => {
      const context = await browserAt(browser, info);
      contexts.push(context);
      const viewer = await context.newPage();
      await signUp(viewer, VIEWER);
      await inviteToCompany(page, viewer, company.id, "viewer");
      const { members } = await api<{ members: { membershipRole: string; status: string; user: { email: string } | null }[] }>(page, `/api/companies/${company.id}/members`);
      const membership = members.find(row => row.user?.email === VIEWER.email);
      expect({ role: membership?.membershipRole, status: membership?.status }, "the invited person's membership").toEqual({ role: "viewer", status: "active" });
      const saved = await api<Preference>(viewer, `/api/companies/${company.id}/workspace-preferences/me`, "PUT", { reasoningDisplay: { agentId: second.id, display: "folded" } });
      soft(saved.reasoningDisplay, "a viewer's own choice: PUT").toEqual({ [second.id]: "folded" });
      soft((await api<Preference>(viewer, "/api/workspace-preferences/me")).reasoningDisplay, "a viewer's own choice: GET").toEqual({ [second.id]: "folded" });
      const { boardBootstrap } = await api<{ boardBootstrap: { workspacePreference: Preference } }>(viewer, "/api/auth/get-session");
      soft(boardBootstrap.workspacePreference.reasoningDisplay, "a viewer's own choice: bootstrap").toEqual({ [second.id]: "folded" });
    });
  } finally {
    for (const context of contexts) await context.close();
  }
});
