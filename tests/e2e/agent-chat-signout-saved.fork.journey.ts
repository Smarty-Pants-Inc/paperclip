import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type BrowserContext, type Page } from "@playwright/test";

// The shared local_trusted server cannot exercise real browser sign-in. Use the
// same built UI and server launcher, but a private database and real sessions.
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "agent-chat-signout-"));
  const config = path.join(home, "config.json");
  const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
    },
  });
  const exited = once(server, "exit");
  return { origin, config, home, server, async stop() {
    server.kill("SIGTERM");
    await Promise.race([exited, new Promise<void>(resolve => setTimeout(resolve, 5000))]);
    if (server.exitCode === null) server.kill("SIGKILL");
    await exited;
    // The agent runs here; its run logs live under `home`, so the folder is kept, not removed.
  } };
}

function gate() {
  let open!: () => void;
  const pending = new Promise<void>(resolve => { open = resolve; });
  return { open, pending };
}

type Frame = { f: number; ms: number; url: string; title: string; chatMounted: boolean; exposed: string[]; text: string };

async function installFrameSampler(tab: Page, secrets: string[], log: Frame[]) {
  await tab.exposeBinding("__recordAgentChatFrame", (_source, row: Frame) => {
    log.push(row);
  });
  await tab.addInitScript(({ secrets: needles }: { secrets: string[] }) => {
    const started = performance.now();
    let frame = 0;
    function sample() {
      const text = (document.body?.innerText ?? "").replace(/\s+/g, " ");
      const fields = Array.from(document.querySelectorAll<HTMLInputElement | HTMLTextAreaElement | HTMLElement>(
        "input,textarea,[contenteditable='true']",
      )).map(el => ("value" in el ? String((el as HTMLInputElement).value ?? "") : el.textContent ?? "")).join(" ");
      const seen = `${text} ${fields}`;
      const row = {
        f: frame, ms: Math.round(performance.now() - started), url: location.pathname, title: document.title,
        // The agent chat page itself is on screen: its thread, or its own loading copy.
        chatMounted: location.pathname.includes("/chats/")
          && (document.querySelector('[data-testid="task-chat-history-content"]') !== null || text.includes("Loading conversation…")),
        exposed: needles.filter(needle => seen.includes(needle)), text: text.slice(0, 220),
      };
      try {
        (window as unknown as { __recordAgentChatFrame?: (value: Frame) => void }).__recordAgentChatFrame?.(row);
      } catch { /* page closing */ }
      frame += 1;
      requestAnimationFrame(sample);
    }
    requestAnimationFrame(sample);
  }, { secrets });
}

const afterPaint = (tab: Page) => tab.evaluate(() =>
  new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));

type StorageAudit = {
  textRecords: Array<{ storage: string; key: string }>;
  userKeys: string[];
  queryKinds: string[];
  active: string | null;
};

async function storageAudit(tab: Page, args: { userId: string; text: string; chatId: string; identifier?: string | null }): Promise<StorageAudit> {
  return tab.evaluate(({ userId, text, chatId, identifier }) => {
    const textRecords: Array<{ storage: string; key: string }> = [];
    for (const [storageName, storage] of [["localStorage", localStorage], ["sessionStorage", sessionStorage]] as const) {
      for (let index = 0; index < storage.length; index += 1) {
        const key = storage.key(index);
        if (!key) continue;
        if ((storage.getItem(key) ?? "").includes(text)) textRecords.push({ storage: storageName, key });
      }
    }
    const prefix = `paperclip:query-cache:v1:${encodeURIComponent(userId)}:`;
    const userKeys: string[] = [];
    const kinds = new Set<string>();
    for (let index = 0; index < localStorage.length; index += 1) {
      const key = localStorage.key(index);
      if (!key?.startsWith(prefix)) continue;
      userKeys.push(key);
      try {
        const entry = JSON.parse(localStorage.getItem(key) ?? "null");
        for (const query of entry?.state?.queries ?? []) {
          const queryKey = query?.queryKey;
          if (!Array.isArray(queryKey)) continue;
          const raw = JSON.stringify(query?.state?.data ?? null);
          const ref = queryKey[2];
          const matches = ref === chatId || (identifier ? ref === identifier : false) || raw.includes(chatId);
          if (queryKey[0] === "agent-chats") kinds.add("chat-list");
          if (queryKey[0] === "agent-chat") kinds.add("chat-detail");
          if (queryKey[0] === "issues" && queryKey[1] === "comments" && matches) kinds.add("recent-comments");
          if (queryKey[0] === "issues" && queryKey[1] === "detail" && matches) kinds.add("issue-detail");
        }
      } catch { /* unreadable record */ }
    }
    return {
      textRecords, userKeys, queryKinds: [...kinds].sort(),
      active: localStorage.getItem("paperclip:query-cache:v1:active"),
    };
  }, args);
}

/**
 * An agent-only chat, as a person's agent opens it: the member assigns the agent a task, and the
 * agent's own run posts its digest into the member's chat through the API. Returns the digest's title.
 */
async function agentDigest(request: APIRequestContext, origin: string, scope: string, agentId: string, chatId: string): Promise<string> {
  const title = "Morning PR digest";
  const task = await request.post(`${origin}/api/${scope}/issues`, {
    headers: { Origin: origin },
    data: { title: "Daily review", description: "proactive-digest-fixture", status: "todo", priority: "medium", assigneeAgentId: agentId },
  });
  expect(task.ok(), `digest task: ${task.status()}`).toBe(true);
  await expect.poll(async () => {
    const listed = await (await request.get(`${origin}/api/issues/${chatId}/comments?order=asc`)).json();
    const comments: { authorAgentId?: string | null; body: string }[] = Array.isArray(listed) ? listed : listed.comments ?? [];
    return comments.length > 0 && comments.every(comment => comment.authorAgentId) && comments.some(comment => comment.body.includes(title));
  }, { timeout: 60_000 }).toBe(true);
  return title;
}

test.setTimeout(300_000);
test.use({ screenshot: "off", video: "off", trace: "off" });

test("agent-only saved chat clears and never shows saved text after server-side sign-out", async ({ browser }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const headers = { Origin: origin };
  const post = async (request: APIRequestContext, route: string, data: object) => {
    const response = await request.post(`${origin}/api/${route}`, { headers, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  };
  const signUp = async (request: APIRequestContext, name: string) => {
    const email = `${randomUUID()}@example.invalid`;
    const password = randomUUID();
    await post(request, "auth/sign-up/email", { name, email, password });
    return { email, password };
  };
  const accept = (request: APIRequestContext, url: string) =>
    post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  let contexts: BrowserContext[] = [];
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    const ownerContext = await browser.newContext({ serviceWorkers: "block" });
    contexts.push(ownerContext);
    const ownerPage = await ownerContext.newPage();
    await signUp(ownerPage.request, "Company owner");
    const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await accept(ownerPage.request, invite);
    const company = await post(ownerPage.request, "companies", { name: "Signed out chat" });
    const scope = `companies/${company.id}`;
    const createAgent = (name: string, request: APIRequestContext) => post(request, `${scope}/agents`, {
      name, adapterType: "process",
      adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/agent-chat.mjs")], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    await createAgent("Owner primary", ownerPage.request);
    const agent = await createAgent("Agent-only", ownerPage.request);
    const join = await post(ownerPage.request, `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });

    const memberContext = await browser.newContext({ serviceWorkers: "block" });
    contexts.push(memberContext);
    const memberPage = await memberContext.newPage();
    await signUp(memberPage.request, "User A");
    await accept(memberPage.request, join.inviteUrl);
    const chat = await post(memberPage.request, `${scope}/chats/${agent.id}`, {});
    const text = await agentDigest(memberPage.request, origin, scope, agent.id, chat.id);
    const session = await (await memberPage.request.get(`${origin}/api/auth/get-session`)).json();
    const userId = session.user.id as string;
    const url = `${origin}/${company.issuePrefix}/chats/${agent.id}`;

    const listRead = memberPage.waitForResponse(response =>
      new URL(response.url()).pathname === `/api/companies/${company.id}/chats` && response.request().method() === "GET");
    await memberPage.goto(url);
    await expect(memberPage.getByText(text, { exact: true }).first()).toBeVisible();
    expect((await listRead).status()).toBe(200);
    await afterPaint(memberPage);
    await memberPage.goto(`${origin}/favicon.svg`); // pagehide flushes the saved cache.
    await expect.poll(async () => (await storageAudit(memberPage, { userId, text, chatId: chat.id, identifier: chat.identifier })).textRecords.length).toBeGreaterThan(0);
    const storageState = await memberContext.storageState();
    await memberPage.close();

    // End A's login on the server, keeping the browser's cookie and saved records.
    const cookieHeader = (await memberContext.cookies()).map(cookie => `${cookie.name}=${cookie.value}`).join("; ");
    const signOutContext = await browser.newContext({ serviceWorkers: "block" });
    const signedOut = await signOutContext.request.post(`${origin}/api/auth/sign-out`, {
      headers: { Origin: origin, Cookie: cookieHeader }, data: {}, timeout: 20_000,
    });
    expect(signedOut.ok()).toBe(true);
    await signOutContext.close();

    const tabContext = await browser.newContext({ storageState, serviceWorkers: "block" });
    contexts.push(tabContext);
    const tab = await tabContext.newPage();
    const frames: Frame[] = [];
    const identityGate = gate();
    const restGate = gate();
    let identitySeen = false;
    await tab.route("**/api/**", async route => {
      const pathname = new URL(route.request().url()).pathname;
      if (pathname === "/api/health") return route.continue();
      if (pathname === "/api/auth/get-session") {
        identitySeen = true;
        await identityGate.pending;
        return route.continue();
      }
      await restGate.pending;
      return route.continue();
    });
    await installFrameSampler(tab, [text], frames);
    try {
      await tab.goto(url, { waitUntil: "commit" });
      await expect.poll(() => identitySeen, { timeout: 30_000 }).toBe(true);
      await expect.poll(() => frames.filter(frame => frame.chatMounted).length, { timeout: 30_000 }).toBeGreaterThan(60);
      const held = frames.map(frame => ({ ...frame, exposed: [...frame.exposed] }));
      const heldExposed = held.filter(frame => frame.exposed.length > 0);
      console.log("agent-chat-signout-saved", JSON.stringify({
        utc: new Date().toISOString(), scenario: "signed-out-reopen-held",
        buildMeta: await tab.evaluate(() => document.querySelector('meta[name="paperclip-build-commit"]')?.getAttribute("content") ?? null),
        heldFrames: held.length, chatMountedHeldFrames: held.filter(frame => frame.chatMounted).length, exposedHeldFrames: heldExposed.length,
        firstExposed: heldExposed[0] ?? null,
        storageBeforeAnswer: await storageAudit(tab, { userId, text, chatId: chat.id, identifier: chat.identifier }),
      }));
      expect.soft(heldExposed.length, "signed-out reopen: saved text shown before identity answer").toBe(0);

      const answerPromise = tab.waitForResponse(response => new URL(response.url()).pathname === "/api/auth/get-session", { timeout: 30_000 });
      identityGate.open();
      const answer = await answerPromise;
      expect([401, 200]).toContain(answer.status());
      await afterPaint(tab);

      // The signed-out answer must clear the person's saved chat list, detail
      // and recent-comment records, not merely hide them.
      await expect.configure({ soft: true }).poll(async () => {
        const audit = await storageAudit(tab, { userId, text, chatId: chat.id, identifier: chat.identifier });
        return { userKeyCount: audit.userKeys.length, textRecordCount: audit.textRecords.length };
      }, { timeout: 8_000, message: "saved records cleared after signed-out identity answer" }).toEqual({ userKeyCount: 0, textRecordCount: 0 });
      const afterAnswerAudit = await storageAudit(tab, { userId, text, chatId: chat.id, identifier: chat.identifier });
      console.log("agent-chat-signout-saved", JSON.stringify({
        utc: new Date().toISOString(), scenario: "signed-out-reopen-answer",
        identityStatus: answer.status(), afterAnswerAudit,
      }));
      expect.soft(afterAnswerAudit.userKeys, "saved query records for the person remain").toEqual([]);
      expect.soft(afterAnswerAudit.textRecords, "saved conversation text remains in browser storage").toEqual([]);

      restGate.open();
      await expect(tab.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 20_000 });
      await afterPaint(tab);
      const all = frames.map(frame => ({ ...frame, exposed: [...frame.exposed] }));
      const exposedAny = all.filter(frame => frame.exposed.length > 0);
      console.log("agent-chat-signout-saved", JSON.stringify({
        utc: new Date().toISOString(), scenario: "signed-out-reopen-final",
        allFrames: all.length, exposedFrames: exposedAny.length, firstExposed: exposedAny[0] ?? null,
        finalPath: new URL(tab.url()).pathname,
      }));
      expect.soft(exposedAny.length, "saved text shown in a frame of the signed-out reopen").toBe(0);
    } finally {
      identityGate.open();
      restGate.open();
    }

    // Another person signs in on this browser while A's records are still saved, and the session answers
    // before every other read: A's chat shows in no frame, and A's records go.
    const otherContext = await browser.newContext({ storageState, serviceWorkers: "block" });
    contexts.push(otherContext);
    await otherContext.clearCookies();
    await signUp(otherContext.request, "User B");
    const other = await otherContext.newPage();
    const otherFrames: Frame[] = [];
    const otherRest = gate();
    await other.route("**/api/**", async route => {
      const pathname = new URL(route.request().url()).pathname;
      if (pathname !== "/api/health" && pathname !== "/api/auth/get-session") await otherRest.pending;
      return route.continue();
    });
    await installFrameSampler(other, [text], otherFrames);
    try {
      const answer = other.waitForResponse(response => new URL(response.url()).pathname === "/api/auth/get-session", { timeout: 30_000 });
      await other.goto(url, { waitUntil: "commit" });
      const answered = await answer;
      expect(answered.status()).toBe(200);
      expect((await answered.json()).user.id).not.toBe(userId);
      await expect.configure({ soft: true }).poll(async () => {
        const audit = await storageAudit(other, { userId, text, chatId: chat.id, identifier: chat.identifier });
        return { userKeyCount: audit.userKeys.length, textRecordCount: audit.textRecords.length };
      }, { timeout: 8_000, message: "the first person's records cleared by another person's session" }).toEqual({ userKeyCount: 0, textRecordCount: 0 });
      await expect.poll(() => otherFrames.length, { timeout: 30_000 }).toBeGreaterThan(60);
      const shown = otherFrames.filter(frame => frame.exposed.length > 0).length;
      console.log("agent-chat-signout-saved", JSON.stringify({
        utc: new Date().toISOString(), scenario: "other-person-session-first", frames: otherFrames.length, exposedFrames: shown,
      }));
      expect.soft(shown, "the first person's saved text shown to another person").toBe(0);
      expect(otherFrames.filter(frame => frame.title.includes(agent.name)), "previous agent in the next person's title").toEqual([]);
    } finally {
      otherRest.open();
    }

    // The chat's own first read is refused with 403 while the identity read is still pending. The server answers
    // a lost membership with 404 (saved-chat-signin covers it), so this one answer is made here.
    const refusedContext = await browser.newContext({ storageState, serviceWorkers: "block" });
    contexts.push(refusedContext);
    const refused = await refusedContext.newPage();
    const refusedFrames: Frame[] = [];
    const refusedRest = gate();
    let refusals = 0;
    await refused.route("**/api/**", async route => {
      const pathname = new URL(route.request().url()).pathname;
      if (pathname === `/api/companies/by-prefix/${company.issuePrefix}/chats/${agent.id}/bootstrap`) {
        refusals += 1;
        return route.fulfill({ status: 403, json: { error: "Forbidden" } });
      }
      if (pathname !== "/api/health") await refusedRest.pending;
      return route.continue();
    });
    await installFrameSampler(refused, [text], refusedFrames);
    try {
      await refused.goto(url, { waitUntil: "commit" });
      await expect.poll(() => refusals, { timeout: 30_000 }).toBeGreaterThan(0);
      await expect.configure({ soft: true }).poll(async () => {
        const audit = await storageAudit(refused, { userId, text, chatId: chat.id, identifier: chat.identifier });
        return { userKeyCount: audit.userKeys.length, textRecordCount: audit.textRecords.length };
      }, { timeout: 8_000, message: "saved records cleared by a 403 on the chat's own read" }).toEqual({ userKeyCount: 0, textRecordCount: 0 });
      await expect.poll(() => refusedFrames.length, { timeout: 30_000 }).toBeGreaterThan(60);
      const shown = refusedFrames.filter(frame => frame.exposed.length > 0).length;
      console.log("agent-chat-signout-saved", JSON.stringify({
        utc: new Date().toISOString(), scenario: "chat-read-403-first", frames: refusedFrames.length, exposedFrames: shown,
      }));
      expect.soft(shown, "saved text shown before or after a 403 on the chat's own read").toBe(0);
    } finally {
      refusedRest.open();
    }
  } finally {
    for (const context of contexts) await context.close().catch(() => {});
    await stop();
  }
});

test("confirmed owner sees the saved agent-only chat while other reads are held and keeps its records", async ({ browser }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const headers = { Origin: origin };
  const post = async (request: APIRequestContext, route: string, data: object) => {
    const response = await request.post(`${origin}/api/${route}`, { headers, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  };
  const signUp = async (request: APIRequestContext, name: string) => {
    const email = `${randomUUID()}@example.invalid`;
    const password = randomUUID();
    await post(request, "auth/sign-up/email", { name, email, password });
    return { email, password };
  };
  const accept = (request: APIRequestContext, url: string) =>
    post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  let contexts: BrowserContext[] = [];
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    const ownerContext = await browser.newContext({ serviceWorkers: "block" });
    contexts.push(ownerContext);
    const ownerPage = await ownerContext.newPage();
    await signUp(ownerPage.request, "Company owner");
    const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await accept(ownerPage.request, invite);
    const company = await post(ownerPage.request, "companies", { name: "Confirmed owner chat" });
    const scope = `companies/${company.id}`;
    const createAgent = (name: string, request: APIRequestContext) => post(request, `${scope}/agents`, {
      name, adapterType: "process",
      adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/agent-chat.mjs")], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    await createAgent("Owner primary", ownerPage.request);
    const agent = await createAgent("Agent-only", ownerPage.request);
    const join = await post(ownerPage.request, `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });

    const memberContext = await browser.newContext({ serviceWorkers: "block" });
    const memberPage = await memberContext.newPage();
    await signUp(memberPage.request, "User A");
    await accept(memberPage.request, join.inviteUrl);
    const chat = await post(memberPage.request, `${scope}/chats/${agent.id}`, {});
    const text = await agentDigest(memberPage.request, origin, scope, agent.id, chat.id);
    const session = await (await memberPage.request.get(`${origin}/api/auth/get-session`)).json();
    const userId = session.user.id as string;
    const url = `${origin}/${company.issuePrefix}/chats/${agent.id}`;

    const listRead = memberPage.waitForResponse(response =>
      new URL(response.url()).pathname === `/api/companies/${company.id}/chats` && response.request().method() === "GET");
    await memberPage.goto(url);
    await expect(memberPage.getByText(text, { exact: true }).first()).toBeVisible();
    expect((await listRead).status()).toBe(200);
    await afterPaint(memberPage);
    await memberPage.goto(`${origin}/favicon.svg`);
    await expect.poll(async () => (await storageAudit(memberPage, { userId, text, chatId: chat.id, identifier: chat.identifier })).textRecords.length).toBeGreaterThan(0);
    const storageState = await memberContext.storageState();
    await memberContext.close();

    const tabContext = await browser.newContext({ storageState, serviceWorkers: "block" });
    contexts.push(tabContext);
    const tab = await tabContext.newPage();
    const frames: Frame[] = [];
    const identityGate = gate();
    const restGate = gate();
    let identitySeen = false;
    await tab.route("**/api/**", async route => {
      const pathname = new URL(route.request().url()).pathname;
      if (pathname === "/api/health") return route.continue();
      if (pathname === "/api/auth/get-session") {
        identitySeen = true;
        await identityGate.pending;
        return route.continue();
      }
      await restGate.pending;
      return route.continue();
    });
    await installFrameSampler(tab, [text], frames);
    try {
      await tab.goto(url, { waitUntil: "commit" });
      await expect.poll(() => identitySeen, { timeout: 30_000 }).toBe(true);
      await expect(tab.getByTestId("task-chat-history-loading")).toBeVisible();
      await expect(tab).toHaveTitle("Paperclip");
      expect(frames.filter(frame => frame.title.includes(agent.name)), "agent named before identity confirmation").toEqual([]);
      const answerPromise = tab.waitForResponse(response => new URL(response.url()).pathname === "/api/auth/get-session", { timeout: 30_000 });
      identityGate.open();
      const answer = await answerPromise;
      expect(answer.status()).toBe(200);
      await expect(tab.getByText(text, { exact: true }).first()).toBeVisible({ timeout: 25_000 });
      const title = `${agent.name} • Chat • All chats • ${company.name} • Paperclip`;
      await expect(tab).toHaveTitle(title);
      await afterPaint(tab);
      const audit = await storageAudit(tab, { userId, text, chatId: chat.id, identifier: chat.identifier });
      console.log("agent-chat-signout-saved", JSON.stringify({
        utc: new Date().toISOString(), scenario: "confirmed-owner-held",
        identityStatus: answer.status(), audit, frames: frames.length,
        exposedFrames: frames.filter(frame => frame.exposed.length > 0).length,
      }));
      expect(audit.textRecords.length, "owner saved conversation records stay").toBeGreaterThan(0);
      expect(audit.userKeys.length, "owner query cache records stay").toBeGreaterThan(0);
      expect(audit.queryKinds, "saved chat list, detail and recent comments stay").toEqual(expect.arrayContaining(["chat-list", "chat-detail", "recent-comments"]));
      expect(audit.active).toBe(userId);
      const bootstrap = `/api/companies/by-prefix/${company.issuePrefix}/chats/${agent.id}/bootstrap`;
      const refreshed = tab.waitForResponse(response => new URL(response.url()).pathname === bootstrap);
      restGate.open();
      expect((await refreshed).status()).toBe(200);
      await afterPaint(tab);
      await expect(tab).toHaveTitle(title);
    } finally {
      identityGate.open();
      restGate.open();
    }
  } finally {
    for (const context of contexts) await context.close().catch(() => {});
    await stop();
  }
});

test("explicit sign-out removes the agent-only saved chat records from browser storage", async ({ browser }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const headers = { Origin: origin };
  const post = async (request: APIRequestContext, route: string, data: object) => {
    const response = await request.post(`${origin}/api/${route}`, { headers, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  };
  const signUp = async (request: APIRequestContext, name: string) => {
    const email = `${randomUUID()}@example.invalid`;
    const password = randomUUID();
    await post(request, "auth/sign-up/email", { name, email, password });
    return { email, password };
  };
  const accept = (request: APIRequestContext, url: string) =>
    post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  let contexts: BrowserContext[] = [];
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    const ownerContext = await browser.newContext({ serviceWorkers: "block" });
    contexts.push(ownerContext);
    const ownerPage = await ownerContext.newPage();
    await signUp(ownerPage.request, "Company owner");
    const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await accept(ownerPage.request, invite);
    const company = await post(ownerPage.request, "companies", { name: "Explicit sign-out chat" });
    const scope = `companies/${company.id}`;
    const createAgent = (name: string, request: APIRequestContext) => post(request, `${scope}/agents`, {
      name, adapterType: "process",
      adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/agent-chat.mjs")], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    await createAgent("Owner primary", ownerPage.request);
    const agent = await createAgent("Agent-only", ownerPage.request);
    const join = await post(ownerPage.request, `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });

    const memberContext = await browser.newContext({ serviceWorkers: "block" });
    contexts.push(memberContext);
    const memberPage = await memberContext.newPage();
    await signUp(memberPage.request, "User A");
    await accept(memberPage.request, join.inviteUrl);
    const chat = await post(memberPage.request, `${scope}/chats/${agent.id}`, {});
    const text = await agentDigest(memberPage.request, origin, scope, agent.id, chat.id);
    const session = await (await memberPage.request.get(`${origin}/api/auth/get-session`)).json();
    const userId = session.user.id as string;
    const url = `${origin}/${company.issuePrefix}/chats/${agent.id}`;

    const listRead = memberPage.waitForResponse(response =>
      new URL(response.url()).pathname === `/api/companies/${company.id}/chats` && response.request().method() === "GET");
    await memberPage.goto(url);
    await expect(memberPage.getByText(text, { exact: true }).first()).toBeVisible();
    expect((await listRead).status()).toBe(200);
    await afterPaint(memberPage);
    await memberPage.goto(`${origin}/favicon.svg`);
    await expect.poll(async () => (await storageAudit(memberPage, { userId, text, chatId: chat.id, identifier: chat.identifier })).textRecords.length).toBeGreaterThan(0);
    const before = await storageAudit(memberPage, { userId, text, chatId: chat.id, identifier: chat.identifier });
    expect(before.queryKinds).toEqual(expect.arrayContaining(["chat-list", "chat-detail", "recent-comments"]));

    await memberPage.goto(url);
    await expect(memberPage.getByText(text, { exact: true }).first()).toBeVisible();
    await memberPage.getByRole("button", { name: "Open account menu" }).click();
    await memberPage.getByRole("button", { name: "Sign out" }).click();
    await expect(memberPage.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 20_000 });
    await afterPaint(memberPage);
    const audit = await storageAudit(memberPage, { userId, text, chatId: chat.id, identifier: chat.identifier });
    console.log("agent-chat-signout-saved", JSON.stringify({
      utc: new Date().toISOString(), scenario: "explicit-sign-out", before, audit,
    }));
    expect(audit.userKeys, "saved query records for the person remain after sign-out").toEqual([]);
    expect(audit.textRecords, "saved conversation text remains in browser storage after sign-out").toEqual([]);
  } finally {
    for (const context of contexts) await context.close().catch(() => {});
    await stop();
  }
});

test("account switch never shows the previous account's saved agent-only chat", async ({ browser }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const headers = { Origin: origin };
  const post = async (request: APIRequestContext, route: string, data: object) => {
    const response = await request.post(`${origin}/api/${route}`, { headers, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  };
  const signUp = async (request: APIRequestContext, name: string) => {
    const email = `${randomUUID()}@example.invalid`;
    const password = randomUUID();
    await post(request, "auth/sign-up/email", { name, email, password });
    return { email, password };
  };
  const accept = (request: APIRequestContext, url: string) =>
    post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  let contexts: BrowserContext[] = [];
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    const ownerContext = await browser.newContext({ serviceWorkers: "block" });
    contexts.push(ownerContext);
    const ownerPage = await ownerContext.newPage();
    await signUp(ownerPage.request, "Company owner");
    const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await accept(ownerPage.request, invite);
    const company = await post(ownerPage.request, "companies", { name: "Account switch chat" });
    const scope = `companies/${company.id}`;
    const createAgent = (name: string, request: APIRequestContext) => post(request, `${scope}/agents`, {
      name, adapterType: "process",
      adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/agent-chat.mjs")], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    await createAgent("Owner primary", ownerPage.request);
    const agent = await createAgent("Agent-only", ownerPage.request);
    const join = await post(ownerPage.request, `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });

    const memberContext = await browser.newContext({ serviceWorkers: "block" });
    contexts.push(memberContext);
    const memberPage = await memberContext.newPage();
    await signUp(memberPage.request, "User A");
    await accept(memberPage.request, join.inviteUrl);
    const chat = await post(memberPage.request, `${scope}/chats/${agent.id}`, {});
    const text = await agentDigest(memberPage.request, origin, scope, agent.id, chat.id);
    const session = await (await memberPage.request.get(`${origin}/api/auth/get-session`)).json();
    const userId = session.user.id as string;
    const url = `${origin}/${company.issuePrefix}/chats/${agent.id}`;

    const listRead = memberPage.waitForResponse(response =>
      new URL(response.url()).pathname === `/api/companies/${company.id}/chats` && response.request().method() === "GET");
    await memberPage.goto(url);
    await expect(memberPage.getByText(text, { exact: true }).first()).toBeVisible();
    expect((await listRead).status()).toBe(200);
    await afterPaint(memberPage);
    await memberPage.goto(`${origin}/favicon.svg`);
    await expect.poll(async () => (await storageAudit(memberPage, { userId, text, chatId: chat.id, identifier: chat.identifier })).textRecords.length).toBeGreaterThan(0);
    // User B is a real account on the same server with no access to A's company.
    const userBContext = await browser.newContext({ serviceWorkers: "block" });
    const userBPage = await userBContext.newPage();
    const userB = await signUp(userBPage.request, "User B");
    await userBContext.close();

    // A signs out in this browser, then B signs in on the same device.
    await memberPage.goto(url);
    await expect(memberPage.getByText(text, { exact: true }).first()).toBeVisible();
    await memberPage.getByRole("button", { name: "Open account menu" }).click();
    await memberPage.getByRole("button", { name: "Sign out" }).click();
    await expect(memberPage.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible({ timeout: 20_000 });
    await afterPaint(memberPage);
    await memberPage.close();
    await memberContext.clearCookies();
    const signedIn = await memberContext.request.post(`${origin}/api/auth/sign-in/email`, {
      headers: { Origin: origin }, data: { email: userB.email, password: userB.password }, timeout: 20_000,
    });
    expect(signedIn.ok()).toBe(true);
    const tab = await memberContext.newPage();
    const frames: Frame[] = [];
    const identityGate = gate();
    const restGate = gate();
    let identitySeen = false;
    await tab.route("**/api/**", async route => {
      const pathname = new URL(route.request().url()).pathname;
      if (pathname === "/api/health") return route.continue();
      if (pathname === "/api/auth/get-session") {
        identitySeen = true;
        await identityGate.pending;
        return route.continue();
      }
      await restGate.pending;
      return route.continue();
    });
    await installFrameSampler(tab, [text], frames);
    try {
      await tab.goto(url, { waitUntil: "commit" });
      await expect.poll(() => identitySeen, { timeout: 30_000 }).toBe(true);
      // The other person has no saved records, so the page waits for the identity answer before it opens the chat.
      await expect.poll(() => frames.length, { timeout: 30_000 }).toBeGreaterThan(60);
      const held = frames.map(frame => ({ ...frame, exposed: [...frame.exposed] }));
      const answerPromise = tab.waitForResponse(response => new URL(response.url()).pathname === "/api/auth/get-session", { timeout: 30_000 });
      identityGate.open();
      const answer = await answerPromise;
      expect(answer.status()).toBe(200);
      await afterPaint(tab);
      restGate.open();
      await expect.configure({ soft: true }).poll(async () => {
        const audit = await storageAudit(tab, { userId, text, chatId: chat.id, identifier: chat.identifier });
        return { userKeyCount: audit.userKeys.length, textRecordCount: audit.textRecords.length };
      }, { timeout: 8_000, message: "previous account records cleared after switch" }).toEqual({ userKeyCount: 0, textRecordCount: 0 });
      await afterPaint(tab);
      const all = frames.map(frame => ({ ...frame, exposed: [...frame.exposed] }));
      const exposed = all.filter(frame => frame.exposed.length > 0);
      console.log("agent-chat-signout-saved", JSON.stringify({
        utc: new Date().toISOString(), scenario: "account-switch",
        identityStatus: answer.status(), heldFrames: held.length,
        exposedHeldFrames: held.filter(frame => frame.exposed.length > 0).length,
        exposedFrames: exposed.length, firstExposed: exposed[0] ?? null,
        audit: await storageAudit(tab, { userId, text, chatId: chat.id, identifier: chat.identifier }),
        finalPath: new URL(tab.url()).pathname,
      }));
      expect.soft(held.filter(frame => frame.exposed.length > 0).length, "previous account's saved text shown before B's identity answer").toBe(0);
      expect.soft(exposed.length, "previous account's saved text shown in a frame after switch").toBe(0);
    } finally {
      identityGate.open();
      restGate.open();
    }
  } finally {
    for (const context of contexts) await context.close().catch(() => {});
    await stop();
  }
});
