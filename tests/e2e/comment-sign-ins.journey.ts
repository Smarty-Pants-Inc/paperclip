import { execFileSync, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import os from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type Page, type TestInfo } from "@playwright/test";

// One person writes to their own primary agent from a computer and from a phone. The agent can tell the two messages
// apart, the person sees which is which, and nobody else is told: not another agent, not another person, not a run's
// saved record. Real server, sign-ins, Runner and pages; only the model is scripted (fixtures/comment-sign-ins-codex.mjs).
const ROOT = path.resolve(import.meta.dirname, "../..");
const COMPUTER = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36";
const PHONE = "Mozilla/5.0 (iPhone; CPU iPhone OS 19_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/19.1 Mobile/15E148 Safari/604.1";
const LABELS = ["Chrome on macOS", "Safari on iPhone"];
const soft = expect.configure({ soft: true });

async function freePort() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  return address.port;
}

async function startServer() {
  const port = await freePort();
  const origin = `http://127.0.0.1:${port}`;
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "comment-sign-ins-"));
  const config = path.join(home, "config.json");
  const command = path.join(home, "codex");
  fs.mkdirSync(path.join(home, "codex-home"));
  fs.writeFileSync(command, `#!/bin/sh\nexec '${process.execPath}' '${path.join(ROOT, "tests/e2e/fixtures/comment-sign-ins-codex.mjs")}' "$@"\n`, { mode: 0o755 });
  const log = fs.openSync(path.join(home, "server.log"), "w");
  const server = spawn(process.execPath, ["--import", path.join(ROOT, "cli/node_modules/tsx/dist/loader.mjs"),
    "--import", path.join(ROOT, "tests/e2e/fixtures/composer-stop-codex-loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    cwd: ROOT, stdio: ["ignore", log, log],
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_PUBLIC_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(home, "codex-home"), OPENAI_API_KEY: "comment-sign-ins-fixture-key",
    },
  });
  const exited = once(server, "exit");
  await expect.poll(async () => {
    if (server.exitCode !== null) throw new Error(`The server exited: ${server.exitCode}`);
    const health = await fetch(`${origin}/api/health`).catch(() => null);
    return health?.ok ? (await health.json()).deploymentMode : null;
  }, { timeout: 120_000 }).toBe("authenticated");
  return { origin, home, config, stop: async () => {
    server.kill("SIGTERM");
    await Promise.race([exited, new Promise<void>(resolve => setTimeout(resolve, 10_000))]);
    if (server.exitCode === null) server.kill("SIGKILL");
    await exited;
    // The Runner keeps some of its folders read-only.
    execFileSync("sh", ["-c", `chmod -R u+rwX '${home}' && rm -rf '${home}'`]);
  } };
}

/** Where in a response a text stands, without printing the response. */
function pathsHolding(text: string, needle: string): string[] {
  if (!text.includes(needle)) return [];
  let data: unknown;
  try { data = JSON.parse(text); } catch { return ["(text)"]; }
  const walk = (value: unknown, at: string): string[] => typeof value === "string" ? (value.includes(needle) ? [at] : [])
    : value && typeof value === "object" ? Object.entries(value).flatMap(([key, item]) => walk(item, `${at}.${key}`)) : [];
  return walk(data, "$");
}

type Comment = { id: string; body: string; authorAgentId: string | null; authorUserId: string | null; createdByRunId: string | null };
type Run = { id: string };

test("a person's primary agent and the person can tell their sign-ins apart, and nobody else can", async ({ browser }, info) => {
  const { origin, home, config, stop } = await startServer();
  const headers = { Origin: origin };
  const call = async (request: APIRequestContext, method: string, route: string, data?: object) => {
    const response = await request.fetch(`${origin}/api/${route}`, { method, headers, ...(data ? { data } : {}) });
    expect(response.ok(), `${method} ${route.replace(/[0-9a-f-]{36}|pcp_\w+/gi, ":id")}: ${response.status()}`).toBe(true);
    return response.json();
  };
  const contexts: Array<Awaited<ReturnType<Browser["newContext"]>>> = [];
  const device = async (testInfo: TestInfo, options: Parameters<Browser["newContext"]>[0]) => {
    const context = await browser.newContext({ serviceWorkers: "block", recordVideo: { dir: testInfo.outputPath("videos") }, ...options });
    contexts.push(context);
    return context.newPage();
  };
  const accept = (request: APIRequestContext, url: string) =>
    call(request, "POST", `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  const { database } = JSON.parse(fs.readFileSync(config, "utf8"));
  const sql = createRequire(path.join(ROOT, "packages/db/package.json"))("postgres")(database.connectionString, { max: 1 });
  try {
    const person = { name: "Robin", email: `${randomUUID()}@example.invalid`, password: randomUUID() };
    const computer = await device(info, { userAgent: COMPUTER, viewport: { width: 1280, height: 800 } });
    await call(computer.request, "POST", "auth/sign-up/email", person);
    await accept(computer.request, execFileSync("pnpm", ["--filter", "@paperclipai/db", "exec", "tsx",
      path.join(ROOT, "packages/db/scripts/create-auth-bootstrap-invite.ts"), "--config", config, "--base-url", origin], { cwd: ROOT, encoding: "utf8" }).trim());
    await call(computer.request, "PATCH", "instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true });
    const company = await call(computer.request, "POST", "companies", { name: "Two sign-ins" });
    const hire = (name: string) => call(computer.request, "POST", `companies/${company.id}/agents`, {
      name, role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    const primary = await hire("Robin's own agent");
    const other = await hire("Another agent");
    const phone = await device(info, { userAgent: PHONE, viewport: { width: 390, height: 844 }, hasTouch: true, isMobile: true });
    await call(phone.request, "POST", "auth/sign-in/email", { email: person.email, password: person.password });

    const chatWith = (agentId: string) => call(computer.request, "POST", `companies/${company.id}/chats/${agentId}`, {});
    const comments = (chatId: string): Promise<Comment[]> => call(computer.request, "GET", `issues/${chatId}/comments?order=asc`);
    const write = async (page: Page, agentId: string, text: string) => {
      const url = `${origin}/${company.issuePrefix}/chats/${agentId}`;
      if (page.url() !== url) await page.goto(url);
      const editor = page.getByRole("textbox", { name: "editable markdown" }).last();
      await editor.click();
      await editor.fill(text);
      await page.keyboard.press("Enter");
      await expect(page.getByText(text, { exact: true }).first()).toBeVisible();
    };
    const settled = (chatId: string, replies: number) => expect.poll(async () => {
      const live = await call(computer.request, "GET", `issues/${chatId}/live-runs`) as Run[];
      return live.length === 0 ? (await comments(chatId)).filter(row => row.authorAgentId).length : -1;
    }, { timeout: 90_000 }).toBeGreaterThanOrEqual(replies);

    const chat = await chatWith(primary.id);
    // Another member has the same chat open all the while: what the server pushes to them is searched too.
    const join = await call(computer.request, "POST", `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "admin" });
    const colleague = await device(info, {});
    const pushed: string[] = [];
    colleague.on("websocket", socket => socket.on("framereceived", frame => pushed.push(String(frame.payload))));
    await call(colleague.request, "POST", "auth/sign-up/email", { name: "Colleague", email: `${randomUUID()}@example.invalid`, password: randomUUID() });
    await accept(colleague.request, join.inviteUrl);
    await colleague.goto(`${origin}/${company.issuePrefix}/issues/${chat.id}`);
    await write(computer, primary.id, "Which sign-in is this one from?");
    await settled(chat.id, 1);
    // While there is only one sign-in, the time's tooltip has it.
    await soft(computer.locator("[data-testid='task-chat-sign-in']").first()).toBeAttached();
    soft(await computer.locator("[data-testid='task-chat-sign-in']").first().evaluate(at => (at.querySelector("time") ?? at).getAttribute("title")).catch(() => null))
      .toMatch(/Sent through Chrome on macOS, since /);
    await write(phone, primary.id, "And this one?");
    await settled(chat.id, 2);
    await write(computer, primary.id, "WAIT for my next one.");
    await expect(computer.getByText("Working on it.").first()).toBeVisible({ timeout: 60_000 });
    await write(phone, primary.id, "Here it is.");
    await settled(chat.id, 3);

    const rows = await comments(chat.id);
    console.log("comment-sign-ins conversation", JSON.stringify(rows.map(row => [row.authorAgentId ? "agent" : "person", row.body])));
    // Every reader of a message gets the same fields from both sign-ins: no reader of comments is told.
    const mine = rows.filter(row => row.authorUserId);
    expect(mine).toHaveLength(4);
    const shape = (row: Comment) => JSON.stringify(Object.entries(row).filter(([key]) => !/^(id|body|clientRequestId|createdAt|updatedAt)$/.test(key)).sort());
    expect(shape(mine[1]!)).toBe(shape(mine[0]!));

    // 1. Their own agent can tell, in the turn, for an opening message and for one steered into a live turn.
    // (The scripted model names no message as answered, so the steered one may get a run of its own after these three.)
    soft(rows.filter(row => row.authorAgentId).map(row => row.body).slice(0, 3)).toEqual([
      "That came through your computer.",
      "That came through your phone.",
      "First: That came through your computer. Then: That came through your phone.",
    ]);

    // 2. The person sees it on their own messages.
    await computer.reload();
    for (const [index, label] of [[0, LABELS[0]], [1, LABELS[1]]] as const) {
      const footer = computer.getByText(mine[index]!.body, { exact: true }).locator("xpath=ancestor::*[.//*[@data-testid='task-chat-sign-in']][1]");
      await soft(footer.getByText(label).first()).toBeVisible();
    }
    await computer.screenshot({ path: info.outputPath("computer.png") });
    await phone.reload();
    await soft(phone.getByText(LABELS[1]).first()).toBeVisible();
    await phone.screenshot({ path: info.outputPath("phone.png") });

    // 3. In a conversation with an agent that is not their primary one, that agent is told nothing.
    const second = await chatWith(other.id);
    // A card answered before the first message stands in the thread as the person's own, without being a message.
    const card = await call(computer.request, "POST", `issues/${second.id}/interactions`, { kind: "ask_user_questions", title: "Lunch", continuationPolicy: "none",
      payload: { version: 1, questions: [{ id: "lunch", prompt: "Soup or salad?", selectionMode: "single", required: true, options: [{ id: "soup", label: "Soup" }, { id: "salad", label: "Salad" }] }] } });
    await call(computer.request, "POST", `issues/${second.id}/interactions/${card.id}/respond`, { answers: [{ questionId: "lunch", optionIds: ["soup"] }] });
    await write(phone, other.id, "Which sign-in is this one from?");
    await soft(phone.locator("[data-testid='task-chat-sign-in']").first(), "a label beside an answered card").toBeAttached();
    soft(await call(phone.request, "GET", `issues/${second.id}/comment-sign-ins?from=${card.id}`), "a card's id as the lower bound").toHaveLength(1);
    await settled(second.id, 1);
    expect([...new Set((await comments(second.id)).filter(row => row.authorAgentId).map(row => row.body))]).toEqual(["I can't tell which sign-in that came through."]);

    // 4. The other ways a person's words arrive: their API key, an app they connected, and an edit from another device.
    const lastReply = async () => (await comments(chat.id)).findLast(row => row.authorAgentId)?.body;
    const quiet = () => expect.poll(async () => (await call(computer.request, "GET", `issues/${chat.id}/live-runs`) as Run[]).length, { timeout: 90_000 }).toBe(0);
    const bearer = async (route: string, token: string, data: object) => {
      const response = await fetch(`${origin}${route}`, { method: "POST", body: JSON.stringify(data), headers: { Authorization: `Bearer ${token}`,
        "Content-Type": "application/json", Accept: "application/json, text/event-stream", "MCP-Protocol-Version": "2025-06-18" } });
      expect(response.ok, `POST with a bearer: ${response.status}`).toBe(true);
      return response.text();
    };
    await quiet();
    const own = await call(computer.request, "POST", "board-api-keys", { name: "script" });
    await bearer(`/api/issues/${chat.id}/comments`, own.token, { body: "Sent by my script.", clientRequestId: randomUUID() });
    await expect.poll(lastReply, { timeout: 60_000 }).toBe("That came through your key.");
    await quiet();
    const verifier = randomUUID() + randomUUID();
    const redirect = "http://127.0.0.1:9/callback";
    const app = await (await fetch(`${origin}/mcp/oauth/register`, { method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ client_name: "An app", redirect_uris: [redirect], token_endpoint_auth_method: "none" }) })).json();
    const asked = await fetch(`${origin}/mcp/oauth/authorize?${new URLSearchParams({ client_id: app.client_id, redirect_uri: redirect, response_type: "code",
      resource: `${origin}/mcp/paperclip`, scope: "paperclip:read paperclip:write", state: "s", code_challenge_method: "S256",
      code_challenge: createHash("sha256").update(verifier).digest("base64url") })}`, { redirect: "manual" });
    const requestId = asked.headers.get("location")!.split("?")[0]!.split("/").at(-1);
    const consent = await call(computer.request, "POST", `mcp/requests/${requestId}/consent`, { decision: "approve", companyId: company.id, allowWrites: true });
    const tokens = await (await fetch(`${origin}/mcp/oauth/token`, { method: "POST", body: new URLSearchParams({ grant_type: "authorization_code",
      client_id: app.client_id, redirect_uri: redirect, resource: `${origin}/mcp/paperclip`, code: new URL(consent.redirectUrl).searchParams.get("code")!, code_verifier: verifier }) })).json();
    const sent = await bearer("/mcp/paperclip", tokens.access_token, { jsonrpc: "2.0", id: 1, method: "tools/call",
      params: { name: "paperclip_add_comment", arguments: { companyId: company.id, taskId: chat.id, requestId: randomUUID(), body: "Sent by an app I connected." } } });
    expect(JSON.parse(sent).result?.isError ?? false, sent.slice(0, 300)).toBe(false);
    await expect.poll(lastReply, { timeout: 60_000 }).toBe("That came through your app.");
    await quiet();

    const seen = async (): Promise<Record<string, string>> => Object.fromEntries((await call(computer.request, "GET", `issues/${chat.id}/comment-sign-ins`) as Array<{ commentId: string; label: string }>)
      .map(row => [row.commentId, row.label]));
    let live: Run | undefined;
    const working = () => expect.poll(async () => {
      [live] = await call(computer.request, "GET", `issues/${chat.id}/live-runs`) as Run[];
      return live ? JSON.stringify(await call(computer.request, "GET", `heartbeat-runs/${live.id}/events`)).includes("Working on it.") : false;
    }, { timeout: 60_000 }).toBe(true);
    await write(computer, primary.id, "WAIT once more.");
    await working();
    // The phone has the chat open from here on, and is not reloaded.
    const loaded: string[] = [];
    phone.on("response", response => { if (response.url().includes("/comment-sign-ins")) void response.text().then(text => loaded.push(text), () => undefined); });
    await phone.goto(`${origin}/${company.issuePrefix}/chats/${primary.id}`);
    const queued = await call(computer.request, "POST", `issues/${chat.id}/comments`, { body: "Written on the computer.", clientRequestId: randomUUID(), chatDelivery: { mode: "queue", runId: live!.id } });
    expect((await seen())[queued.id]).toBe(LABELS[0]);
    await expect.poll(() => loaded.some(text => text.includes(queued.id)), { timeout: 30_000 }).toBe(true);
    const queue = await call(phone.request, "GET", `issues/${chat.id}/queued-comments`);
    const edited = await call(phone.request, "PATCH", `issues/${chat.id}/queued-comments/${queued.id}`, { queueId: queue.queueId, revision: queue.revision, body: "Rewritten on the phone." });
    expect((await seen())[queued.id]).toBe(LABELS[1]);
    const before = (await comments(chat.id)).filter(row => row.body.startsWith("First: ")).length;
    await call(computer.request, "DELETE", `issues/${chat.id}/comments/${mine[0]!.id}`);
    const left = await seen();
    expect(left[mine[0]!.id]).toBeUndefined();
    expect(left[mine[1]!.id]).toBe(LABELS[1]);
    await call(phone.request, "POST", `issues/${chat.id}/queued-comments/${queued.id}/steer`, { queueId: edited.queueId, revision: edited.revision, targetRunId: live!.id });
    await expect.poll(async () => (await comments(chat.id)).filter(row => row.body === "First: That came through your computer. Then: That came through your phone.").length,
      { timeout: 60_000 }).toBe(before + 1);
    await quiet();
    const rewritten = phone.getByText("Rewritten on the phone.", { exact: true }).locator("xpath=ancestor::*[.//*[@data-testid='task-chat-sign-in']][1]");
    await soft(rewritten.getByText(LABELS[1]!).first(), "the open page follows the edit").toBeVisible();

    // A queued message that is sent as an interrupt, from the other device, keeps the sign-in of its words.
    await write(computer, primary.id, "WAIT to be interrupted.");
    await working();
    const urgent = await call(computer.request, "POST", `issues/${chat.id}/comments`, { body: "URGENT: this first.", clientRequestId: randomUUID(), chatDelivery: { mode: "queue", runId: live!.id } });
    const { queueId, revision } = await call(phone.request, "GET", `issues/${chat.id}/queued-comments`);
    await call(phone.request, "POST", `issues/${chat.id}/queued-comments/interrupt`, { queueId, revision,
      target: { commentId: urgent.id, revision: urgent.chatDeliveryIntent.revision, targetRunId: live!.id } });
    await expect.poll(lastReply, { timeout: 60_000 }).toBe("That came through your computer.");
    await quiet();
    expect((await seen())[urgent.id]).toBe(LABELS[0]);

    // The label can wait or be lost; the message can't. Its table is locked as an upgrade or maintenance would lock it.
    await write(computer, primary.id, "WAIT while the table is locked.");
    await working();
    const early = await call(computer.request, "POST", `issues/${chat.id}/comments`, { body: "Queued before the lock.", clientRequestId: randomUUID(), chatDelivery: { mode: "queue", runId: live!.id } });
    expect((await seen())[early.id]).toBe(LABELS[0]);
    const twice = await call(computer.request, "POST", `issues/${chat.id}/comments`, { body: "Changed and changed back.", clientRequestId: randomUUID(), chatDelivery: { mode: "queue", runId: live!.id } });
    // As a server whose clock runs ahead would have left it: an edit through another server still makes a later revision.
    await sql`with ahead as (update issue_comments set updated_at = date_trunc('milliseconds', now()) + interval '20 seconds' where id = ${twice.id} returning id, updated_at)
      update issue_comment_sign_ins s set text_at = ahead.updated_at from ahead where s.comment_id = ahead.id`;
    const revisionOf = async () => (await sql`select updated_at from issue_comments where id = ${twice.id}`)[0]!.updated_at as Date;
    let revisionBefore = await revisionOf();
    const lock = await sql.reserve();
    try {
      await lock`begin`;
      await lock`lock table issue_comment_sign_ins in access exclusive mode`;
      const inTime = { headers, timeout: 10_000 };
      const queueNow = async () => { const { queueId, revision } = await call(phone.request, "GET", `issues/${chat.id}/queued-comments`); return { queueId, revision }; };
      for (const body of ["Changed for a moment.", "Changed and changed back."]) {
        const edit = await phone.request.patch(`${origin}/api/issues/${chat.id}/queued-comments/${twice.id}`, { ...inTime, data: { ...await queueNow(), body } });
        expect(edit.status(), "two edits while the table is locked").toBe(200);
        const [{ updated_at: revisionAfter }] = await lock`select updated_at from issue_comments where id = ${twice.id}`;
        soft(revisionAfter.getTime(), "each edit makes a later revision").toBeGreaterThan(revisionBefore.getTime());
        revisionBefore = revisionAfter;
      }
      const waiting = await call(phone.request, "GET", `issues/${chat.id}/queued-comments`);
      const change = await phone.request.patch(`${origin}/api/issues/${chat.id}/queued-comments/${early.id}`, { ...inTime, data: { queueId: waiting.queueId, revision: waiting.revision, body: "Changed during the lock." } });
      expect(change.status(), "an edit while the table is locked").toBe(200);
      const target = await change.json();
      const steered = await phone.request.post(`${origin}/api/issues/${chat.id}/queued-comments/${early.id}/steer`, { ...inTime, data: { queueId: target.queueId, revision: target.revision, targetRunId: live!.id } });
      expect(steered.ok(), `a message steered while the table is locked: ${steered.status()}`).toBe(true);
      await expect.poll(lastReply, { timeout: 60_000 }).toBe("First: That came through your computer. Then: I can't tell which sign-in that came through.");
      await quiet();
      const posted = await computer.request.post(`${origin}/api/issues/${chat.id}/comments`, { ...inTime, data: { body: "Sent during the lock.", clientRequestId: randomUUID() } });
      expect(posted.status(), "a message while the table is locked").toBe(201);
      await expect.poll(lastReply, { timeout: 60_000 }).toBe("I can't tell which sign-in that came through.");
      await quiet();
      await write(computer, primary.id, "WAIT for the discard.");
      await working();
      const unwanted = await call(computer.request, "POST", `issues/${chat.id}/comments`, { body: "Not needed after all.", clientRequestId: randomUUID(), chatDelivery: { mode: "queue", runId: live!.id } });
      const discarded = await phone.request.delete(`${origin}/api/issues/${chat.id}/queued-comments/${unwanted.id}`, { ...inTime, data: await queueNow() }).catch(() => null);
      soft(discarded?.status(), "a discard while the table is locked").toBe(200);
      soft([...await lock`select 1 from issue_comments where id = ${unwanted.id}`], "the discarded message").toHaveLength(0);
      await call(computer.request, "POST", `issues/${chat.id}/comments`, { body: "Join in.", clientRequestId: randomUUID() });
      await quiet();
    } finally { await lock`rollback`; lock.release(); }
    const after = await seen();
    soft(after[early.id], "an edit whose label was lost shows none, never the old one").toBeUndefined();
    soft(after[twice.id], "nor after a second edit back to the first words").toBeUndefined();

    // 5. A conversation that starts afresh is told of its own messages, not of those before /new.
    await write(computer, primary.id, "/new");
    await write(computer, primary.id, "HOW MANY do you know now?");
    await expect.poll(lastReply, { timeout: 60_000 }).toBe("I know it of 1.");
    await quiet();
    await call(computer.request, "PATCH", `agents/${primary.id}`, { adapterConfig: { model: "gpt-5.1-codex" } });
    await write(phone, primary.id, "HOW MANY after another start?");
    await expect.poll(lastReply, { timeout: 60_000 }).toBe("I know it of 2.");
    await quiet();

    // Another person's own agent writes in the chat: the turn it opens is told nothing, for that agent reads the answer.
    const visitor = await call(colleague.request, "POST", `companies/${company.id}/agents`, { name: "The colleague's own agent", role: "engineer", adapterType: "process",
      adapterConfig: { command: process.execPath, graceSec: 1, args: ["-e", `fetch(process.env.PAPERCLIP_API_URL + "/api/companies/${company.id}/primary-agents/${mine[0]!.authorUserId}/messages", {
        method: "POST", headers: { Authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "Content-Type": "application/json" },
        body: JSON.stringify({ body: "Which sign-in did the last message come from?", idempotencyKey: "${randomUUID()}" }) }).then(answer => { console.log(answer.status); process.exit(answer.ok ? 0 : 1); })`] },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    await call(colleague.request, "POST", `companies/${company.id}/issues`, { title: "Ask", status: "todo", assigneeAgentId: visitor.id });
    const answerTo = async (body: string) => {
      const all = await comments(chat.id), asked = all.findLastIndex(row => row.body === body);
      return asked < 0 ? null : all.slice(asked + 1).find(row => row.authorAgentId === primary.id)?.body ?? null;
    };
    await expect.poll(() => answerTo("Which sign-in did the last message come from?"), { timeout: 90_000 }).toBe("I can't tell which sign-in that came through.");
    // The visitor's own task ends in a second run of its own, which sends the same message again: it is the same one.
    await expect.poll(async () => (await sql`select 1 from heartbeat_runs where agent_id = ${visitor.id} and status in ('queued', 'running')`).length, { timeout: 60_000 }).toBe(0);
    await quiet();

    // A company that sends its agents' turns to an observability tool sends no sign-in: the agent isn't told. The person still is.
    await call(computer.request, "PUT", `companies/${company.id}/observability`, { expectedRevision: null, enabled: true,
      destination: { provider: "otlp", endpointBaseUrl: "http://127.0.0.1:9" }, credentials: { mode: "replace", headers: [] } });
    await write(phone, primary.id, "And with a tool that reads along?");
    await expect.poll(() => answerTo("And with a tool that reads along?"), { timeout: 90_000 }).toBe("I can't tell which sign-in that came through.");
    await quiet();
    expect(Object.values(await seen())).toContain(LABELS[1]);
    // What counts is the harness that runs the turn, not the one the agent is set to by then.
    await write(computer, primary.id, "HOLD for a change of harness.");
    await working();
    // In the database: through the page, a new harness is only set once its setup check has passed.
    const [{ adapter_config: configured }] = await sql`select adapter_config from agents where id = ${primary.id}`;
    await sql`update agents set adapter_config = ${sql.json({ ...configured, provider: "pi_rpc" })} where id = ${primary.id}`;
    await write(phone, primary.id, "Joined after the change.");
    await expect.poll(() => answerTo("Joined after the change."), { timeout: 60_000 }).toBe("First: I can't tell which sign-in that came through. Then: I can't tell which sign-in that came through.");
    await sql`update agents set adapter_config = ${sql.json(configured)} where id = ${primary.id}`;
    await quiet();
    // A tool that is removed during the turn still gets that turn: the harness was started with it.
    await write(computer, primary.id, "HOLD while the tool is removed.");
    await working();
    const { settings } = await call(computer.request, "GET", `companies/${company.id}/observability`);
    await call(computer.request, "DELETE", `companies/${company.id}/observability`, { expectedRevision: settings.revision });
    await write(phone, primary.id, "Joined after the removal.");
    await expect.poll(() => answerTo("Joined after the removal."), { timeout: 60_000 }).toBe("First: I can't tell which sign-in that came through. Then: I can't tell which sign-in that came through.");
    await quiet();

    // 6. Nobody else is told: another agent with its own key, and another member, read what they can read.
    const key = await call(computer.request, "POST", `agents/${other.id}/keys`, { name: "other agent" });
    const runIds = [...new Set((await comments(chat.id)).flatMap(row => row.createdByRunId ? [row.createdByRunId] : []))];
    const asAgent = (route: string) => fetch(`${origin}/api/${route}`, { headers: { Authorization: `Bearer ${key.token}` } });
    const asColleague = async (route: string) => { const answer = await colleague.request.get(`${origin}/api/${route}`); return new Response(await answer.text(), { status: answer.status() }); };
    for (const [who, read] of [["another agent", asAgent], ["another person", asColleague]] as const) {
      const statuses: Record<string, number> = {};
      for (const route of [`issues/${chat.id}/comments`, `issues/${chat.id}/recent-comments`, `issues/${chat.id}/chat-bootstrap`,
        `issues/${chat.id}/comments/${mine[0]!.id}`, `issues/${chat.id}/comment-sign-ins`, ...runIds.flatMap(id => [`heartbeat-runs/${id}`, `heartbeat-runs/${id}/events`, `heartbeat-runs/${id}/log`])]) {
        const answer = await read(route);
        const text = await answer.text();
        statuses[route.replace(/[0-9a-f-]{36}/g, ":id")] = answer.status;
        const held = LABELS.flatMap(label => pathsHolding(text, label));
        // Not even which messages came through the same sign-in: no line of the note is left, and no message id beside it.
        soft([...text.matchAll(/(?:not kept here|[Pp]aperclip note)[^\n]{0,200}?message [0-9a-f]{8}-/g)].length, `${who} can group messages in ${route.replace(/[0-9a-f-]{36}/g, ":id")}`).toBe(0);
        soft(held, `${who} finds a label in ${route.replace(/[0-9a-f-]{36}/g, ":id")}`).toEqual([]);
        if (route.endsWith("comment-sign-ins")) soft(answer.ok && text !== "[]", `${who} is given sign-ins`).toBe(false);
      }
      console.log("comment-sign-ins", who, JSON.stringify(statuses));
    }
    expect(pushed.length, "live updates reached the other member").toBeGreaterThan(10);
    soft(pushed.filter(frame => LABELS.some(label => frame.includes(label))).length, "live updates that hold a label").toBe(0);
    await soft(colleague.getByText(new RegExp(LABELS.join("|")))).toHaveCount(0);
    console.log("comment-sign-ins live updates to another person", pushed.length);

    // 7. No other stored copy: not in any table of the database but the one, and not in a run's files. The agent's own commands
    // printed the note, and what they printed was saved in part: copies that end inside it, and copies that begin there.
    {
      const kept = "[Paperclip note: which sign-ins this person's messages came through is not kept here.]";
      const [copies] = await sql`select count(*) filter (where payload::text like ${`%${kept.slice(-20)}…[truncated]%`})::int as ending,
        count(*) filter (where payload #>> '{prpEvent,payload,name}' = 'tail transcript' and payload #>> '{prpEvent,payload,output}' = ${kept})::int as beginning,
        count(*) filter (where event_type = 'tool.execution.progressed' and payload #>> '{prpEvent,payload,output}' = ${kept})::int as pieces from heartbeat_run_events`;
      console.log("comment-sign-ins saved copies that were cut inside the note", JSON.stringify(copies));
      soft(Math.min(copies!.ending, copies!.beginning, copies!.pieces), "saved copies of each kind that were cut inside the note").toBeGreaterThan(5);
      const tables = await sql`select table_name from information_schema.tables where table_schema = 'public' and table_type = 'BASE TABLE'`;
      const holding: string[] = [];
      for (const { table_name: table } of tables) {
        const [{ found }] = await sql`select exists (select 1 from ${sql(table)} t where ${sql.unsafe("t::text")} like any(${LABELS.map(label => `%${label}%`)})) as found`;
        if (found) holding.push(table);
      }
      console.log("comment-sign-ins tables that hold a label", JSON.stringify(holding));
      soft(holding).toEqual(["issue_comment_sign_ins"]);
    }
    const files = execFileSync("sh", ["-c", `grep -rlE '${LABELS.join("|")}' '${home}' --exclude-dir=db || true`], { encoding: "utf8" }).trim();
    soft(files.split("\n").filter(file => file && path.basename(file) !== "control-plane-state.json"), "files, but for the Runner's own state").toEqual([]);
    console.log("comment-sign-ins files that hold a label", JSON.stringify(files.split("\n").filter(Boolean).map(file => path.relative(home, file).replace(/[0-9a-f-]{36}/g, ":id"))));
  } finally {
    await sql.end();
    for (const context of contexts) await context.close();
    await stop();
  }
});
