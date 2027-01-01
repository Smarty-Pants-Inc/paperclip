import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentRuntimeState, agentTaskSessions, chatConversations, chatEndpoints, companyLogos, createDb, emailEndpoints, issueComments, issueThreadInteractions, routineRuns, statusCards, statusCardUpdates, toolApplications, toolConnections } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { mintFoundryRunMcpToken } from "../services/native-runtime/foundry-mcp-auth.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// Who may read a private task, or answer a card on it, keeps everything they have; nobody else reads its text elsewhere.
// The real server runs as its own process. People sign in, agents use their keys.
describe("the readers of a private task", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let origin = "";
  let server: ServerProcess;
  type Actor = (method: string, path: string, body?: unknown) => Promise<{ status: number; body: any }>;
  let ada: Actor, kim: Actor, max: Actor, vera: Actor, itsAgent: Actor, guestAgent: Actor;
  let companyId = "", worker = "", workerRun = "", privateTask = "", openTask = "", kimId = "", maxId = "", guestId = "";
  const ok = async (answer: ReturnType<Actor>) => {
    const { status, body } = await answer;
    expect(status, JSON.stringify(body)).toBeLessThan(300);
    return body;
  };
  const withKey = async (id: string, runId = ""): Promise<Actor> => {
    const { token } = await ok(kim("POST", `/agents/${id}/keys`, { name: "example" }));
    return async (method, path, body) => {
      const answer = await fetch(`${origin}/api${path}`, { method, body: body === undefined ? undefined : JSON.stringify(body),
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json", ...(runId ? { "x-paperclip-run-id": runId } : {}) } });
      return { status: answer.status, body: await answer.json().catch(() => null) };
    };
  };
  const hire = async (name: string, script: string) => (await ok(kim("POST", `/companies/${companyId}/agents`, { name, role: "general", adapterType: "process",
    adapterConfig: { command: "sh", args: ["-c", script] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }))).id as string;
  const task = async (title: string, visibility: "open" | "private", more: Record<string, unknown> = {}) =>
    (await ok(kim("POST", `/companies/${companyId}/issues`, { title, visibility, ...more }))).id as string;
  const running = (agentId: string) => vi.waitFor(async () => {
    const run = (await ok(kim("GET", `/companies/${companyId}/heartbeat-runs?agentId=${agentId}`)) as Array<{ id: string; status: string }>).find(({ status }) => status === "running");
    expect(run).toBeDefined();
    return run!.id;
  }, { timeout: 30_000, interval: 250 });
  const question = (title: string, addresseeUserId?: string) => ({ kind: "ask_user_questions", title, continuationPolicy: "none", ...(addresseeUserId ? { addresseeUserId } : {}),
    payload: { version: 1, questions: [{ id: "q", prompt: "Which?", selectionMode: "single", options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] }] } });
  /** A tool session as an agent opens it in its run, or a person in an agent's. It answers with a function that calls a tool. */
  const session = async (act: Actor, body: Record<string, unknown> = {}) => {
    const { token } = await ok(act("POST", "/tool-gateway/sessions", { companyId, ...body }));
    return async (tool: string, parameters = {}) => {
      const answer = await fetch(`${origin}/api/tool-gateway/tools/call`, { method: "POST", headers: { "content-type": "application/json", "x-paperclip-tool-gateway-token": token },
        body: JSON.stringify({ tool, parameters }) });
      return { status: answer.status, body: await answer.json() as any };
    };
  };
  const answerIt = { answers: [{ questionId: "q", optionIds: ["a"] }] };

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "private-task-readers-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-private-task-readers-");
    const port = await freePort();
    origin = `http://127.0.0.1:${port}`;
    server = await startServerProcess(database.connectionString, home, port);
    const person = async (name: string) => {
      const { cookie, id } = await signUp(server, name);
      const act: Actor = async (method, path, body) => {
        if (!(body instanceof FormData)) return server.api(cookie, method, path, body);
        const answer = await fetch(`${origin}/api${path}`, { method, body, headers: { cookie, origin } });
        return { status: answer.status, body: await answer.json().catch(() => null) };
      };
      return { id, act };
    };
    ({ act: ada } = await person("ada"));
    await ok(ada("POST", "/bootstrap/claim", {}));
    companyId = (await ok(ada("POST", "/companies", { name: "Example company" }))).id;
    const people = [await person("kim"), await person("max"), await person("vera")] as const;
    [{ act: kim, id: kimId }, { act: max, id: maxId }, { act: vera }] = people;
    for (const [{ act }, humanRole] of [[people[0], "owner"], [people[1], "operator"], [people[2], "viewer"]] as const) {
      const { token } = await ok(ada("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole }));
      await ok(act("POST", `/invites/${token}/accept`, { requestType: "human" }));
    }
    await hire("Kim's own", "true");
    worker = await hire("Worker", "sleep 120");
    guestId = await hire("Guest", "true");
    openTask = await task("Open work", "open");
    privateTask = await task("Private work", "private", { assigneeAgentId: worker });
    workerRun = await running(worker);
    itsAgent = await withKey(worker, workerRun);
    guestAgent = await withKey(guestId);
  }, 2 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await database?.cleanup();
    if (home) removeTestHome(home);
  }, 60_000);

  it("B1 let the person a card is for answer it, without the task", async () => {
    const own = await task("Private question", "private");
    const cards = [await ok(kim("POST", `/issues/${own}/interactions`, question("For Max", maxId))), await ok(kim("POST", `/issues/${own}/interactions`, question("Skip it, Max", maxId)))];
    for (const grant of await ok(kim("GET", `/issues/${own}/access-grants`)) as Array<{ id: string; subjectId: string }>)
      if (grant.subjectId === maxId) await ok(kim("POST", `/issues/${own}/access-grants/${grant.id}/revoke`, {}));
    expect((await max("GET", `/issues/${own}`)).status).toBe(404);
    expect((await kim("POST", `/issues/${own}/interactions/${cards[0].id}/respond`, answerIt)).status, "not the addressee").toBe(403);
    expect((await max("POST", `/issues/${own}/interactions/${cards[0].id}/respond`, answerIt)).body, "the addressee").toMatchObject({ status: "answered", title: "For Max", resolvedByUserId: maxId });
    expect((await max("POST", `/issues/${own}/interactions/${cards[1].id}/skip`, {})).status).toBe(200);
    expect((await max("GET", `/issues/${own}`)).status, "still closed").toBe(404);
  }, 60_000);

  it("B2 let a decision about a private task be seen and answered where the task it came from is open", async () => {
    const asker = await hire("Asker", "sleep 120");
    const from = await task("Open question", "open", { assigneeAgentId: asker });
    const about = await task("Private subject", "private");
    await ok(kim("POST", `/issues/${about}/access-grants`, { subjectType: "agent", subjectId: asker }));
    const act = await withKey(asker, await running(asker));
    const { id } = await ok(act("POST", `/companies/${companyId}/decisions`, { title: "Close it?", body: "Please choose.",
      options: [{ id: "yes", label: "Yes", effects: [{ type: "comment_on_issue", targetIssueId: about, bodyMarkdown: "Yes.", staleness: "lenient" }] }, { id: "no", label: "No", effects: [] }] }));
    expect(from).toBeTruthy();
    expect((await ok(max("GET", `/decisions/${id}`))).title).toBe("Close it?");
    expect((await ok(max("GET", `/companies/${companyId}/decisions`)) as Array<{ id: string }>).map((decision) => decision.id)).toContain(id);
    expect((await max("GET", `/issues/${about}`)).status).toBe(404);
    expect((await ok(max("POST", `/decisions/${id}/decide`, { optionId: "no" }))).status).toBe("decided");
  }, 60_000);

  it("B3 keep a person's own chat: open, write, stop, retry, write again, attach a file", async () => {
    const talker = await hire("Talker", "sleep 120");
    const chat = (await ok(kim("POST", `/companies/${companyId}/chats/${talker}`, {}))).id as string;
    await ok(kim("POST", `/issues/${chat}/comments`, { body: "Hello", clientRequestId: randomUUID() }));
    const run = await running(talker);
    expect((await ok(kim("GET", `/issues/${chat}/active-run`))).id).toBe(run);
    await ok(kim("POST", `/issues/${chat}/read`, {}));
    await ok(kim("POST", `/heartbeat-runs/${run}/cancel`, {}));
    await expect.poll(async () => (await ok(kim("GET", `/heartbeat-runs/${run}`))).status, { timeout: 30_000 }).toBe("cancelled");
    await ok(kim("POST", `/issues/${chat}/retry`, { observedRunId: run, idempotencyKey: randomUUID() }));
    expect(await running(talker)).not.toBe(run);
    await ok(kim("POST", `/issues/${chat}/comments`, { body: "Once more", clientRequestId: randomUUID() }));
    expect(JSON.stringify(await ok(kim("GET", `/issues/${chat}/comments`)))).toMatch(/Hello.*Once more|Once more.*Hello/);
    const file = new FormData();
    file.append("file", new Blob(["a note"], { type: "text/plain" }), "note.txt");
    await ok(kim("POST", `/companies/${companyId}/issues/${chat}/attachments`, file));
    expect(JSON.stringify(await ok(kim("GET", `/issues/${chat}/attachments`)))).toContain("note.txt");
  }, 120_000);

  it("B4 answer every reader on every address that the page asks", async () => {
    await ok(kim("POST", `/issues/${privateTask}/access-grants`, { subjectType: "agent", subjectId: guestId }));
    const { paths } = await ok(kim("GET", "/openapi.json"));
    const pages = Object.entries<Record<string, unknown>>(paths).filter(([path, operations]) => operations.get && /^\/api\/issues\/\{[^}]+\}(\/[^{]*)?$/.test(path)).map(([path]) => path);
    expect(pages.length).toBeGreaterThan(30);
    const missing: string[] = [];
    for (const [who, read, tasks] of [["owner", kim, [openTask, privateTask]], ["its agent", itsAgent, [openTask, privateTask]], ["an agent let in", guestAgent, [openTask, privateTask]], ["an operator", max, [openTask]], ["a viewer", vera, [openTask]]] as const)
      for (const id of tasks) for (const path of pages) {
        const { status, body } = await read("GET", path.replace("/api", "").replace(/\{[^}]+\}/, id));
        if (status === 404 && /^(Issue|Task|Root issue) not found$/.test(body?.error ?? "")) missing.push(`${who} ${id === openTask ? "open" : "private"} ${path}`);
      }
    expect(missing).toEqual([]);
  }, 180_000);

  it("B5 let the agent at work go on writing, and one let in go on reading", async () => {
    await ok(itsAgent("POST", `/issues/${privateTask}/comments`, { body: "Half done" }));
    await ok(itsAgent("PUT", `/issues/${privateTask}/documents/log`, { title: "Log", format: "markdown", body: "Step one", baseRevisionId: null }));
    await ok(itsAgent("PATCH", `/issues/${privateTask}`, { priority: "high" }));
    expect(JSON.stringify(await ok(guestAgent("GET", `/issues/${privateTask}/documents`)))).toContain("Log");
    expect(JSON.stringify(await ok(guestAgent("GET", `/issues/${privateTask}/comments`)))).toContain("Half done");
  }, 60_000);

  it("B6 let the task's own person decide what its agent wants to do, and whoever the card names", async () => {
    const sender = await hire("Sender", "sleep 120");
    const own = await task("Private errand", "private", { assigneeAgentId: sender });
    const act = await withKey(sender, await running(sender));
    await ok(kim("POST", `/companies/${companyId}/tools/policies`, { name: "Ask first", policyType: "require_approval", priority: 1,
      selectors: { agentId: sender, toolNames: ["paperclip-self:get_issue_context"] } }));
    const call = await session(act);
    const db = createDb(database.connectionString);
    const ask = async (named?: string) => {
      const { status, body } = await call("paperclip-self:get_issue_context", { issueId: own, note: randomUUID() });
      expect(status, JSON.stringify(body)).toBe(409);
      expect(body.interactionId, JSON.stringify(body)).toBeTruthy();
      const [card] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, body.interactionId));
      expect(card!.addresseeUserId, "nobody is named").toBeNull();
      if (named) await db.update(issueThreadInteractions).set({ addresseeUserId: named }).where(eq(issueThreadInteractions.id, body.interactionId));
      return `/tool-gateway/action-requests/${body.actionRequestId}`;
    };
    const waiting = async (who: Actor) => (await ok(who("GET", `/companies/${companyId}/tools/action-requests`))).actionRequests.length;
    for (const [decision, status] of [["approve", "executed"], ["decline", "rejected"]] as const) {
      const [unnamed, forMax] = [await ask(), await ask(maxId)];
      expect([await waiting(kim), await waiting(max), await waiting(vera)], "who sees how many").toEqual([2, 1, 0]);
      expect((await max("POST", `${unnamed}/${decision}`, { companyId })).status, "not named").toBe(404);
      expect((await ok(kim("POST", `${unnamed}/${decision}`, { companyId }))).status, "the task's own person").toBe(status);
      expect((await ok(max("POST", `${forMax}/${decision}`, { companyId }))).status, "named on the card").toBe(status);
      expect((await max("GET", `/issues/${own}`)).status, "still closed").toBe(404);
    }
  }, 90_000);

  it("C1 name no private task to others on a person's profile, in the audit or on a routine", async () => {
    await ok(itsAgent("POST", `/issues/${privateTask}/comments`, { body: "Private words" }));
    await ok(kim("PATCH", `/issues/${privateTask}`, { title: "Private work" }));
    const routine = (await ok(kim("POST", `/companies/${companyId}/routines`, { title: "Open routine", assigneeAgentId: worker, parentIssueId: privateTask }))).id;
    const profile = `/companies/${companyId}/users/${kimId}/profile`;
    const audit = `/companies/${companyId}/audit/agent-actions?actorScope=all&limit=200`;
    for (const path of [profile, audit, `/routines/${routine}`]) {
      expect(JSON.stringify(await ok(kim("GET", path))), `${path} for its owner`).toContain("Private work");
      for (const [who, read] of [["an operator", max], ["a viewer", vera]] as const) {
        const text = JSON.stringify(await ok(read("GET", path)));
        expect.soft(text, `${who} ${path}`).not.toMatch(/Private (work|words)/);
        if (path !== audit) expect(text, `${who} ${path}`).toContain("Open");
      }
    }
    expect.soft(JSON.stringify(await ok(max("GET", `/companies/${companyId}/audit/agent-actions?limit=200`))), "the agents' audit").not.toMatch(/Private (work|words)/);
  }, 60_000);

  it("C2 show a decision from a private task to that task's readers only", async () => {
    const { id } = await ok(itsAgent("POST", `/companies/${companyId}/decisions`, { title: "Private choice", body: "Please choose.", options: [{ id: "yes", label: "Yes", effects: [] }, { id: "no", label: "No", effects: [] }] }));
    for (const read of [kim, itsAgent]) expect((await ok(read("GET", `/decisions/${id}`))).title).toBe("Private choice");
    expect(JSON.stringify(await ok(kim("GET", `/companies/${companyId}/decisions`)))).toContain("Private choice");
    for (const [who, act] of [["an operator", max], ["a viewer", vera]] as const) {
      expect.soft((await act("GET", `/decisions/${id}`)).status, who).toBe(404);
      expect.soft(JSON.stringify(await ok(act("GET", `/companies/${companyId}/decisions`))), `${who}, the list`).not.toContain("Private choice");
    }
    for (const [path, body] of [["dismiss", {}], ["cancel", {}], ["decide", { optionId: "yes" }]] as const) expect.soft((await max("POST", `/decisions/${id}/${path}`, body)).status, path).toBe(404);
    expect((await ok(kim("GET", `/decisions/${id}`))).status).toBe("open");
  }, 60_000);

  it("C3 let nobody else answer what a run on a private task asks", async () => {
    const address = `/heartbeat-runs/${workerRun}/runtime-requests/example/resolve`;
    expect.soft((await max("POST", address, {})).status, "an operator").toBe(404);
    expect((await kim("POST", address, {})).status, "its owner hears that nothing is asked").toBe(409);
  }, 60_000);

  it("C4 let nobody else act on it by naming it, or learn its title from what they make", async () => {
    const [issues, approvals, routines] = ["issues", "approvals", "routines"].map((what) => `/companies/${companyId}/${what}`);
    const blocked = await max("POST", issues!, { title: "Waits", blockedByIssueIds: [privateTask] });
    expect(blocked.status).toBe(201);
    expect.soft(JSON.stringify(blocked.body), "an operator's new task").not.toContain("Private work");
    expect(JSON.stringify(await ok(kim("POST", issues!, { title: "Waits too", blockedByIssueIds: [privateTask] }))), "its owner's").toContain("Private work");
    const approval = { type: "request_board_approval", payload: { title: "Example", summary: "Example" } };
    const routine = { title: "Example", assigneeAgentId: worker };
    const wake = { source: "on_demand", triggerDetail: "manual" };
    const mine = (await ok(max("POST", routines!, routine))).id;
    for (const [method, path, body, more] of [["POST", approvals!, approval, (id: string) => ({ issueIds: [id] })], ["POST", routines!, routine, (id: string) => ({ parentIssueId: id })],
      ["PATCH", `/routines/${mine}`, {}, (id: string) => ({ parentIssueId: id })], ["POST", `/agents/${guestId}/wakeup`, wake, (id: string) => ({ payload: { issueId: id } })]] as const) {
      await ok(max(method, path, { ...body, ...more(openTask) }));
      expect.soft((await max(method, path, { ...body, ...more(privateTask) })).status, `${method} ${path}`).toBe(404);
      await ok(kim(method, path, { ...body, ...more(privateTask) }));
    }
    // Its owner has put the routine under the private task. Whoever looks after the routine can still save it as it is.
    await ok(max("PATCH", `/routines/${mine}`, { title: "Example again", parentIssueId: privateTask }));
  }, 60_000);

  it("C5 keep its mail and its outside chat for its readers", async () => {
    // An outside provider would make these rows. Nothing is sent: a stranger is refused before the provider is asked.
    const db = createDb(database.connectionString);
    const [applicationId, connectionId, endpointId] = [randomUUID(), randomUUID(), randomUUID()];
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "Example mail", type: "chat" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, uid: `mail-${connectionId}`, name: "Example mail", transport: "chat_sdk", connectionPurpose: "channel" });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "agentmail", publicId: endpointId, assignedAgentId: worker, publicationMode: "explicit", externalExecutionPolicy: "agent" });
    await db.insert(emailEndpoints).values({ endpointId, companyId, receiveMode: "webhook" });
    const talks: Record<string, string> = {};
    for (const issueId of [openTask, privateTask]) {
      const id = talks[issueId] = randomUUID();
      await db.insert(chatConversations).values({ id, companyId, endpointId, issueId, externalConversationId: id, externalLabel: "Example thread" });
    }
    const list = `/chat-endpoints/${endpointId}/conversations`;
    const send = { body: "Hello", idempotencyKey: randomUUID() };
    expect(await ok(max("GET", `/companies/${companyId}/email/tasks/${openTask}`))).toBeTruthy();
    expect(await ok(kim("GET", `/companies/${companyId}/email/tasks/${privateTask}`))).toBeTruthy();
    expect(JSON.stringify(await ok(kim("GET", list)))).toContain("Private work");
    expect((await kim("POST", `${list}/${talks[privateTask]}/publications`, send)).status, "its owner hears that mail has its own send action").toBe(400);
    for (const [who, act] of [["an operator", max], ["a viewer", vera]] as const) {
      expect.soft((await act("GET", `/companies/${companyId}/email/tasks/${privateTask}`)).status, `${who}, the mail`).toBe(404);
      const rows = JSON.stringify(await ok(act("GET", list)));
      expect(rows).toContain("Open work");
      expect.soft(rows, `${who}, the list`).not.toContain("Private work");
    }
    expect.soft((await max("POST", `${list}/${talks[privateTask]}/publications`, send)).status, "sending into it").toBe(404);
    const mail = (act: Actor) => act("POST", `/companies/${companyId}/email/send`, { endpointId, conversationId: talks[privateTask], text: "Hello", idempotencyKey: randomUUID() });
    expect.soft(await mail(max), "a mail into it").toMatchObject({ status: 404, body: { error: "Issue not found" } });
    expect((await mail(kim)).body.error, "its owner's mail gets as far as the mailbox").not.toBe("Issue not found");
  }, 60_000);

  it("C6 name it to its readers only on a responsibility, in a status card's history and in its agent's sessions", async () => {
    await ok(ada("PATCH", "/instance/settings/experimental", { enableResponsibilities: true, enableStatusCards: true }));
    // A routine's run and an agent that sums up would make these rows.
    const db = createDb(database.connectionString);
    const routineId = (await ok(kim("POST", `/companies/${companyId}/routines`, { title: "Open routine", assigneeAgentId: worker }))).id as string;
    for (const linkedIssueId of [openTask, privateTask]) await db.insert(routineRuns).values({ companyId, routineId, source: "manual", linkedIssueId });
    const duty = (await ok(kim("POST", `/companies/${companyId}/responsibilities`, { title: "Open duty" }))).id as string;
    await ok(kim("POST", `/responsibilities/${duty}/file`, { items: [{ kind: "routine", id: routineId }] }));
    const [card] = await db.insert(statusCards).values({ companyId, interestPrompt: "Example", refreshPolicy: { mode: "manual" } as never, state: "active", mentionedIssueIds: [privateTask] }).returning();
    await db.insert(statusCardUpdates).values({ cardId: card!.id, kind: "full", trigger: "manual", status: "ok", changeSummary: "Private work moved" });
    await db.insert(agentTaskSessions).values({ companyId, agentId: worker, adapterType: "process", taskKey: privateTask, lastError: "Private work failed", goalJson: { objective: "Private work" } });
    const sessions = `/agents/${worker}/task-sessions`;
    expect(JSON.stringify(await ok(kim("GET", sessions)))).toContain("Private work");
    expect.soft(JSON.stringify(await ok(max("GET", sessions))), "an operator, the agent's sessions").not.toContain("Private work");
    const [overview, history] = [`/responsibilities/${duty}/coordination`, `/status-cards/${card!.id}/updates`];
    for (const path of [overview, history]) expect(JSON.stringify(await ok(kim("GET", path))), path).toContain("Private work");
    for (const [who, read] of [["an operator", max], ["a viewer", vera]] as const) for (const path of [overview, history]) {
      const text = JSON.stringify(await ok(read("GET", path)));
      expect.soft(text, `${who} ${path}`).not.toContain("Private work");
      if (path === overview) expect(text, who).toContain("Open work");
    }
  }, 60_000);

  it("C7 keep its file out of what others export, wherever it is named, and answer a closed project like one that isn't there", async () => {
    const upload = async (id: string, text: string) => {
      const form = new FormData();
      form.append("file", new Blob([text], { type: "text/plain" }), "memo.txt");
      return { assetId: (await ok(kim("POST", `/companies/${companyId}/issues/${id}/attachments`, form))).assetId as string, print: createHash("sha256").update(text).digest("hex") };
    };
    const [closed, open] = [await upload(privateTask, "Private memo"), await upload(openTask, "Open memo")];
    await ok(kim("PATCH", `/issues/${openTask}`, { description: [closed, open].map(({ assetId }) => `[memo](/api/assets/${assetId}/content)`).join("\n") }));
    await createDb(database.connectionString).insert(companyLogos).values({ companyId, assetId: closed.assetId });
    const project = await ok(kim("POST", `/companies/${companyId}/projects`, { name: "Closed project", visibility: "private" }));
    const take = (act: Actor, body: unknown) => ok(act("POST", `/companies/${companyId}/exports`, body));
    for (const [who, act, reads] of [["its owner", kim, true], ["an operator", max, false]] as const) {
      const all = await take(act, { include: { company: true, issues: true, projects: true } });
      const text = JSON.stringify(all);
      expect.soft([text.includes(open.print), text.includes(closed.print)], `${who}, the files`).toEqual([true, reads]);
      expect.soft(Object.keys(all.files).some((file) => file.startsWith("images/company-logo")), `${who}, the logo`).toBe(reads);
      expect.soft(all.warnings.filter((line: string) => line === "Private work of other people isn't in this export.").length, `${who}, the one line`).toBe(1);
      const named = async (selector: string) => JSON.stringify((await take(act, { include: { company: false }, projects: [selector] })).warnings).replaceAll(selector, "P");
      const absent = await named(randomUUID());
      for (const selector of [project.id, project.urlKey]) expect.soft(await named(selector) === absent, `${who}, the project ${selector}`).toBe(!reads);
    }
  }, 60_000);

  it("C8 tell nothing of it in others' export through a parent, a blocker, a comment's link or its long id", async () => {
    const { identifier } = await ok(kim("GET", `/issues/${privateTask}`));
    const child = (await ok(kim("POST", `/issues/${privateTask}/children`, { title: "Shared part" }))).id as string;
    await ok(kim("POST", `/issues/${child}/access-grants`, { subjectType: "user", subjectId: maxId }));
    await ok(kim("PATCH", `/issues/${openTask}`, { blockedByIssueIds: [privateTask] }));
    // The server writes such a line itself when it tells of a blocker.
    await createDb(database.connectionString).insert(issueComments).values({ companyId, issueId: openTask, body: "A notice", authorType: "system",
      metadata: { version: 1, sections: [{ rows: [{ type: "text", text: "An open line" }, { type: "issue_link", issueId: privateTask, identifier, title: "Private work" }] }] } });
    const numbers = await Promise.all([openTask, child].map(async (id) => (await ok(kim("GET", `/issues/${id}`))).identifier as string));
    const take = async (act: Actor, named: string[]) => {
      const { warnings, ...rest } = await ok(act("POST", `/companies/${companyId}/exports`, { include: { company: false, projects: false }, issues: named }));
      return { text: JSON.stringify(rest), counted: warnings.filter((line: string) => /^\d+ (blocker|parent) relation/.test(line)).length };
    };
    const [mine, theirs] = [await take(kim, numbers), await take(max, numbers)];
    for (const { text } of [mine, theirs]) for (const word of ["Open work", "Shared part", "An open line"]) expect(text).toContain(word);
    expect(mine.text).toContain("Private work");
    expect(mine.counted, "its owner hears of both").toBe(2);
    expect.soft(theirs.text).not.toContain("Private work");
    expect.soft(theirs.text).not.toMatch(new RegExp(`${identifier}\\b`));
    expect.soft(theirs.counted, "an operator hears of none").toBe(0);
    // By its long id: alone, and beside an open one.
    for (const named of [[privateTask], [privateTask, numbers[0]!]]) expect.soft((await take(max, named)).text, `${named.length} named`).not.toMatch(/Private (work|words)/);
  }, 60_000);

  it("C9 give a tool session no more than its agent and whoever opened it can open", async () => {
    const helper = await hire("Helper", "sleep 120");
    const at = await task("Open errand", "open", { assigneeAgentId: helper });
    const runId = await running(helper);
    const hidden = await task("Private errand of a helper", "private", { assigneeAgentId: helper, description: "Private words" });
    const [list, one] = ["paperclip-self:list_my_issues", "paperclip-self:get_issue_context"];
    const itself = await withKey(helper, runId);
    const [byAgent, byKim, byMax] = [await session(itself), await session(kim, { agentId: helper, runId }), await session(max, { agentId: helper, runId })];
    for (const [who, call] of [["its agent", byAgent], ["its owner", byKim]] as const) {
      expect(JSON.stringify((await call(list)).body), who).toMatch(/Open errand.*Private errand|Private errand.*Open errand/);
      expect(JSON.stringify((await call(one, { issueId: hidden })).body), who).toContain("Private words");
    }
    const his = JSON.stringify((await byMax(list)).body);
    expect(his).toContain("Open errand");
    expect.soft(his, "an operator's list").not.toContain("Private errand");
    expect((await byMax(one, { issueId: at })).status).toBe(200);
    expect.soft(await byMax(one, { issueId: hidden }), "an operator").toMatchObject({ status: 404, body: { error: "Issue not found" } });
    // An agent that neither works on a task nor is let in: its own page says 404, too.
    expect((await itself("GET", `/issues/${privateTask}`)).status).toBe(404);
    expect.soft(await byAgent(one, { issueId: privateTask }), "another task's agent").toMatchObject({ status: 404, body: { error: "Issue not found" } });
  }, 60_000);

  it("C10 tell nobody else of an agent's last run on it, and let nobody else open a tool session there", async () => {
    const db = createDb(database.connectionString);
    const [quiet, open] = [await hire("Quiet hand", "sleep 120"), await hire("Open hand", "sleep 120")];
    const closed = await task("Private errand of a quiet hand", "private", { assigneeAgentId: quiet });
    await task("Another open errand", "open", { assigneeAgentId: open });
    const [closedRun, openRun] = [await running(quiet), await running(open)];
    for (const [agentId, lastRunId, words] of [[quiet, closedRun, "Private words"], [open, openRun, "Open words"]] as const) {
      await ok(kim("GET", `/agents/${agentId}/runtime-state`));
      await db.update(agentRuntimeState).set({ lastRunId, lastRunStatus: "failed", lastError: words, stateJson: { note: words } }).where(eq(agentRuntimeState.agentId, agentId));
    }
    expect(await ok(kim("GET", `/agents/${quiet}/runtime-state`))).toMatchObject({ lastRunId: closedRun, lastError: "Private words" });
    expect(await ok(max("GET", `/agents/${open}/runtime-state`))).toMatchObject({ lastRunId: openRun, lastError: "Open words" });
    expect.soft(await ok(max("GET", `/agents/${quiet}/runtime-state`))).toMatchObject({ lastRunId: null, lastRunStatus: null, lastError: null, stateJson: {} });

    expect((await kim("POST", "/tool-gateway/sessions", { companyId, agentId: quiet, runId: closedRun })).status).toBe(201);
    expect((await max("POST", "/tool-gateway/sessions", { companyId, agentId: open, runId: openRun })).status).toBe(201);
    for (const body of [{ agentId: quiet, runId: closedRun }, { agentId: open, runId: openRun, issueId: closed }])
      expect.soft(await max("POST", "/tool-gateway/sessions", { companyId, ...body })).toMatchObject({ status: 404, body: { error: "Issue not found" } });

    expect.soft(await ok(max("POST", `/agents/${quiet}/runtime-state/reset-session`, {}))).toMatchObject({ lastRunId: null, lastRunStatus: null, stateJson: {} });
  }, 60_000);

  it("C11 let an agent read or change it by the tools of a Foundry run only if it is let in", async () => {
    const hand = await hire("Foundry hand", "sleep 120");
    const at = await task("Open errand of a Foundry hand", "open", { assigneeAgentId: hand });
    const runId = await running(hand);
    const hidden = await task("Private errand without a run", "private", { description: "Private words" });
    const { identifier } = await ok(kim("GET", `/issues/${hidden}`));
    // The run's own token, as the server makes it: its secret and its instance's name are in the helper.
    const secret = vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "private-work-switch-agent-jwt").stubEnv("PAPERCLIP_INSTANCE_ID", "private-work-switch");
    const { token, urlPath } = mintFoundryRunMcpToken({ runId, companyId, agentId: hand, issueId: at });
    secret.unstubAllEnvs();
    const call = async (name: string, args: Record<string, unknown>) => {
      const answer = await fetch(`${origin}${urlPath}`, { method: "POST", headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }) });
      const { result } = await answer.json() as any;
      return { refused: result.isError === true, text: result.content[0].text as string };
    };
    const calls = [["paperclip_get_task", {}], ["paperclip_comment_on_task", { body: "By a Foundry hand" }], ["paperclip_update_task_status", { status: "blocked", comment: "By a Foundry hand" }]] as const;
    expect((await call("paperclip_get_task", {})).text, "its own task").toContain("Open errand of a Foundry hand");
    const absent = await call("paperclip_get_task", { issueId: randomUUID() });
    expect(absent.refused).toBe(true);
    const before = await ok(kim("GET", `/issues/${hidden}`));
    for (const issueId of [hidden, identifier]) for (const [name, args] of calls) expect.soft(await call(name, { ...args, issueId }), `${name}, by ${issueId === hidden ? "its long id" : "its number"}`).toEqual(absent);
    expect.soft((await ok(kim("GET", `/issues/${hidden}`))).status).toBe(before.status);
    expect.soft(JSON.stringify(await ok(kim("GET", `/issues/${hidden}/comments`)))).not.toContain("By a Foundry hand");
    await ok(kim("POST", `/issues/${hidden}/access-grants`, { subjectType: "agent", subjectId: hand }));
    for (const [name, args] of calls) expect((await call(name, { ...args, issueId: hidden })), `let in: ${name}`).toMatchObject({ refused: false });
    expect((await ok(kim("GET", `/issues/${hidden}`))).status, "let in").toBe("blocked");
  });

  it("C12 name it on a request for a secret to its readers only, in an agent's own list too", async () => {
    // Each agent asks in its own run, with the token of that run. The lead stays in its run: started again, it would ask a second time.
    const ask = (file: string, more = "") => `curl -s "$PAPERCLIP_API_URL/api/agents/me/secret-proposals" -H "authorization: Bearer $PAPERCLIP_API_KEY"${more} > ${join(home, file)}.part; mv ${join(home, file)}.part ${join(home, file)}`;
    const answer = (file: string) => vi.waitFor(async () => JSON.parse(await readFile(join(home, file), "utf8")), { timeout: 30_000, interval: 250 });
    const secretId = (await ok(kim("POST", `/companies/${companyId}/secrets`, { name: "Deploy key", key: "DEPLOY_KEY", provider: "local_encrypted", value: "made-up" }))).id;
    const report = await hire("Report", ask("report.json"));
    const request = { kind: "binding", secretId, targetAgentId: report, configPath: "env.DEPLOY_KEY", justification: "It deploys" };
    const lead = await hire("Lead", `${ask("asked.json", ` -H "content-type: application/json" -d '${JSON.stringify(request)}'`)}; ${ask("lead.json")}; sleep 120`);
    await ok(kim("PATCH", `/agents/${report}`, { reportsTo: lead }));
    const at = await task("Private errand of a lead", "private", { assigneeAgentId: lead });
    const asked = await answer("asked.json");
    expect(asked, JSON.stringify(asked)).toMatchObject({ targetId: report, originIssue: { id: at, title: "Private errand of a lead" } });
    expect((await answer("lead.json")).proposals).toMatchObject([{ id: asked.id, originIssue: { title: "Private errand of a lead" } }]);
    await task("Open errand of a report", "open", { assigneeAgentId: report });
    const listed = (await answer("report.json")).proposals;
    expect(listed).toMatchObject([{ id: asked.id, configPath: "env.DEPLOY_KEY" }]);
    expect.soft(listed[0].originIssue, "the report's list").toBeNull();
    const board = `/companies/${companyId}/secret-proposals`;
    expect(await ok(kim("GET", board))).toMatchObject([{ id: asked.id, originIssue: { title: "Private errand of a lead" } }]);
    expect(await ok(max("GET", board))).toMatchObject([{ id: asked.id, originIssue: null }]);
  }, 60_000);
});
