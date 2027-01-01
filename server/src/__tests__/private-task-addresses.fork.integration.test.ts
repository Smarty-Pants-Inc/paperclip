import { randomBytes } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createDb, toolActionRequests, toolInvocations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// Somebody who may not read a private task gets nothing of it and changes nothing on it, on any address. The real server runs as its own process.
describe("the addresses of a private task", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let origin = "";
  let server: ServerProcess;
  type Reader = (method: string, path: string, body?: unknown) => Promise<{ status: number; body: any }>;
  let ada: Reader, kim: Reader, max: Reader, vera: Reader, nora: Reader, stranger: Reader, itsAgent: Reader;
  let companyId = "", agentId = "", openWorker = "", taskId = "", number = "", openTask = "";
  const NEVER = [401, 403, 404];
  const ok = async (answer: ReturnType<Reader>) => {
    const { status, body } = await answer;
    expect(status, JSON.stringify(body)).toBeLessThan(300);
    return body;
  };
  const withKey = async (id: string, runId = ""): Promise<Reader> => {
    const { token } = await ok(kim("POST", `/agents/${id}/keys`, { name: "example" }));
    return async (method, path, body) => {
      const answer = await fetch(`${origin}/api${path}`, { method, body: body ? JSON.stringify(body) : undefined,
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json", ...(runId && { "x-paperclip-run-id": runId }) } });
      return { status: answer.status, body: await answer.json().catch(() => null) };
    };
  };
  const hire = async (name: string, script: string) => (await ok(kim("POST", `/companies/${companyId}/agents`, { name, role: "general", adapterType: "process",
    adapterConfig: { command: "sh", args: ["-c", script] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }))).id as string;
  const task = (title: string, visibility: "open" | "private", assigneeAgentId: string) => ok(kim("POST", `/companies/${companyId}/issues`, { title, visibility, assigneeAgentId }));
  const outsiders = () => [["an operator", max], ["a viewer", vera], ["another agent", stranger]] as const;

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "private-task-addresses-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-private-task-addresses-");
    const port = await freePort();
    origin = `http://127.0.0.1:${port}`;
    server = await startServerProcess(database.connectionString, home, port);
    const person = async (name: string): Promise<Reader> => {
      const { cookie } = await signUp(server, name);
      return (method, path, body) => server.api(cookie, method, path, body) as ReturnType<Reader>;
    };
    ada = await person("ada");
    await ok(ada("POST", "/bootstrap/claim", {}));
    companyId = (await ok(ada("POST", "/companies", { name: "Example company" }))).id;
    [kim, max, vera, nora] = [await person("kim"), await person("max"), await person("vera"), await person("nora")];
    for (const [who, humanRole] of [[kim, "owner"], [max, "operator"], [vera, "viewer"], [nora, "admin"]] as const) {
      const { token } = await ok(ada("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole }));
      await ok(who("POST", `/invites/${token}/accept`, { requestType: "human" }));
    }
    await hire("Kim's own", "true");
    agentId = await hire("Worker", "echo private-line; sleep 45");
    stranger = await withKey(await hire("Other", "true"));
    itsAgent = await withKey(agentId);
    openWorker = await hire("Open worker", "true");
    openTask = (await task("Open work", "open", openWorker)).id;
    ({ id: taskId, identifier: number } = await task("Private work", "private", agentId));
    await vi.waitFor(async () => expect((await kim("GET", `/issues/${taskId}/active-run`)).body?.status).toBe("running"), { timeout: 30_000, interval: 250 });
  }, 2 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await database?.cleanup();
    if (home) removeTestHome(home);
  }, 60_000);

  it("A1 tell nobody else that its agent is at work, or with what", async () => {
    for (const path of ["active-run", "live-runs", "execution"]) {
      for (const [who, read] of outsiders()) for (const ref of [taskId, number]) expect.soft((await read("GET", `/issues/${ref}/${path}`)).status, `${who} ${path}`).toBe(404);
      for (const read of [kim, itsAgent]) expect((await read("GET", `/issues/${number}/${path}`)).body, path).toBeTruthy();
      expect((await max("GET", `/issues/${openTask}/${path}`)).status, `open ${path}`).toBe(200);
    }
  }, 60_000);

  it("A2 keep the record behind a vote for those who may read the task", async () => {
    const voted = async (id: string, text: string, worker: string) => {
      const runs = () => ok(kim("GET", `/companies/${companyId}/heartbeat-runs?agentId=${worker}`));
      await expect.poll(async () => (await runs()).length, { timeout: 30_000 }).toBeGreaterThan(0);
      const as = await withKey(worker, (await runs())[0].id);
      const targetId = (await ok(as("POST", `/issues/${id}/comments`, { body: text }))).id;
      const vote = { targetType: "issue_comment", targetId, vote: "down" };
      await ok(kim("POST", `/issues/${id}/feedback-votes`, vote));
      return { vote, trace: (await ok(kim("GET", `/issues/${id}/feedback-traces`)))[0].id as string };
    };
    const [open, closed] = [await voted(openTask, "open reply", openWorker), await voted(taskId, "private reply", agentId)];
    const list = `/companies/${companyId}/feedback-traces?includePayload=true`;
    for (const path of ["", "/bundle"]) expect(JSON.stringify(await ok(kim("GET", `/feedback-traces/${closed.trace}${path}`)))).toContain("private reply");
    expect(JSON.stringify(await ok(kim("GET", list)))).toContain("private reply");
    for (const [who, read] of outsiders().slice(0, 2)) {
      for (const path of ["", "/bundle"]) {
        expect((await read("GET", `/feedback-traces/${open.trace}${path}`)).status, `${who} open`).toBe(200);
        expect.soft((await read("GET", `/feedback-traces/${closed.trace}${path}`)).status, `${who} trace${path}`).toBe(404);
      }
      const all = JSON.stringify(await ok(read("GET", list)));
      expect(all).toContain("open reply");
      expect.soft(all, `${who}, the list`).not.toMatch(/private reply|Private work/);
      for (const path of ["feedback-traces", "feedback-votes"]) expect.soft((await read("GET", `/issues/${number}/${path}`)).status, `${who} ${path}`).toBe(404);
    }
    expect.soft((await max("POST", `/issues/${number}/feedback-votes`, closed.vote)).status, "a vote").toBe(404);
  }, 60_000);

  it("A3 let nobody else change it", async () => {
    const notes = `/issues/${number}/documents/notes`;
    await ok(kim("PUT", notes, { title: "Notes", format: "markdown", body: "private text", changeSummary: "x", baseRevisionId: null }));
    const question = (await ok(kim("POST", `/issues/${taskId}/interactions`, { kind: "ask_user_questions", title: "Question", continuationPolicy: "none",
      payload: { version: 1, questions: [{ id: "q", prompt: "Which?", selectionMode: "single", options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] }] } }))).id;
    const state = async () => { const { title, assigneeAgentId } = await ok(kim("GET", `/issues/${taskId}`)); return [title, assigneeAgentId, (await kim("GET", notes)).status, (await kim("GET", notes)).body?.lockedAt ?? null]; };
    const before = await state();
    for (const [who, act] of outsiders()) {
      for (const [method, path, body] of [["POST", "documents/notes/lock", {}], ["POST", "documents/notes/unlock", {}], ["PUT", "title", { title: "Changed" }], ["POST", `interactions/${question}/skip`, {}],
        ["POST", `interactions/${question}/cancel`, {}], ["POST", "admin/force-release?clearAssignee=true", {}], ["POST", "read", {}], ["POST", "inbox-archive", {}], ["DELETE", "documents/notes"]] as const) {
        const answer = await act(method, `/issues/${number}/${path}`, body);
        expect.soft(NEVER, `${who} ${method} ${path}: ${answer.status}`).toContain(answer.status);
        expect.soft(JSON.stringify(answer.body), `${who} ${path}`).not.toMatch(/private text|Private work/);
      }
      expect.soft(await state(), `after ${who}`).toEqual(before);
    }
  }, 60_000);

  it("A5 open in an emergency at one address, to an administrator, and write it down", async () => {
    const notices = async () => JSON.stringify(await ok(kim("GET", `/issues/${taskId}/comments`))).split("Break-glass access used").length - 1;
    const [at, before] = ["breakGlass=true", await notices()];
    expect((await nora("GET", `/issues/${taskId}`)).status, "without the word").toBe(404);
    // Everywhere else the word opens nothing, for nobody.
    for (const [who, read] of [...outsiders(), ["an administrator", nora]] as const) for (const path of ["active-run", "live-runs", "execution", "feedback-traces", "comments", "documents"])
      expect.soft((await read("GET", `/issues/${number}/${path}?${at}`)).status, `${who} ${path}`).toBe(404);
    for (const [who, act] of [["an operator", max], ["an administrator", nora]] as const) for (const [method, path, body] of [["PUT", "title", { title: "Changed" }], ["POST", "admin/force-release", {}]] as const)
      expect.soft((await act(method, `/issues/${number}/${path}?${at}`, body)).status, `${who} ${method} ${path}`).toBe(404);
    for (const [who, read] of outsiders()) expect.soft((await read("GET", `/issues/${taskId}?${at}`)).status, `${who} the task`).toBe(404);
    expect.soft(await notices(), "nothing was opened").toBe(before);
    expect((await ok(nora("GET", `/issues/${taskId}?${at}`))).id).toBe(taskId);
    expect(await notices(), "each use is written down").toBe(before + 1);
  }, 60_000);

  it("A4 answer nobody else on any address that the server lists", async () => {
    const { paths } = await ok(kim("GET", "/openapi.json"));
    const listed = Object.entries<Record<string, unknown>>(paths).filter(([path]) => /^\/api\/issues\/\{[^}]+\}(\/|$)/.test(path));
    expect(listed.length).toBeGreaterThan(80);
    for (const [path, operations] of listed) for (const method of Object.keys(operations)) {
      const address = path.replace("/api", "").replace(/\{[^}]+\}/, number).replace(/\{key\}/g, "notes").replace(/\{[^}]+\}/g, "00000000-0000-4000-8000-000000000001");
      for (const [who, act] of outsiders()) {
        const { status } = await act(method.toUpperCase(), address, method === "get" || method === "delete" ? undefined : {});
        expect.soft([...NEVER, ...(method === "get" ? [] : [400, 409, 422])], `${who} ${method} ${path}: ${status}`).toContain(status);
      }
    }
  }, 180_000);

  it("A6 let an export carry what its reader can open, and nothing else", async () => {
    const ceo = await withKey((await ok(kim("POST", `/companies/${companyId}/agents`, { name: "Chief", role: "ceo", adapterType: "process", adapterConfig: { command: "true" } }))).id);
    const project = await ok(kim("POST", `/companies/${companyId}/projects`, { name: "Quiet project", description: "words-of-project", visibility: "private" }));
    await ok(kim("POST", `/companies/${companyId}/routines`, { title: "Quiet routine", description: "words-of-routine", projectId: project.id, assigneeAgentId: agentId }));
    const inProject = await ok(kim("POST", `/companies/${companyId}/issues`, { title: "Task in it", description: "words-of-inner", projectId: project.id, assigneeAgentId: agentId }));
    const maxs = await ok(max("POST", `/companies/${companyId}/issues`, { title: "Max's own", description: "words-of-max", visibility: "private" }));
    await ok(kim("PATCH", `/issues/${taskId}`, { description: "words-of-kim" }));
    await ok(kim("POST", `/issues/${taskId}/comments`, { body: "words-of-comment" }));
    await ok(kim("PUT", `/issues/${taskId}/documents/plan`, { title: "Plan", format: "markdown", body: "words-of-document", baseRevisionId: null }));
    const things = [[`/issues/${taskId}`, ["words-of-kim", "words-of-comment", "words-of-document", "Private work"]], [`/issues/${maxs.id}`, ["words-of-max", "Max's own"]],
      [`/issues/${inProject.id}`, ["words-of-inner", "Task in it"]], [`/projects/${project.id}`, ["Quiet project", "words-of-project", "Quiet routine", "words-of-routine"]], [`/issues/${openTask}`, ["Open work"]]] as const;
    const include = { company: true, agents: false, projects: true, issues: true, skills: false };
    const sentence = "Private work of other people isn't in this export."; // It begins like the title of the private task.
    const said = (warnings: string[]) => warnings.filter((line) => line === sentence).length;
    // A company without any private work: whoever doesn't open everything is told the same there.
    const { id: plainId } = await ok(ada("POST", "/companies", { name: "Plain company" }));
    const { token } = await ok(ada("POST", `/companies/${plainId}/invites`, { allowedJoinTypes: "human", humanRole: "operator" }));
    await ok(max("POST", `/invites/${token}/accept`, { requestType: "human" }));
    const absent = number.replace(/\d+$/, "99999");
    for (const [who, read] of [["a server admin", ada], ["the owner", kim], ["an administrator", nora], ["an operator", max], ["an agent with the role ceo", ceo]] as const) {
      const opens = await Promise.all(things.map(async ([address]) => (await read("GET", address)).status === 200));
      expect(opens.at(-1), `${who} opens the open task`).toBe(true);
      for (const path of ["exports", "exports/preview", "export"]) {
        const answer = await ok(read("POST", `/companies/${companyId}/${path}`, { include }));
        const everything = JSON.stringify(answer).replaceAll(sentence, "");
        expect.soft(said(answer.warnings), `${who}, ${path}, the sentence`).toBe(opens.includes(false) ? 1 : 0);
        if (who === "a server admin" || who === "an operator") expect.soft(said((await ok(read("POST", `/companies/${plainId}/${path}`, { include }))).warnings), `${who}, ${path}, the sentence in a company without private work`).toBe(who === "an operator" ? 1 : 0);
        for (const [index, [address, words]] of things.entries()) for (const word of words) expect.soft(everything.includes(word), `${who}, ${path}, ${address}: ${word}`).toBe(opens[index]);
      }
      // Named one by one: what can't be opened is answered like a number that isn't there.
      const named = async (issue: string) => { const { warnings, ...rest } = await ok(read("POST", `/companies/${companyId}/exports`, { include: { company: true }, issues: [issue] }));
        return { words: things[0][1].filter((word) => JSON.stringify(rest).includes(word)), warnings: JSON.stringify(warnings).replaceAll(issue, "N") }; };
      const theirs = await named(number);
      expect.soft(theirs.words, `${who}, by number`).toEqual(opens[0] ? things[0][1] : []);
      if (!opens[0]) expect.soft(theirs.warnings, `${who}, by number`).toBe((await named(absent)).warnings);
      expect.soft(JSON.stringify(await ok(read("POST", `/companies/${companyId}/exports`, { include: {}, projects: [project.id] }))).includes("words-of-project"), `${who}, project by id`).toBe(opens[3]);
    }
  }, 180_000);

  it("A9 show what a private task's agent wants to send only to who can open the task", async () => {
    const db = createDb(database.connectionString);
    for (const [issueId, words] of [[openTask, "Open words"], [taskId, "Private words"]] as const) {
      const [call] = await db.insert(toolInvocations).values({ companyId, issueId, agentId, toolName: "send-mail" }).returning();
      await db.insert(toolActionRequests).values({ companyId, issueId, invocationId: call!.id, status: "approved", canonicalArgumentsHash: "example",
        canonicalArgumentsSummary: { summary: words } as never, previewMarkdown: words, requestedByAgentId: agentId });
    }
    const list = `/companies/${companyId}/tools/action-requests?status=approved`;
    expect(JSON.stringify(await ok(kim("GET", list))), "its owner").toContain("Private words");
    for (const [who, read] of [["an operator", max], ["a viewer", vera], ["another agent", stranger]] as const) {
      const { body } = await read("GET", list);
      expect.soft(JSON.stringify(body), who).not.toContain("Private words");
    }
  }, 60_000);

  it("A10 let nobody else decide what a private task's agent wants to send", async () => {
    const db = createDb(database.connectionString);
    const ask = async (issueId: string) => {
      // The card as the gateway makes it: for a person, without a name.
      const card = (await ok(kim("POST", `/issues/${issueId}/interactions`, { kind: "request_confirmation", title: "Approve tool action", resolverPolicy: "human_only", continuationPolicy: "none", payload: { version: 1, prompt: "Approve send-mail?" } })));
      const [call] = await db.insert(toolInvocations).values({ companyId, issueId, agentId, toolName: "send-mail" }).returning();
      const [request] = await db.insert(toolActionRequests).values({ companyId, issueId, invocationId: call!.id, interactionId: card.id, status: "pending", canonicalArgumentsHash: "example",
        canonicalArgumentsSummary: { summary: "example" } as never, previewMarkdown: "example", requestedByAgentId: agentId }).returning();
      return { id: request!.id };
    };
    for (const act of ["decline", "approve"]) for (const [who, person] of [["an operator", max], ["a viewer", vera], ["its owner", kim]] as const) {
      const [closed, open] = [await ask(taskId), await ask(openTask)];
      const mine = await person("POST", `/tool-gateway/action-requests/${closed.id}/${act}`, { companyId, reason: "example" });
      const theirs = await person("POST", `/tool-gateway/action-requests/${open.id}/${act}`, { companyId, reason: "example" });
      expect(theirs.status, `${who} ${act}, an open task's`).not.toBe(404);
      if (person !== kim) expect.soft(mine.status, `${who} ${act}`).toBe(404);
      else expect(mine.status, `${who} ${act}`).toBe(theirs.status);
    }
  }, 60_000);
});
