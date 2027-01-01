import { randomUUID } from "node:crypto";
import { existsSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { issueComments } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { processAgent, startServer, terminal, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// An agent that deletes a task must not erase what people and agents left on it. These tests start the real server as
// its own process and act on it only through its HTTP API: a person as the local board, the agent with its own API key.
// Before the change, every case marked RED fails: the server answers 200 and the task's record is gone.
const support = await getEmbeddedPostgresTestSupport();
const MESSAGE = "Please keep the April figures.";
const FILE = "april,42\n";

describe.skipIf(!support.supported)("an agent's delete of a task, on the running server", () => {
  let server: Server;
  let companyId: string;
  let agentId: string;
  let agentKey: string;
  // The agent works for as long as this file exists, so a test decides when its run ends.
  let busy: string;
  // The agent's program writes this file once it has begun. A run says "running" a little earlier, and a task closed in between has its
  // start called off: then nothing worked on it, and the server writes no summary.
  let begun: string;

  beforeAll(async () => {
    server = await startServer(WITHOUT_PERIODIC_RECOVERY);
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "Task delete" })).id;
    busy = path.join(server.agentDir, "busy");
    begun = path.join(server.agentDir, "begun");
    agentId = await processAgent(server, companyId, "Tidy agent", `touch '${begun}'; while [ -e '${busy}' ]; do sleep 0.1; done; echo worked`);
    agentKey = (await server.api<Json>("create agent key", "POST", `/agents/${agentId}/keys`, { name: "test" })).token;
    expect(agentKey).toBeTruthy();
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  /** One request as the agent. */
  async function asAgent(method: string, url: string) {
    const response = await fetch(`${server.base}/api${url}`, { method, headers: { authorization: `Bearer ${agentKey}` } });
    return { status: response.status, body: await response.json() as Json };
  }
  const status = async (url: string) => (await fetch(`${server.base}/api${url}`)).status;
  /** The agent's delete. For half a minute after a person's message the server names that as the reason; the record is there all the time. */
  async function agentDeletes(taskId: string) {
    for (const end = Date.now() + 60_000; ; await new Promise(resolve => setTimeout(resolve, 2_000))) {
      const answer = await asAgent("DELETE", `/issues/${taskId}`);
      if (answer.status !== 409 || Date.now() > end) return answer;
      expect(answer.body.details).toEqual({ code: "person_message_waits" });
    }
  }

  /** A task with no assignee: no message or card starts a run on it, so it holds only what a case leaves there. */
  async function openTask(title: string) {
    return (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title, status: "backlog" })).id as string;
  }
  /** A message that was written a minute ago. What a person wrote just now holds up an agent's delete by a rule of its own (person-message-waits.fork.ts). */
  async function say(taskId: string) {
    const message = await server.api<Json>("post message", "POST", `/issues/${taskId}/comments`, { body: MESSAGE });
    await server.db.update(issueComments).set({ createdAt: new Date(Date.now() - 60_000) }).where(eq(issueComments.id, message.id as string));
    return message;
  }
  const ask = (taskId: string) => server.api<Json>("ask", "POST", `/issues/${taskId}/interactions`, {
    kind: "request_confirmation", idempotencyKey: randomUUID(), title: "Send it?", continuationPolicy: "none", payload: { version: 1, prompt: "Send the April figures?" },
  });
  const writeDocument = (taskId: string) => server.api<Json>("write document", "PUT", `/issues/${taskId}/documents/plan`, { title: "Plan", format: "markdown", body: MESSAGE });
  const addWorkProduct = (taskId: string) => server.api<Json>("add work product", "POST", `/issues/${taskId}/work-products`, {
    type: "pull_request", provider: "github", title: "example/app#7", url: "https://github.com/example/app/pull/7", externalId: "7",
  });
  async function attach(taskId: string) {
    const form = new FormData();
    form.append("file", new Blob([FILE], { type: "text/plain" }), "april.txt");
    const response = await fetch(`${server.base}/api/companies/${companyId}/issues/${taskId}/attachments`, { method: "POST", body: form });
    expect(response.status, await response.clone().text()).toBe(201);
    return await response.json() as Json;
  }

  const runsOn = (taskId: string) => server.api<Json[]>("read runs", "GET", `/issues/${taskId}/runs`);

  /** A task that was closed while the agent worked on it, so no run follows the first. With no assignee, a later
   * message starts none either. */
  async function workedTask(title: string) {
    rmSync(begun, { force: true });
    writeFileSync(busy, "");
    const taskId = (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title, status: "todo", assigneeAgentId: agentId })).id as string;
    const run = await until("the task's run to work", async () => (await runsOn(taskId)).find((row) => row.status === "running"));
    await until("the agent's program to begin", async () => existsSync(begun));
    await server.api("close task", "PATCH", `/issues/${taskId}`, { status: "done" });
    rmSync(busy);
    await until("the task's run to end", async () => (await runsOn(taskId)).every((row) => terminal.includes(row.status)));
    await server.api("unassign task", "PATCH", `/issues/${taskId}`, { assigneeAgentId: null });
    return { taskId, runId: run.runId as string };
  }

  it("RED on base: refuses, and the finished run, message, file and document can all still be read", async () => {
    const { taskId, runId } = await workedTask("April figures");
    const message = await say(taskId);
    const file = await attach(taskId);
    await writeDocument(taskId);

    const refused = await agentDeletes(taskId);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(refused.body.error).toContain("Cancel the task instead");
    expect(refused.body.details).toEqual({ code: "task_record_kept", kept: ["messages", "files", "documents", "runs"] });

    expect((await server.api<Json[]>("read messages", "GET", `/issues/${taskId}/comments`)).find((row) => row.id === message.id)?.body).toBe(MESSAGE);
    const content = await fetch(`${server.base}/api/attachments/${file.id}/content`);
    expect(content.status).toBe(200);
    expect(await content.text()).toBe(FILE);
    expect((await server.api<Json>("read document", "GET", `/issues/${taskId}/documents/plan`)).body).toBe(MESSAGE);
    expect((await runsOn(taskId)).map((row) => row.runId)).toContain(runId);
    // Nothing of the refused delete is recorded as done.
    expect((await server.api<Json[]>("read activity", "GET", `/issues/${taskId}/activity`)).map((row) => row.action)).not.toContain("issue.deleted");
  }, 300_000);

  it("RED on base: a run is enough to refuse, and stays with its task", async () => {
    const { taskId, runId } = await workedTask("Only a run");
    // The server writes a summary document of its own, but only after it has marked the run as ended. Wait for it, so
    // that it can't arrive between its removal and the delete. Without it, only the run is left.
    const documents = await until("the server's summary of the run", async () => {
      const rows = await server.api<Json[]>("list documents", "GET", `/issues/${taskId}/documents?includeSystem=true`);
      return rows.some((row) => row.key === "continuation-summary") && rows;
    });
    for (const { key } of documents) await server.api("delete document", "DELETE", `/issues/${taskId}/documents/${key}`);
    const refused = await asAgent("DELETE", `/issues/${taskId}`);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(refused.body.details).toEqual({ code: "task_record_kept", kept: ["runs"] });
    expect((await runsOn(taskId)).map((row) => row.runId)).toContain(runId);
  }, 300_000);

  it.each([
    ["messages", say], ["cards", ask], ["files", attach], ["documents", writeDocument], ["workProducts", addWorkProduct],
  ] as const)("RED on base: one record is enough to refuse (%s)", async (kind, leave) => {
    const taskId = await openTask(`Only ${kind}`);
    await leave(taskId);
    const refused = await agentDeletes(taskId);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(refused.body.details).toEqual({ code: "task_record_kept", kept: [kind] });
    expect(await status(`/issues/${taskId}`)).toBe(200);
  }, 120_000);

  it("control: an agent can still delete a task with nothing on it", async () => {
    const taskId = await openTask("Made by mistake");
    const deleted = await asAgent("DELETE", `/issues/${taskId}`);
    expect(deleted.status, JSON.stringify(deleted.body)).toBe(200);
    expect(await status(`/issues/${taskId}`)).toBe(404);
  }, 60_000);

  it("control: a person's own delete works as before", async () => {
    const taskId = await openTask("A person's task");
    await say(taskId);
    await server.api("delete task", "DELETE", `/issues/${taskId}`);
    expect(await status(`/issues/${taskId}`)).toBe(404);
  }, 60_000);
});
