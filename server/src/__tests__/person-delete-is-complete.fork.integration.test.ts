import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, heartbeatRuns } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { processAgent, startServer, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// What a person deletes is gone at once. The real server runs as its own process; a person acts on it through its HTTP API as the
// local board. Before the change, both cases marked RED fail: the agent works on, and the log keeps the message's words.
const support = await getEmbeddedPostgresTestSupport();
// Every text that a case writes holds this word, so one search finds whatever is left of it.
const WORD = "April-figures";

describe.skipIf(!support.supported)("a person's delete, on the running server", () => {
  let server: Server;
  let companyId: string;

  beforeAll(async () => {
    server = await startServer(WITHOUT_PERIODIC_RECOVERY);
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "Person delete" })).id;
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  const status = async (url: string) => (await fetch(`${server.base}/api${url}`)).status;
  /** A task with no assignee: no message starts a run on it, so it holds only what a case leaves there. */
  async function task(title: string, more: Json = {}) {
    return (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title, status: "backlog", ...more })).id as string;
  }
  const say = (taskId: string, about = WORD) => server.api<Json>("post message", "POST", `/issues/${taskId}/comments`, { body: `Please keep the ${about}.` });
  async function attach(taskId: string) {
    const form = new FormData();
    form.append("file", new Blob([`${WORD},42\n`], { type: "text/plain" }), `${WORD}.txt`);
    const response = await fetch(`${server.base}/api/companies/${companyId}/issues/${taskId}/attachments`, { method: "POST", body: form });
    expect(response.status, await response.clone().text()).toBe(201);
    return (await response.json() as Json).id as string;
  }
  /** The log's rows that still hold the word, read from the database: a deleted task's rows are on no page. */
  async function rowsWithWord(taskId?: string) {
    return (await server.db.select({ action: activityLog.action, details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.companyId, companyId), taskId ? eq(activityLog.entityId, taskId) : undefined)))
      .filter((row) => JSON.stringify(row.details ?? {}).includes(WORD));
  }
  const actionsWithWord = async () => (await rowsWithWord()).map((row) => row.action);
  /** The messages and files whose words the log still has. */
  const keptOf = async (taskId: string) => (await rowsWithWord(taskId)).map((row) => row.details?.commentId ?? row.details?.attachmentId).sort();
  const personDeletes = async (url: string) => (await fetch(`${server.base}/api${url}`, { method: "DELETE" })).status;

  /** An agent whose program counts on twice a second while it's at work. */
  async function worker(name: string) {
    const beat = path.join(server.agentDir, name.replace(/ /g, "-"));
    const id = await processAgent(server, companyId, name, `i=0; while [ $i -lt 240 ]; do i=$((i+1)); echo $i > '${beat}'; sleep 0.5; done`);
    const beats = () => existsSync(beat) ? Number(readFileSync(beat, "utf8")) : 0;
    return { id, begun: () => until(`${name} to work`, async () => beats() > 0),
      isAtWork: async () => { const seen = beats(); await new Promise((done) => setTimeout(done, 2_000)); return beats() !== seen; } };
  }

  it("RED on base: a person's delete of a task stops the agent at work on it, and none of its words is left", async () => {
    const agent = await worker("Busy agent"), other = await worker("Agent on another task");
    await task("Another task", { status: "todo", assigneeAgentId: other.id });
    const taskId = await task(`Keep the ${WORD}`, { status: "todo", assigneeAgentId: agent.id, description: `About the ${WORD}` });
    await Promise.all([agent.begun(), other.begun()]);
    await server.api("change task", "PATCH", `/issues/${taskId}`, { title: `Keep all ${WORD}`, description: `All about the ${WORD}` });
    await server.api("write document", "PUT", `/issues/${taskId}/documents/plan`, { title: `Plan for ${WORD}`, format: "markdown", body: WORD });
    const file = await attach(taskId);
    await say(taskId);
    expect(await actionsWithWord()).toEqual(expect.arrayContaining(["issue.attachment_added", "issue.comment_added", "issue.created", "issue.document_created", "issue.updated"]));

    expect(await personDeletes(`/issues/${taskId}`)).toBe(200);
    expect([await status(`/issues/${taskId}`), await status(`/attachments/${file}/content`)]).toEqual([404, 404]);
    expect([await agent.isAtWork(), await other.isAtWork()]).toEqual([false, true]);
    expect(await actionsWithWord()).toEqual([]);
    // The run is kept, and it says what it was: a person's Stop.
    const runs = await server.db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent.id));
    expect(runs).toMatchObject([{ status: "cancelled", result: { cancelledByActorType: "user" } }]);
    expect(runs[0]!.result).not.toHaveProperty("interruptionSource");
  }, 300_000);

  it("RED on base: a delete that is refused leaves the agent at work", async () => {
    const agent = await worker("Agent with a private subtask");
    const taskId = await task("Has a private subtask", { status: "todo", assigneeAgentId: agent.id });
    await agent.begun();
    const subtask = await task("Private subtask", { parentId: taskId, visibility: "private" });
    expect(await personDeletes(`/issues/${taskId}`)).toBe(409);
    expect(await agent.isAtWork()).toBe(true);
    expect([await personDeletes(`/issues/${subtask}`), await personDeletes(`/issues/${taskId}`)]).toEqual([200, 200]);
    expect(await agent.isAtWork()).toBe(false);
  }, 300_000);

  it("RED on base: a person's delete of a message or a file takes its words out of the log, and only its own, however the address spells the ids", async () => {
    const taskId = await task("Two of each"), gone = [(await say(taskId)).id as string, await attach(taskId.toUpperCase())];
    const kept = [(await say(taskId)).id as string, await attach(taskId)];
    expect(await keptOf(taskId)).toEqual([...gone, ...kept].sort());
    expect(await personDeletes(`/issues/${taskId}/comments/${gone[0]!.toUpperCase()}`)).toBe(200);
    expect(await keptOf(taskId)).toEqual([gone[1], ...kept].sort());
    expect(await personDeletes(`/attachments/${gone[1]!.toUpperCase()}`)).toBe(200);
    expect(await keptOf(taskId)).toEqual([...kept].sort());
  }, 60_000);
});
