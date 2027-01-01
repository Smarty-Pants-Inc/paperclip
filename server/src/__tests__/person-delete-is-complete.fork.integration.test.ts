import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { processAgent, startServer, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// What a person deletes is gone at once. The real server runs as its own process; a person acts on it through its HTTP API as the
// local board. Before the change, both cases marked RED fail: the agent works on, and the log keeps the message's words.
const support = await getEmbeddedPostgresTestSupport();
const MESSAGE = "Please keep the April figures.";
const FILE = "april,42\n";

describe.skipIf(!support.supported)("a person's delete, on the running server", () => {
  let server: Server;
  let companyId: string;

  beforeAll(async () => {
    server = await startServer(WITHOUT_PERIODIC_RECOVERY);
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "Person delete" })).id;
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  const status = async (url: string) => (await fetch(`${server.base}/api${url}`)).status;
  /** A task with no assignee: no message or card starts a run on it, so it holds only what a case leaves there. */
  async function openTask(title: string) {
    return (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title, status: "backlog" })).id as string;
  }
  const say = (taskId: string) => server.api<Json>("post message", "POST", `/issues/${taskId}/comments`, { body: MESSAGE });
  async function attach(taskId: string) {
    const form = new FormData();
    form.append("file", new Blob([FILE], { type: "text/plain" }), "april.txt");
    const response = await fetch(`${server.base}/api/companies/${companyId}/issues/${taskId}/attachments`, { method: "POST", body: form });
    expect(response.status, await response.clone().text()).toBe(201);
    return await response.json() as Json;
  }

  /** The activity rows that still hold the message's words, read from the database: a deleted task's rows are on no page. */
  async function rowsWithText(taskId: string) {
    return (await server.db.select({ action: activityLog.action, details: activityLog.details }).from(activityLog).where(eq(activityLog.entityId, taskId)))
      .filter((row) => JSON.stringify(row.details ?? {}).includes(MESSAGE)).map((row) => row.action);
  }
  const personDeletes = async (url: string) => (await fetch(`${server.base}/api${url}`, { method: "DELETE" })).status;

  it("RED on base: a person's delete of a task stops the agent at work on it, and no text of it is left", async () => {
    const beat = path.join(server.agentDir, "beat"), beats = () => Number(readFileSync(beat, "utf8"));
    const worker = await processAgent(server, companyId, "Busy agent", `i=0; while [ $i -lt 240 ]; do i=$((i+1)); echo $i > '${beat}'; sleep 0.5; done`);
    const taskId = (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title: "At work", status: "todo", assigneeAgentId: worker })).id;
    await until("the agent to work", async () => existsSync(beat));
    const file = await attach(taskId);
    await say(taskId);
    expect(await rowsWithText(taskId)).toEqual(["issue.comment_added"]);
    expect(await personDeletes(`/issues/${taskId}`)).toBe(200);
    expect(await status(`/issues/${taskId}`)).toBe(404);
    expect(await status(`/attachments/${file.id}/content`)).toBe(404);
    expect(await rowsWithText(taskId)).toEqual([]);
    await until("the agent to stop", async () => { const seen = beats(); await new Promise((done) => setTimeout(done, 2_000)); return beats() === seen; }, 30_000);
  }, 300_000);

  it("RED on base: a person's delete of a message takes its words out of the activity log, and only its own", async () => {
    const taskId = await openTask("Two messages"), first = await say(taskId);
    await say(taskId);
    expect(await personDeletes(`/issues/${taskId}/comments/${first.id}`)).toBe(200);
    expect(await rowsWithText(taskId)).toEqual(["issue.comment_added"]);
  }, 60_000);
});
