import { writeFileSync } from "node:fs";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { sql } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { ended, nativeAgent, nativeBinaries, runsOf, startServer, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// A person deletes tasks that a real agent has worked on or is working on. The real server and the real runner daemon run as
// their own processes, with the repository's deterministic Codex fixture as the provider. Before the change every such delete
// was refused (409): the records of a native run held the task's row. Those records have to stay.
const support = await getEmbeddedPostgresTestSupport();
const RECORDS = ["completion_contracts", "native_run_results", "native_run_finalizations", "work_assessments", "status_decisions", "status_decision_effects"];

describe.skipIf(!support.supported || !nativeBinaries)("a person deletes a task that an agent works on", () => {
  let server: Server;
  let companyId: string;
  let agent: string;

  beforeAll(async () => {
    server = await startServer(WITHOUT_PERIODIC_RECOVERY);
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "Worked tasks" })).id;
    agent = await nativeAgent(server, companyId, "Native agent");
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  const task = async (title: string, more: Json = { status: "todo", assigneeAgentId: agent }) =>
    (await server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title, ...more })).id as string;
  const personDeletes = async (taskId: string) => (await fetch(`${server.base}/api/issues/${taskId}`, { method: "DELETE" })).status;
  const read = async (taskId: string) => { const response = await fetch(`${server.base}/api/issues/${taskId}`); return { status: response.status, body: await response.json() as Json }; };
  const firstRun = (taskId: string) => until("a run", async () => (await runsOf(server, companyId, taskId))[0]);
  /** How many records of each kind the task's runs have left behind. */
  async function records(taskId: string) {
    const counted: Json = {};
    for (const table of RECORDS) counted[table] = Number((await server.db.execute<Json>(sql`select count(*) as n from ${sql.identifier(table)} where issue_id = ${taskId}`))[0]!.n);
    return counted;
  }
  const phases = async (taskId: string) =>
    (await server.db.execute<Json>(sql`select phase, lease_owner from native_run_finalizations where issue_id = ${taskId}`)).map((row) => [row.phase, row.lease_owner]);

  it("RED on base: a finished one goes, and every record of its run stays", async () => {
    const taskId = await task("Finished work"), run = await ended(server, companyId, taskId, (await firstRun(taskId)).id);
    await until("the run to be saved", async () => (await phases(taskId))[0]?.[0] === "committed");
    const before = await records(taskId);
    expect(Object.values(before).every((count) => Number(count) > 0), JSON.stringify(before)).toBe(true);
    expect(await personDeletes(taskId)).toBe(200);
    expect((await read(taskId)).status).toBe(404);
    expect(await records(taskId)).toEqual(before);
    expect((await runsOf(server, companyId, taskId)).map(({ id, status }) => [id, status])).toEqual([[run.id, "succeeded"]]);
  }, 300_000);

  it("RED on base: one in the middle of a turn goes once its agent has stopped, and the agent takes the next task", async () => {
    writeFileSync(path.join(server.providerDir, "CAPACITY"), "");
    const taskId = await task("In the middle");
    await until("the agent's turn", async () => server.providerLog().includes("holds its turn"));
    expect(await personDeletes(taskId)).toBe(200);
    expect((await read(taskId)).status).toBe(404);
    expect((await runsOf(server, companyId, taskId)).map((run) => run.status)).toEqual(["cancelled"]);
    expect(await phases(taskId)).toEqual([["terminal_failure", null]]);
    const next = await task("The next one");
    expect((await ended(server, companyId, next, (await firstRun(next)).id)).status).toBe("succeeded");
  }, 300_000);

  it("RED on base: a subtask stays, as a task of its own", async () => {
    const taskId = await task("Above", { status: "backlog" }), subtask = await task("Below", { status: "backlog", parentId: taskId });
    expect(await personDeletes(taskId)).toBe(200);
    expect(await read(subtask)).toMatchObject({ status: 200, body: { title: "Below", parentId: null } });
  }, 60_000);
});
