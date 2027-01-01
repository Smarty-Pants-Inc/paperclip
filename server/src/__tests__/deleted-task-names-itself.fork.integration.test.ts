import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { processAgent, startServer, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// A person deletes a task. Afterwards the company's activity must still say who deleted which task, and must neither
// list nor name the deletion of a task that others could not read. The real server runs as its own process and is asked
// only through its HTTP API: a person as the local board, who may read everything here, and an agent with its own API
// key, who reads no private task. Before the change every case marked RED fails: the dashboard's list has no deletion,
// and the Activity page no number. A deleted task is named by its number only: its title is gone with it.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("the activity after a task's delete, on the running server", () => {
  let server: Server;
  let companyId: string;
  let chatAgentId: string;
  let agentId: string;
  let agentKey: string;

  beforeAll(async () => {
    server = await startServer(WITHOUT_PERIODIC_RECOVERY);
    companyId = (await server.api<Json>("create company", "POST", "/companies", { name: "Deleted tasks" })).id;
    // A company's first agent reads what its owner reads. The one asked here is a later one.
    chatAgentId = await processAgent(server, companyId, "First agent", "true");
    agentId = await processAgent(server, companyId, "Another reader", "true");
    agentKey = (await server.api<Json>("create agent key", "POST", `/agents/${agentId}/keys`, { name: "test" })).token;
    expect(agentKey).toBeTruthy();
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  type Reader = "person" | "agent";
  async function read(reader: Reader, path: string): Promise<string> {
    const response = await fetch(`${server.base}/api${path}`, { headers: reader === "agent" ? { authorization: `Bearer ${agentKey}` } : {} });
    const text = await response.text();
    expect(response.status, `${reader} ${path}: ${text.slice(0, 200)}`).toBe(200);
    return text;
  }
  /** What the dashboard's "Recent activity" reads, and what the Activity page reads. */
  const dashboard = (reader: Reader) => read(reader, `/companies/${companyId}/activity?limit=500`);
  const activityPage = (reader: Reader) => read(reader, `/companies/${companyId}/audit/agent-actions?actorScope=all&limit=200`);
  const create = (body: Json) => server.api<Json>("create task", "POST", `/companies/${companyId}/issues`, { status: "backlog", ...body });
  const remove = (task: Json) => server.api("delete task", "DELETE", `/issues/${task.id}`);
  const deletionIn = (rows: Json[], task: Json) => rows.filter((row) => row.entityId === task.id && row.action === "issue.deleted");

  it.each(["person", "agent"] as const)("RED on base: says who deleted which task, for the %s", async (reader) => {
    const task = await create({ title: `April figures for a ${reader}` });
    expect(task.identifier).toBeTruthy();
    await remove(task);

    const listed = (JSON.parse(await dashboard(reader)) as Json[]).filter((row) => row.entityId === task.id);
    // Only the deletion: what happened on the task before went with it.
    expect(listed).toMatchObject([{ action: "issue.deleted", actorType: "user", actorName: "Board",
      details: { issueIdentifier: task.identifier } }]);
    expect(listed[0]!.details).not.toHaveProperty("issueTitle");

    expect(deletionIn((JSON.parse(await activityPage(reader)) as Json).items, task)).toMatchObject([{ actorType: "user",
      entity: { issue: { id: task.id, identifier: task.identifier, title: null, deleted: true } } }]);
    for (const text of [await dashboard(reader), await activityPage(reader)]) expect(text).not.toContain(task.title);
  }, 60_000);

  it("RED on base: names the task in the export of the audit", async () => {
    const task = await create({ title: "May figures" });
    await remove(task);
    const line = (await read("person", `/companies/${companyId}/audit/agent-actions.csv?actorScope=all`)).split("\r\n")
      .find((row) => row.includes("issue.deleted") && row.includes(task.id));
    expect(line).toContain(`,${task.identifier},`);
    expect(line).not.toContain(task.title);
  }, 60_000);

  const closed: Array<[string, (title: string) => Promise<Json>]> = [
    ["a private task", (title) => create({ title, visibility: "private" })],
    ["a task in a private project", async (title) => {
      const project = await server.api<Json>("create project", "POST", `/companies/${companyId}/projects`, { name: "Closed", visibility: "private" });
      return create({ title, projectId: project.id });
    }],
    ["a sub-task of a private task", async (title) => {
      const parent = await create({ title: "Closed parent", visibility: "private" });
      return server.api<Json>("create sub-task", "POST", `/issues/${parent.id}/children`, { title, status: "backlog" });
    }],
    ["a person's chat", async (title) => {
      const chat = await server.api<Json>("open chat", "POST", `/companies/${companyId}/chats/${chatAgentId}`, {});
      return server.api<Json>("name chat", "PATCH", `/issues/${chat.id}`, { title });
    }],
  ];
  it.each(closed)("does not list the deletion of %s, and names it nowhere", async (kind, make) => {
    const title = `Not for others: ${kind}`;
    const task = await make(title);
    await remove(task);
    for (const reader of ["person", "agent"] as const) {
      const listed = await dashboard(reader);
      const page = await activityPage(reader);
      for (const text of [listed, page]) {
        expect(text).not.toContain(title);
        expect(text).not.toContain(`"${task.identifier}"`);
      }
      expect((JSON.parse(listed) as Json[]).filter((row) => row.entityId === task.id)).toEqual([]);
      // The Activity page keeps its entry as before, without a number.
      expect(deletionIn((JSON.parse(page) as Json).items, task)).toMatchObject([{ details: null, entity: { issue: null } }]);
    }
  }, 60_000);

  it("names no task that turns private while its delete is on the way", async () => {
    const task = await create({ title: "Open a moment ago" });
    // The write that a person's change makes, held open until the delete waits behind it. A real request can't be held there.
    let release!: () => void;
    const released = new Promise<void>((resolve) => { release = resolve; });
    let written!: () => void;
    const writing = new Promise<void>((resolve) => { written = resolve; });
    const change = server.db.transaction(async (tx) => {
      await tx.execute(sql`update issues set visibility = 'private', privacy_root_issue_id = id, title = 'Closed by now' where id = ${task.id}`);
      written();
      await released;
    });
    try {
      await writing;
      const deleted = remove(task);
      await until("the delete to wait for the change", async () => {
        const [row] = await server.db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity where wait_event_type = 'Lock'`);
        return row!.n > 0;
      }, 30_000, 50);
      release();
      await deleted;
    } finally {
      release();
      await change;
    }
    for (const reader of ["person", "agent"] as const) {
      for (const text of [await dashboard(reader), await activityPage(reader)]) {
        expect(text).not.toContain("Open a moment ago");
        expect(text).not.toContain("Closed by now");
        expect(text).not.toContain(`"${task.identifier}"`);
      }
      expect(deletionIn(JSON.parse(await dashboard(reader)), task)).toEqual([]);
    }
  }, 60_000);

  it("keeps the number in the record of a deletion, and no title", async () => {
    const task = await create({ title: "Words that should be gone" });
    await remove(task);
    const [stored] = await server.db.execute<{ details: Json }>(sql`select details from activity_log where action = 'issue.deleted' and entity_id = ${task.id}`);
    expect(stored?.details).toEqual({ parentId: null, issueIdentifier: task.identifier });
  }, 60_000);

  it("does not list the deletion of a task without a number", async () => {
    const task = await create({ title: "Old note" });
    // No route makes a task without a number; older ones exist.
    await server.db.execute(sql`update issues set identifier = null where id = ${task.id}`);
    await remove(task);
    expect(deletionIn(JSON.parse(await dashboard("agent")), task)).toEqual([]);
    expect(await activityPage("agent")).not.toContain("Old note");
  }, 60_000);

  it("does not list the deletion of a quarantined task", async () => {
    const task = await create({ title: "Not promoted yet" });
    // Only a low-trust agent's own run makes such a task.
    await server.db.execute(sql`update issues set source_trust = '{"preset":"low_trust_review","disposition":"quarantined"}'::jsonb where id = ${task.id}`);
    await remove(task);
    expect(await dashboard("agent")).not.toContain("Not promoted yet");
    expect(deletionIn(JSON.parse(await dashboard("person")), task)).toEqual([]);
  }, 60_000);

  it("control: a task that stays keeps its entries and its name", async () => {
    const task = await create({ title: "June figures" });
    expect((JSON.parse(await dashboard("agent")) as Json[]).filter((row) => row.entityId === task.id).map((row) => row.action)).toContain("issue.created");
    const [made] = ((JSON.parse(await activityPage("agent")) as Json).items as Json[]).filter((row) => row.entityId === task.id);
    expect(made?.entity.issue).toEqual({ id: task.id, identifier: task.identifier, title: task.title });
  }, 60_000);
});
