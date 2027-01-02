// Fork: a person's edit or cancellation of a task and its log entry are saved in one transaction, so that their agent can't
// answer in between. The entry still says everything it said when it was written after the edit, there is one, and
// PostgreSQL may end the save as the victim of a deadlock. Real task routes and PostgreSQL; the victim is played by a trigger.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { beforeAll, expect, it } from "vitest";
import { activityLog, agents, authUsers, issueComments, issues, projects, projectWorkspaces } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres, type SeededCompany } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("the log entry of a person's edit of a task", () => {
  const ctx = useEmbeddedPostgres("person-edit-entry-");
  let org: SeededCompany;
  let http: ReturnType<typeof routeApp>;

  beforeAll(async () => {
    org = await seedCompanyWithBoardAccess(ctx.db, "Edits");
    await ctx.db.insert(authUsers).values({ id: org.userId, name: "Avery Example", email: `${org.userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    http = routeApp(ctx.db, org.actor, issueRoutes);
  }, 60_000);

  type Task = { id: string; identifier: string };
  const task = async (values: Record<string, unknown> = {}): Promise<Task> =>
    (await request(http).post(`/api/companies/${org.companyId}/issues`).send({ title: `Report ${randomUUID()}`, status: "todo", ...values }).expect(201)).body;
  const patch = async (id: string, body: Record<string, unknown>) => {
    const response = await request(http).patch(`/api/issues/${id}`).send(body);
    expect(response.status, response.text).toBe(200);
    return response.body;
  };
  const entries = async (id: string, action = "issue.updated") => (await ctx.db.select({ details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.companyId, org.companyId), eq(activityLog.entityId, id), eq(activityLog.action, action)))
    .orderBy(asc(activityLog.createdAt))).map(row => row.details as Record<string, any>);
  /** The one entry of an edit of a task that nobody edited before. */
  const entryOf = async (id: string) => {
    const found = await entries(id);
    expect(found).toHaveLength(1);
    return found[0]!;
  };
  const row = async (id: string) => (await ctx.db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const ids = (tasks: Array<{ id: string }> | undefined) => tasks?.map(({ id }) => id);

  it.each([["the text", {}], ["the text, with a cancellation,", { status: "cancelled" }]])("names the task that %s adds", async (_what, also) => {
    const other = await task(), edited = await task();
    await patch(edited.id, { description: `Waits for ${other.identifier}.`, ...also });
    const entry = await entryOf(edited.id);
    expect(entry.addedReferencedIssues).toEqual([expect.objectContaining({ id: other.id, identifier: other.identifier })]);
    expect(entry.removedReferencedIssues).toBeUndefined();
  });

  it("names the task that a new text no longer mentions, and not the ones that the title and a comment still name", async () => {
    const [removed, titled, commented] = [await task(), await task(), await task()];
    const edited = await task({ title: `Follows ${titled.identifier}`, description: `Waits for ${removed.identifier}.` });
    await request(http).post(`/api/issues/${edited.id}/comments`).send({ body: `See ${commented.identifier} and ${titled.identifier}.` }).expect(201);
    await patch(edited.id, { description: `Waits for nothing. ${edited.identifier}` });
    const entry = await entryOf(edited.id);
    expect(ids(entry.removedReferencedIssues)).toEqual([removed.id]);
    expect(entry.addedReferencedIssues).toBeUndefined();
    expect(JSON.stringify(entry)).not.toMatch(new RegExp(`${titled.id}|${commented.id}`));
  });

  it("says that the comment reopened a done task", async () => {
    const edited = await task({ status: "done" });
    await patch(edited.id, { title: "Report, second part", comment: "One more thing.", reopen: true });
    expect(await entryOf(edited.id)).toMatchObject({ status: "todo", source: "comment", reopened: true, reopenedFrom: "done" });
    expect(await row(edited.id)).toMatchObject({ title: "Report, second part", status: "todo" });
  });

  it("names the workspaces that the edit moved the task between", async () => {
    const [project] = await ctx.db.insert(projects).values({ companyId: org.companyId, name: "Harbour" }).returning();
    const [from, to] = await ctx.db.insert(projectWorkspaces).values(["North", "South"].map((name, index) =>
      ({ companyId: org.companyId, projectId: project!.id, name, cwd: `/tmp/${name}`, isPrimary: index === 0 }))).returning();
    const edited = await task({ projectId: project!.id, projectWorkspaceId: from!.id });
    await patch(edited.id, { title: "Paint the mole", projectWorkspaceId: to!.id });
    expect((await entryOf(edited.id)).workspaceChange).toMatchObject({ from: { projectWorkspaceId: from!.id, label: "North" },
      to: { projectWorkspaceId: to!.id, label: "South" } });
  });

  // The first write of the edit, or of its entry, ends as a deadlock victim. A sequence keeps its count over the rollback.
  it.each([
    ["an edit of the text", "issues", {}], ["an edit of the text", "activity_log", {}],
    ["a cancellation", "issues", { status: "cancelled" }], ["a cancellation", "activity_log", { status: "cancelled" }],
    ["a cancellation with a comment and its data", "activity_log", { status: "cancelled", comment: "Not needed.", commentKvLabels: { why: "plan" } }],
  ] as const)("is saved once, with %s, after PostgreSQL ends the first write to %s", async (_what, table, also) => {
    const other = await task(), parent = await task(), edited = await task({ parentId: parent.id });
    // Fixture: a low-trust task, whose stop the server itself tells the task above.
    await ctx.db.update(issues).set({ executionPolicy: { trustPreset: "low_trust_review" } as never }).where(eq(issues.id, edited.id));
    const name = `victim_${randomUUID().replaceAll("-", "")}`;
    await ctx.db.execute(sql.raw(`create sequence ${name}`));
    await ctx.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if nextval('${name}') = 1 then raise exception 'made-up deadlock' using errcode = '40P01'; end if; return new; end $$`));
    await ctx.db.execute(sql.raw(`create trigger ${name} before ${table === "issues" ? "update on issues" : "insert on activity_log"} for each row
      when (${table === "issues" ? "new.id" : "new.action = 'issue.updated' and new.entity_id"}::text = '${edited.id}') execute function ${name}()`));
    try {
      const answer = await patch(edited.id, { description: `Waits for ${other.identifier}.`, ...also });
      expect(answer).toMatchObject({ description: `Waits for ${other.identifier}.` });
      const [tries] = await ctx.db.execute<{ n: string }>(sql.raw(`select last_value::text as n from ${name}`));
      expect(Number(tries!.n)).toBeGreaterThan(1);
    } finally {
      await ctx.db.execute(sql.raw(`drop trigger ${name} on ${table}`));
      await ctx.db.execute(sql.raw(`drop function ${name}()`));
      await ctx.db.execute(sql.raw(`drop sequence ${name}`));
    }
    const cancelled = "status" in also;
    expect(await row(edited.id)).toMatchObject({ description: `Waits for ${other.identifier}.`, status: cancelled ? "cancelled" : "todo" });
    expect(ids((await entryOf(edited.id)).addedReferencedIssues)).toEqual([other.id]);
    const comments = await ctx.db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, edited.id));
    expect(comments.map(({ body }) => body)).toEqual("comment" in also ? [also.comment] : []);
    // The parent hears of the stop once.
    expect(await ctx.db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, parent.id))).toHaveLength(cancelled ? 1 : 0);
  });

  it.each([["has one of its own, after a plain comment", {}, 2], ["says so itself, with the comment's data", { commentKvLabels: { why: "plan" } }, 1]])("says that the comment opened a task again that closed meanwhile: %s", async (_what, also, count) => {
    const [helper] = await ctx.db.insert(agents).values({ companyId: org.companyId, name: "Helper", role: "general", status: "paused", adapterType: "process" }).returning();
    const edited = await task();
    await ctx.db.update(issues).set({ assigneeAgentId: helper!.id }).where(and(eq(issues.companyId, org.companyId), eq(issues.id, edited.id)));
    let saving!: Promise<unknown>;
    // Somebody is closing the task. The edit has read it as open and waits for them.
    await ctx.db.transaction(async tx => {
      await tx.update(issues).set({ status: "done", completedAt: new Date() }).where(and(eq(issues.companyId, org.companyId), eq(issues.id, edited.id)));
      saving = patch(edited.id, { title: "Report, second part", comment: "One more thing.", ...also });
      await expect.poll(async () => (await ctx.db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`)).length,
        { timeout: 15_000 }).toBeGreaterThan(0);
    });
    await saving;
    expect(await row(edited.id)).toMatchObject({ title: "Report, second part", status: "todo" });
    const found = await entries(edited.id);
    expect([found.length, found[0]!.changes.title.to]).toEqual([count, "Report, second part"]);
    expect(found.at(-1)).toMatchObject({ source: "comment", reopened: true, reopenedFrom: "done" });
  });

  it("does not make the edit wait for a task that the new text names", async () => {
    const other = await task(), edited = await task();
    const text = `Waits for ${other.identifier}.`;
    let saving!: Promise<unknown>;
    // Somebody else is changing the named task. If they then want this one, a save that waits here is a deadlock.
    await ctx.db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, other.id)).for("update");
      saving = patch(edited.id, { description: text });
      await expect.poll(async () => (await row(edited.id)).description, { timeout: 15_000 }).toBe(text);
      expect(ids((await entryOf(edited.id)).addedReferencedIssues)).toEqual([other.id]);
    });
    await saving;
    expect(await entries(edited.id)).toHaveLength(1);
  });
});
