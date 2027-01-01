import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import {
  agents, heartbeatRuns, issueRelations, issues, issueThreadInteractions,
} from "@paperclipai/db";
import { formatTaskNextMove } from "../../../ui/src/lib/task-status-presentation.js";
import { boardHttp, issueApi } from "./helpers/authenticated-routes.fork.js";
import { meterDatabaseStatements } from "./helpers/database-statement-meter.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("Task list next move", () => {
  const ctx = useEmbeddedPostgres("list-next-move-");
  const monday = "2031-01-06T12:00:00.000Z";
  let board: Awaited<ReturnType<typeof boardHttp>>;
  let path: string;
  let privateId: string;
  let questionId: string;

  beforeAll(async () => {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Task list");
    board = await boardHttp(ctx.db, userId, issueApi(ctx.db));
    path = `/api/companies/${companyId}/issues?includeNextMove=true`;
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name: "Layout", status: "active", adapterType: "process",
    }).returning();
    async function task(title: string, fields: Partial<typeof issues.$inferInsert> = {}) {
      const [row] = await ctx.db.insert(issues).values({
        companyId, title, status: "todo", createdByUserId: userId, ...fields,
      }).returning();
      return row!;
    }
    const assigned = { assigneeAgentId: agent!.id, status: "in_progress" };
    for (const status of ["queued", "running"]) {
      const row = await task(status, assigned);
      const [run] = await ctx.db.insert(heartbeatRuns).values({
        companyId, agentId: agent!.id, issueId: row.id, status, startedAt: status === "running" ? new Date() : null,
      }).returning();
      await ctx.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, row.id));
    }
    const question = await task("Question", { ...assigned, status: "blocked" });
    const [card] = await ctx.db.insert(issueThreadInteractions).values({
      companyId, issueId: question.id, kind: "ask_user_questions", addresseeUserId: userId,
      createdByAgentId: agent!.id, effectiveResolverPolicy: "human_only",
      payload: { version: 1, questions: [{ id: "size", prompt: "Which size?", selectionMode: "single",
        options: [{ id: "small", label: "Small" }, { id: "large", label: "Large" }] }] },
    }).returning();
    questionId = card!.id;
    await task("Review", { status: "in_review", assigneeUserId: userId });
    await task("Watch", { ...assigned, monitorNextCheckAt: new Date(monday),
      executionPolicy: { mode: "normal", commentRequired: true, stages: [], monitor: { nextCheckAt: monday, notes: "Recheck" } } });
    await task("Finished", { ...assigned, status: "done", completedAt: new Date(monday) });
    await task("Open");
    privateId = randomUUID();
    const owner = randomUUID();
    const hidden = await task("Private draft", { id: privateId, identifier: "HIDDEN-123", visibility: "private",
      privacyRootIssueId: privateId, createdByUserId: owner, responsibleUserId: owner });
    for (const [title, dependency] of [["Waiting", await task("The plan")], ["Restricted", hidden]] as const) {
      const root = await task(title, { ...assigned, status: "blocked" });
      await ctx.db.insert(issueRelations).values({ companyId, issueId: dependency.id, relatedIssueId: root.id, type: "blocks" });
    }
  });

  const cases = [
    ["Question", { kind: "answer", name: "Board reader" }, "Needs Board reader’s answer"],
    ["Review", { kind: "review", name: "Board reader" }, "Needs Board reader’s review"],
    ["running", { kind: "working", name: "Layout" }, "Layout is on it"],
    ["queued", { kind: "queued", name: "Layout" }, "Layout is waiting for a turn"],
    ["Waiting", { kind: "dependency", title: "The plan" }, "Waits for The plan"],
    ["Watch", { kind: "monitor", at: monday }, "Looks again on Monday"],
    ["Finished", { kind: "done", at: monday }, "Done on Monday"],
    ["Open", { kind: "unassigned" }, "Nobody has it yet"],
  ] as const;
  it.each(cases)("projects %s from each list shape", async (title, expected, words) => {
    for (const view of ["index", "rows", "compact", "full"]) {
      const res = await board.get(path).query(view === "full" ? {} : { view }).expect(200);
      const row = res.body.find((item: { title: string }) => item.title === title);
      expect(row.nextMove, view).toEqual(expected);
      expect(formatTaskNextMove(row.nextMove, "UTC")).toBe(words);
    }
  });

  it("names no task the reader cannot open", async () => {
    await board.get(`/api/issues/${privateId}`).expect(404);
    const res = await board.get(path).query({ view: "rows" }).expect(200);
    for (const secret of [privateId, "HIDDEN-123", "Private draft"]) expect(res.text).not.toContain(secret);
    const row = res.body.find((item: { title: string }) => item.title === "Restricted");
    expect(row.nextMove).toEqual({ kind: "dependency", title: null });
    expect(formatTaskNextMove(row.nextMove)).toBe("Waits for another task");
  });

  it("drops a settled question on the next list read", async () => {
    const read = async () => (await board.get(path).query({ view: "index" }).expect(200)).body
      .find((item: { title: string }) => item.title === "Question").nextMove;
    expect(await read()).toEqual({ kind: "answer", name: "Board reader" });
    await ctx.db.update(issueThreadInteractions).set({ status: "answered", resolvedAt: new Date() })
      .where(eq(issueThreadInteractions.id, questionId));
    expect(await read()).toEqual({ kind: "waiting" });
  });

  it("bounds list queries for two hundred assigned tasks", async () => {
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Large list");
    const client = await boardHttp(ctx.db, userId, issueApi(ctx.db));
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name: "Design", status: "active", adapterType: "process",
    }).returning();
    await ctx.db.insert(issues).values(Array.from({ length: 200 }, (_, i) => ({
      companyId, title: `Layout ${i}`, status: "todo", assigneeAgentId: agent!.id,
    })));
    const meter = meterDatabaseStatements(ctx.db, ctx.connectionString);
    try {
      const list = async (limit: number, includeNextMove = true) => {
        const before = meter.read();
        const res = await client.get(`/api/companies/${companyId}/issues`).query({ view: "index", limit, ...(includeNextMove ? { includeNextMove } : {}) }).expect(200);
        const after = meter.read();
        expect(res.body).toHaveLength(limit);
        return { statements: after.statements - before.statements, waits: after.waits - before.waits, rows: res.body };
      };
      await list(200, false); // Warm the board session before comparing database reads.
      const plain = await list(200, false);
      expect(plain.rows[0]).not.toHaveProperty("nextMove");
      const small = await list(5);
      const large = await list(200);
      expect(small.statements).toBeGreaterThan(0);
      expect(large.statements).toBeLessThanOrEqual(plain.statements + 1);
      // The large page uses one additional narrow candidate query.
      expect(large.statements).toBeLessThanOrEqual(small.statements + 1);
      expect(large.waits).toBeLessThanOrEqual(small.waits + 1);
      for (const row of large.rows) expect(row.nextMove).toEqual({ kind: "assigned", name: "Design" });
    } finally {
      meter.uninstall();
    }
  });
});
