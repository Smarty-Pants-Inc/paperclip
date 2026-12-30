import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "../__tests__/helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness } from "../__tests__/helpers/issue-queued-comments-harness.js";
import { heartbeatService } from "./heartbeat.js";
import { issueService } from "./issues.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("writing on another task of the same agent", () => {
  const h = createIssueQueuedCommentsHarness("paperclip-other-task-write-");
  const owner = "queue-owner";

  async function tasks(issuePrefix = "TSK") {
    const { db } = h;
    const companyId = randomUUID(), agentId = randomUUID(), a = randomUUID(), b = randomUUID();
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: "owner@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companies).values({ id: companyId, name: "Tasks", issuePrefix, defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner, membershipRole: "operator", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "running", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('received')"], cwd: process.cwd() }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 2 } } });
    await db.insert(issues).values([a, b].map(id => ({ id, companyId, title: id, status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, createdByUserId: owner, responsibleUserId: owner })));
    const run = async (issueId: string | null) => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, status: "running", startedAt: new Date(),
        invocationSource: "on_demand", responsibleUserId: owner, contextSnapshot: issueId ? { issueId, taskId: issueId } : {} });
      return id;
    };
    const read = () => db.select().from(issues).where(eq(issues.id, b)).then(rows => rows[0]);
    return { db, companyId, agentId, a, b, run, read, svc: issueService(db) };
  }

  it("saves B's priority and starts a turn for a person's message while A is still running", async () => {
    const { db, companyId, agentId, a, b, run, read } = await tasks();
    const writer = await run(a);
    const patch = await request(h.app(companyId, owner, { agentId, runId: writer })).patch(`/api/issues/${b}`).send({ priority: "high" });
    expect(patch.status, JSON.stringify(patch.body)).toBe(200);
    expect(await read()).toMatchObject({ priority: "high", checkoutRunId: null, executionRunId: null });

    const message = await request(h.app(companyId)).post(`/api/issues/${b}/comments`).send({ body: "Please check April too." });
    expect(message.status, JSON.stringify(message.body)).toBe(201);
    // The comment route sends its wake asynchronously, after saving the message.
    await expect.poll(async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, b)))
      .find(row => row.contextSnapshot?.wakeCommentId === message.body.id)?.startedAt, { timeout: 10_000 }).toBeInstanceOf(Date);
    await heartbeatService(db).drainActiveRunExecutions();
    const [other] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, writer));
    expect(other?.status).toBe("running");
  });

  // Delay delivery of the first non-transactional issue read, not the terminal-lock clears.
  // The query and the intervening change both run against PostgreSQL.
  async function afterInitialRead<T>(change: () => Promise<void>, check: () => Promise<T>) {
    const client = h.db.$client, unsafe = client.unsafe;
    let changed = false;
    client.unsafe = function (...args: Parameters<typeof unsafe>) {
      const query = unsafe.apply(client, args);
      if (args[0].includes('from "issues"')) {
        client.unsafe = unsafe;
        const values = query.values.bind(query);
        Object.assign(query, { values: async () => {
          const rows = await values();
          await change();
          changed = true;
          return rows;
        } });
      }
      return query;
    } as typeof unsafe;
    try {
      return await check();
    } finally {
      client.unsafe = unsafe;
      expect(changed).toBe(true);
    }
  }

  it("refuses the write if B's own run claims it after the initial free read", async () => {
    const { db, agentId, a, b, run, read, svc } = await tasks();
    const writer = await run(a), own = await run(b);
    let decision: Promise<unknown> | undefined;
    let waitedForClaim = false;
    await db.transaction(async tx => {
      let claimed = false;
      await afterInitialRead(async () => {
        await tx.update(issues).set({ checkoutRunId: own, executionRunId: own, executionLockedAt: new Date() }).where(eq(issues.id, b));
        claimed = true;
      }, async () => {
        let finished = false;
        decision = svc.assertCheckoutOwner(b, agentId, writer).then(result => result, error => error).finally(() => { finished = true; });
        await expect.poll(async () => {
          if (finished) return true;
          if (!claimed) return false;
          const waiters = await tx.execute(sql`select 1 from pg_locks
            where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`);
          waitedForClaim = waiters.length > 0;
          return waitedForClaim;
        }, { timeout: 5_000 }).toBe(true);
      });
    });
    expect(await decision).toMatchObject({ status: 409, details: { checkoutRunId: own, executionRunId: own } });
    expect(waitedForClaim).toBe(true);
    expect(await read()).toMatchObject({ checkoutRunId: own, executionRunId: own });
  });

  // Let another request finish after A's permission commits, before A can save.
  // Neither transaction's result nor the issue data is simulated.
  async function competingEdits(first: "B" | "C", winning: Record<string, unknown>, late: Record<string, unknown>) {
    const { db, companyId, agentId, a, b, run, read, svc } = await tasks();
    const writer = await run(a);
    const patch = (runId: string, fields: Record<string, unknown>) =>
      request(h.app(companyId, owner, { agentId, runId })).patch(`/api/issues/${b}`).send(fields);
    const transaction = db.transaction.bind(db);
    let winner: string | undefined;
    db.transaction = async (work, ...args) => {
      const result = await transaction(work, ...args);
      if (result && typeof result === "object" && "id" in result && result.id === b &&
          "checkoutRunId" in result && result.checkoutRunId === null &&
          "executionRunId" in result && result.executionRunId === null) {
        db.transaction = transaction;
        if (first === "B") {
          winner = await run(b);
          await svc.checkout(b, agentId, ["in_progress"], winner);
        } else {
          const c = randomUUID();
          await db.insert(issues).values({ id: c, companyId, title: "C", status: "in_progress",
            assigneeAgentId: agentId, createdByUserId: owner, responsibleUserId: owner });
          winner = await run(c);
        }
        const saved = await patch(winner, winning);
        expect(saved.status, JSON.stringify(saved.body)).toBe(200);
        expect(await read()).toMatchObject(winning);
      }
      return result;
    };
    try {
      const response = await patch(writer, late);
      expect(winner).toBeDefined();
      const holder = first === "B" ? winner : null;
      const row = await read();
      expect(row).toMatchObject({ checkoutRunId: holder, executionRunId: holder });
      return { response, row, holder };
    } finally {
      db.transaction = transaction;
    }
  }

  it.each([
    ["B", "title"], ["B", "description"], ["C", "title"], ["C", "priority"],
  ] as const)("does not overwrite %s's intervening %s edit", async (first, field) => {
    const winning = { [field]: field === "priority" ? "high" : "Saved first" };
    const late = { [field]: field === "priority" ? "low" : "Saved late" };
    const { response, row, holder } = await competingEdits(first, winning, late);
    expect({ status: response.status, value: row[field] }).toEqual({ status: 409, value: winning[field] });
    expect(response.body.details).toMatchObject({ field, checkoutRunId: holder, executionRunId: holder, status: "in_progress" });
  });

  it("checks only the label keys being edited and rejects the whole conflicting edit", async () => {
    const { response, row } = await competingEdits("C", { kvLabels: { stage: "first" } },
      { priority: "high", kvLabels: { stage: "late" } });
    expect(response.status).toBe(409);
    expect(row).toMatchObject({ priority: "medium", kvLabels: { stage: "first" } });
  });

  it("merges edits to different label keys", async () => {
    const { response, row } = await competingEdits("C", { kvLabels: { stage: "first" } }, { kvLabels: { region: "east" } });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(row.kvLabels).toEqual({ stage: "first", region: "east" });
  });

  it("keeps both edits when B's holder and A change different fields", async () => {
    const { response, row } = await competingEdits("B", { title: "Saved first" }, { priority: "high" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(row).toMatchObject({ title: "Saved first", priority: "high" });
  });

  it("leaves B free if its owner ends while A's write is being checked", async () => {
    const { db, agentId, a, b, run, read, svc } = await tasks();
    const writer = await run(a), own = await run(b);
    await db.update(issues).set({ checkoutRunId: own, executionRunId: own, executionAgentNameKey: "writer",
      executionLockedAt: new Date() }).where(eq(issues.id, b));
    const permission = await afterInitialRead(async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, own));
    }, () => svc.assertCheckoutOwner(b, agentId, writer));
    expect(permission).toMatchObject({ checkoutRunId: null, executionRunId: null, adoptedFromRunId: null });
    expect(await read()).toMatchObject({ checkoutRunId: null, executionRunId: null, executionAgentNameKey: null, executionLockedAt: null });
  });

  it("does not release a successor's live execution when the previous checkout ends", async () => {
    const { db, agentId, a, b, run, read, svc } = await tasks();
    const writer = await run(a), own = await run(b), successor = await run(b);
    await db.update(issues).set({ checkoutRunId: own, executionRunId: own }).where(eq(issues.id, b));
    await expect(afterInitialRead(async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, own));
      await db.update(issues).set({ executionRunId: successor }).where(eq(issues.id, b));
    }, () => svc.assertCheckoutOwner(b, agentId, writer))).rejects.toMatchObject({ status: 409 });
    expect(await read()).toMatchObject({ executionRunId: successor });
  });

  it("refuses a writer from another company even when B is free", async () => {
    const { agentId, b, read, svc } = await tasks();
    const other = await tasks("OTH");
    const writer = await other.run(other.a);
    await expect(svc.assertCheckoutOwner(b, agentId, writer)).rejects.toMatchObject({ status: 409 });
    expect(await read()).toMatchObject({ checkoutRunId: null, executionRunId: null });
  });

  it("still lets the agent explicitly check out B while working on A", async () => {
    const { agentId, a, b, run, read, svc } = await tasks();
    const writer = await run(a);
    await svc.checkout(b, agentId, ["in_progress"], writer);
    expect(await read()).toMatchObject({ checkoutRunId: writer, executionRunId: writer });
  });

  it("still lets a run without a task take B on its first write", async () => {
    const { agentId, b, run, read, svc } = await tasks();
    const writer = await run(null);
    await svc.assertCheckoutOwner(b, agentId, writer);
    expect(await read()).toMatchObject({ checkoutRunId: writer, executionRunId: writer });
  });
});
