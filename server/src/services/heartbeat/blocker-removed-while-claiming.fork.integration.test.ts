// Fork: a person removes a task's last blocker just while the server takes up the run that waits for the agent. The server
// had asked for the blockers before it waited for that removal, and dropped the run, and with it the person's message, by
// the older answer. Real routes, queue, worker, PostgreSQL, executor and Runner; the model behind
// the Runner, the sandbox provider and the storage are stand-ins.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, createDb, heartbeatRunEvents, heartbeatRuns, issueRelations, issues, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";

const WORDS = "Please check March again before you answer.";
/** What the removal waits for, once it has the task and has taken the blocker off it. */
const GATE = 28_908;

describeEmbeddedPostgres("a run whose task loses its last blocker while the run is taken up", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, gate: ReturnType<typeof createDb> | undefined, second: ReturnType<typeof createDb> | undefined;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await gate?.$client.end(); await second?.$client.end(); await t?.close(); });

  /** The board's own route, as the task's owner. */
  async function patch(body: Record<string, unknown>, issueId = t.issueId) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(t.controller, "../board"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const answer = await request(app).patch(`/api/issues/${issueId}`).send(body);
    expect(answer.status, JSON.stringify(answer.body.error)).toBe(200);
    return answer.body;
  }

  /** The person assigns the task with a message while the agent is busy, and somebody makes the task wait for another one. */
  async function waitingMessage() {
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    const [busy] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", startedAt: new Date() }).returning();
    await t.db.update(issues).set({ status: "todo", assigneeAgentId: null }).where(eq(issues.id, t.issueId));
    await patch({ assigneeAgentId: t.agentId, comment: WORDS });
    const run = await expect.poll(async () => (await t.runs()).filter(run => run.id !== busy!.id), { timeout: 15_000 }).toHaveLength(1)
      .then(async () => (await t.runs()).find(run => run.id !== busy!.id)!);
    expect(run).toMatchObject({ status: "queued", contextSnapshot: { wakeReason: "issue_assigned", wakeCommentId: expect.any(String) } });
    const blockerId = randomUUID();
    await t.db.insert(issues).values({ id: blockerId, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await patch({ blockedByIssueIds: [blockerId] });
    const free = () => t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    const read = async () => {
      const [wake] = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, run.wakeupRequestId!));
      const { status, errorCode } = (await t.runs()).find(({ id }) => id === run.id)!;
      return { run: status, errorCode, wake: wake!.status };
    };
    return { run, free, read, blockerId };
  }
  /** What the database is busy with, apart from this question: what each statement waits for, or its text. */
  const busy = async () => (await t.db.execute(sql`select coalesce(wait_event, query) as what from pg_stat_activity
    where datname = current_database() and state <> 'idle' and pid <> pg_backend_pid() order by 1`) as unknown as { what: string }[]).map(row => row.what);

  /** The person takes the blocker off, the agent becomes free, and the claim meets the removal at the task: the removal stops
   * after it took the blocker off and before it is committed. Returns what lets it go on, and what then runs. */
  async function claimMeetsRemoval(free: () => Promise<unknown>) {
    gate = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    await gate.execute(sql`select pg_advisory_lock(${GATE})`);
    await t.db.execute(sql.raw(`create or replace function hold_removal() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock(${GATE}); return old; end $$`));
    await t.db.execute(sql`create or replace trigger hold_removal after delete on issue_relations for each row execute function hold_removal()`);
    const removal = patch({ blockedByIssueIds: [] });
    await expect.poll(busy, { timeout: 10_000 }).toEqual(["advisory"]);
    await free();
    const claimed = t.drain();
    // The claim waits for the removal, and has had the answer to everything else it asked: ten looks find nothing more.
    let looks = 0;
    await expect.poll(async () => looks = JSON.stringify(await busy()) === '["advisory","transactionid"]' ? looks + 1 : 0,
      { timeout: 20_000, interval: 50 }).toBe(10);
    return { goOn: () => gate!.execute(sql`select pg_advisory_unlock(${GATE})`), removal, claimed };
  }

  boxIt("goes on with the person's message, once", async () => {
    const { free, read } = await waitingMessage();
    const { goOn, removal, claimed } = await claimMeetsRemoval(free);
    await goOn();
    await removal;
    await claimed;
    await t.drain();
    expect(await read()).toEqual({ run: "succeeded", errorCode: null, wake: "completed" });
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    expect(await t.db.select().from(issueRelations).where(eq(issueRelations.relatedIssueId, t.issueId))).toEqual([]);
  }, 120_000);

  boxIt("waits again when the person puts the blocker back before the run starts", async () => {
    const { run, free, read, blockerId } = await waitingMessage();
    const { goOn, removal, claimed } = await claimMeetsRemoval(free);
    // The claim asks for the blockers once more while it holds the task. It stops there, and the blocker that comes back waits for the task.
    second = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    const { back } = await second.transaction(async tx => {
      await tx.execute(sql`lock table record_requirements in access exclusive mode`);
      await goOn();
      await expect.poll(async () => (await busy()).includes("relation"), { timeout: 20_000 }).toBe(true);
      const back = patch({ blockedByIssueIds: [blockerId] });
      await expect.poll(async () => (await busy()).filter(what => what === "transactionid" || what === "tuple"), { timeout: 20_000 }).toHaveLength(1);
      return { back };
    });
    await Promise.all([removal, back, claimed]);
    expect(await read(), "the blocker is back, so the run doesn't start").toEqual({ run: "cancelled", errorCode: "issue_dependencies_blocked", wake: "skipped" });
    expect(await t.heard(WORDS)).toBe(0);
    const [event] = await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "lifecycle"), eq(heartbeatRunEvents.level, "warn")));
    expect(event!.payload).toMatchObject({ unresolvedBlockerIssueIds: [blockerId] });
    await patch({ status: "done" }, blockerId);
    await t.drain();
    expect((await t.runs()).at(-1)!.status).toBe("succeeded");
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
  }, 120_000);

  boxIt.each(["finished", "taken off"])("waits while the blocker stays, and the message reaches the model once after the blocker is %s", async how => {
    const { free, read, blockerId } = await waitingMessage();
    await free();
    await t.drain();
    expect(await read()).toEqual({ run: "cancelled", errorCode: "issue_dependencies_blocked", wake: "skipped" });
    expect(await t.heard(WORDS)).toBe(0);
    // The board's routes. A finished blocker wakes the task. One that is taken off a task that was not marked blocked wakes
    // nobody, and the server's own look at work that lies idle takes the task up.
    if (how === "finished") await patch({ status: "done" }, blockerId);
    else {
      await patch({ blockedByIssueIds: [] });
      await t.db.execute(sql`update issues set updated_at = updated_at - interval '1 hour' where id = ${t.issueId}`);
      await t.db.execute(sql`update heartbeat_runs set created_at = created_at - interval '1 hour', finished_at = finished_at - interval '1 hour', updated_at = updated_at - interval '1 hour'`);
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
    }
    await t.drain();
    expect((await t.runs()).at(-1)!.status).toBe("succeeded");
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
  }, 120_000);
});
