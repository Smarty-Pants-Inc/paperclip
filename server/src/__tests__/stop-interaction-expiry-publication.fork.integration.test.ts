import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  issueComments,
  issueRelations,
  issues,
  issueThreadInteractions,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { issueService } from "../services/issues.js";
import { subscribeCompanyLiveEvents, type LiveEvent } from "../services/live-events.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const HOUR = 60 * 60_000;
const opaqueKey = /^dependency-stop:[0-9a-f]{64}$/;
const lockedNotice = "A prerequisite needs attention. Check this task's dependencies.";

describe("stop interaction expiry publications", () => {
  const ctx = useEmbeddedPostgres("stop-interaction-expiry");
  // Keep real admissions observable in the queue, without launching a provider.
  beforeEach(() => { closeProcessRunAdmission(); });
  afterEach(() => { resetProcessRunAdmissionForTests(); });

  async function seed() {
    const db = ctx.db;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Stop expiry publication");
    await db.insert(authUsers).values({
      id: userId, name: "Reviewer", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date(),
    });
    await db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    const [company] = await db.select({ issuePrefix: companies.issuePrefix }).from(companies).where(eq(companies.id, companyId));
    const prefix = company!.issuePrefix;

    const wId = randomUUID();
    const cId = randomUUID();
    const wAgentId = randomUUID();
    const cAgentId = randomUUID();
    const at = new Date(Date.now() - 3 * HOUR);
    await db.insert(agents).values([
      { id: wAgentId, companyId, name: "Blocker", adapterType: "paperclip_runner", status: "idle",
        runtimeConfig: { heartbeat: { wakeOnDemand: false } } },
      { id: cAgentId, companyId, name: "Dependent", adapterType: "process", status: "idle", adapterConfig: { command: "true" } },
    ]);
    await db.insert(issues).values({
      id: wId, companyId, title: "Blocker", identifier: `${prefix}-1`,
      status: "in_progress", assigneeAgentId: wAgentId, responsibleUserId: userId, createdAt: at, updatedAt: at,
    });
    await db.insert(issues).values({
      id: cId, companyId, title: "Dependent", identifier: `${prefix}-2`,
      status: "blocked", assigneeAgentId: cAgentId, responsibleUserId: userId, blockedTransitionAt: at,
    });
    await db.insert(issueRelations).values({ companyId, issueId: wId, relatedIssueId: cId, type: "blocks" });
    const interactionId = randomUUID();
    await db.insert(issueThreadInteractions).values({
      id: interactionId,
      companyId,
      issueId: wId,
      kind: "ask_user_questions",
      status: "pending",
      continuationPolicy: "wake_assignee",
      payload: {
        version: 1,
        questions: [{
          id: "scope",
          prompt: "Pick one",
          selectionMode: "single",
          options: [{ id: "a", label: "A" }],
        }],
      } as never,
    });

    const app = routeApp(db, actor, issueRoutes);
    return {
      app, db, companyId, actor, userId, wId, cId, wAgentId, cAgentId, interactionId,
      interaction: () => db.select().from(issueThreadInteractions)
        .where(eq(issueThreadInteractions.id, interactionId)).then(rows => rows[0] ?? null),
      expirationActivities: () => db.select().from(activityLog).where(and(
        eq(activityLog.companyId, companyId),
        eq(activityLog.action, "issue.thread_interaction_expired"),
      )),
      stopComments: () => db.select().from(issueComments).where(and(
        eq(issueComments.companyId, companyId),
        eq(issueComments.issueId, cId),
        eq(issueComments.authorType, "system"),
      )),
      stopWakes: () => db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.agentId, cAgentId),
        eq(agentWakeupRequests.reason, "issue_commented"),
      )),
    };
  }

  function observeExpiryEvents(companyId: string, db: ReturnType<typeof useEmbeddedPostgres>["db"]) {
    type Observation = {
      event: LiveEvent;
      visibleAtPublication: Promise<{ status: string | undefined; committedActivities: number }>;
    };
    const observations: Observation[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(companyId, (event) => {
      if (event.type !== "activity.logged") return;
      const payload = event.payload as { action?: string; details?: { interactionId?: string } };
      if (payload.action !== "issue.thread_interaction_expired") return;
      const interactionId = payload.details?.interactionId;
      observations.push({
        event,
        // Read through another connection at the moment the listener saw the
        // event. A committed expiry is visible; a publication from a
        // transaction that rolled back is not.
        visibleAtPublication: (async () => {
          const [row] = interactionId
            ? await db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions)
              .where(eq(issueThreadInteractions.id, interactionId))
            : [];
          const committed = await db.select({ details: activityLog.details }).from(activityLog).where(and(
            eq(activityLog.companyId, companyId),
            eq(activityLog.action, "issue.thread_interaction_expired"),
          ));
          return {
            status: row?.status,
            committedActivities: committed.filter(activity =>
              (activity.details as { interactionId?: string } | null)?.interactionId === interactionId).length,
          };
        })(),
      });
    });
    return {
      observations,
      dispose: unsubscribe,
      async settled() {
        return await Promise.all(observations.map(async observation => ({
          action: (observation.event.payload as { action?: string }).action,
          ...(await observation.visibleAtPublication),
        })));
      },
    };
  }

  it("publishes one expiry after commit when a contended stop rolls back on NOWAIT and retries", async () => {
    const f = await seed();
    const events = observeExpiryEvents(f.companyId, f.db);
    const extra = randomUUID();
    await f.db.insert(issues).values({ companyId: f.companyId, id: extra, title: "Another prerequisite", status: "todo" });

    // Sequence changes survive rollback. Let the blocker write reach the relay
    // before the caller-owned dependency edit asks for that blocker's lock.
    await f.db.execute(sql`create sequence stop_write_seen`);
    await f.db.execute(sql.raw(`create function signal_stop_write() returns trigger language plpgsql as $$begin
      if new.id = '${f.wId}' and new.status = 'cancelled' then perform nextval('stop_write_seen'); end if;
      return new; end$$`));
    await f.db.execute(sql`create trigger signal_stop_write after update on issues for each row execute function signal_stop_write()`);
    let stop!: Promise<number>;
    try {
      await f.db.transaction(async tx => {
        await tx.select().from(issues).where(eq(issues.id, f.cId)).for("update");
        stop = request(f.app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" })
          .then(response => response.status);
        await vi.waitFor(async () => {
          expect((await tx.execute(sql`select is_called from stop_write_seen`))[0]?.is_called).toBe(true);
        });
        await tx.execute(sql`set local lock_timeout = '500ms'`);
        await issueService(f.db).update(f.cId, { blockedByIssueIds: [f.wId, extra], actorUserId: f.userId }, tx);
      });
    } finally {
      if (stop) expect(await stop).toBe(200);
      events.dispose();
      await f.db.execute(sql`drop trigger signal_stop_write on issues`);
      await f.db.execute(sql`drop function signal_stop_write()`);
      await f.db.execute(sql`drop sequence stop_write_seen`);
    }

    expect(await f.interaction()).toMatchObject({ status: "expired" });
    expect(await f.expirationActivities()).toHaveLength(1);
    const observed = await events.settled();
    expect(observed).toHaveLength(1);
    expect(observed[0]).toMatchObject({ action: "issue.thread_interaction_expired", status: "expired", committedActivities: 1 });
    expect(await f.stopComments()).toHaveLength(1);
    expect(await f.stopWakes()).toHaveLength(1);
  });

  it("publishes one expiry after commit for an uncontended stop and keeps the stop notice", async () => {
    const f = await seed();
    const events = observeExpiryEvents(f.companyId, f.db);
    try {
      await request(f.app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" }).expect(200);
      const observed = await events.settled();
      expect(observed).toHaveLength(1);
      expect(observed[0]).toMatchObject({ action: "issue.thread_interaction_expired", status: "expired", committedActivities: 1 });
    } finally {
      events.dispose();
    }

    expect(await f.interaction()).toMatchObject({ status: "expired" });
    const activities = await f.expirationActivities();
    expect(activities).toHaveLength(1);
    expect(activities[0]?.details).toMatchObject({ interactionId: f.interactionId, interactionStatus: "expired" });

    const comments = await f.stopComments();
    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({
      authorType: "system",
      clientRequestId: expect.stringMatching(opaqueKey),
      body: lockedNotice,
    });
    const wakes = await f.stopWakes();
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ reason: "issue_commented", status: "queued" });
    expect(wakes[0]!.payload).toMatchObject({ issueId: f.cId, commentId: comments[0]!.id });
  });

  it("publishes nothing when every stop attempt rolls back", async () => {
    const f = await seed();
    const events = observeExpiryEvents(f.companyId, f.db);
    let status = 0;
    try {
      await f.db.transaction(async tx => {
        await tx.select().from(issues).where(eq(issues.id, f.cId)).for("update");
        status = (await request(f.app).patch(`/api/issues/${f.wId}`).send({ status: "cancelled" })).status;
      });
    } finally {
      events.dispose();
    }

    expect(status).toBeGreaterThanOrEqual(400);
    expect((await events.settled())).toEqual([]);
    expect(await f.interaction()).toMatchObject({ status: "pending" });
    expect(await f.expirationActivities()).toHaveLength(0);
  });
});
