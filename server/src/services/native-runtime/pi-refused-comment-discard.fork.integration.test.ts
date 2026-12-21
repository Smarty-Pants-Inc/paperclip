import { createHash, randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { eq } from "drizzle-orm";
import { activityLog, agentWakeupRequests, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import request from "supertest";
import { expect } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piTaskFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { routeApp } from "../../__tests__/helpers/route-test-harness.js";
import { issueRoutes } from "../../routes/issues.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";

describeEmbeddedPostgres("discarding refused messages on a Pi task", () => {
  const task = piTaskFixture();
  realProcessIt.each([1, 2])("offers Retry only after all %i unsafe entries are gone and delivers the other message once", async count => {
    const t = await task();
    const { db, companyId, issueId, owner } = t;
    const app = routeApp(db, { type: "board", source: "session", userId: owner, isInstanceAdmin: false, companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] }, issueRoutes);
    const path = `/api/issues/${issueId}`;
    const value = randomUUID();
    await createRunOutputSecretStore(db).registerAll(companyId, t.first.id, [value]);
    const ids: string[] = [];
    closeProcessRunAdmission();
    try {
      for (let i = 0; i <= count; ++i) {
        const sent = await request(app).post(`${path}/comments`).send(i === count ? { body: "Check April too." } : {
          body: `Related agent ${i}`, metadata: { version: 1, sections: [{ rows: [{ type: "agent_link", agentId: value }] }] },
        }).expect(201);
        ids.push(sent.body.id);
        await expect.poll(async () => (await t.runs())[1]?.contextSnapshot?.wakeCommentIds).toEqual(ids);
      }
    } finally {
      resetProcessRunAdmissionForTests();
    }
    const [, failed] = await t.drain();
    expect(failed).toMatchObject({ errorCode: "setup_failed", error: "provider_input_id_holds_registered_value" });
    const [hold] = await t.holds();
    expect(hold).toMatchObject({ status: "active", ownerType: "board" });
    // The normal stranded action is not a reconciliation blocker. Exercise
    // that alternative read on the same run without changing its actual hold.
    async function checkBlocker(canRetry: boolean) {
      const rollback = new Error("end blocker read");
      await expect(db.transaction(async tx => {
        await tx.update(issueRecoveryActions).set({ cause: "legacy_execution_requires_reconciliation",
          evidence: { runId: failed!.id } }).where(eq(issueRecoveryActions.id, hold!.id));
        const blocker = await getExecutionBlocker(tx as unknown as Db, companyId, issueId);
        expect(blocker?.canRetry).toBe(canRetry);
        throw rollback;
      })).rejects.toBe(rollback);
    }
    const good = ids[count];
    const queue = async () => (await request(app).get(`${path}/queued-comments`).expect(200)).body;
    for (const bad of ids.slice(0, count)) {
      const page = await request(app).get(path).expect(200);
      expect(page.body.interruption?.canRetry).toBe(false);
      await checkBlocker(false);
      const { queueId, revision, entries } = await queue();
      expect(entries).toContainEqual(expect.objectContaining({ comment: expect.objectContaining({ id: bad }) }));
      await request(app).delete(`${path}/queued-comments/${bad}`).send({ queueId, revision }).expect(200);
    }
    expect((await queue()).entries).toMatchObject([{ comment: { id: good } }]);
    const page = await request(app).get(path).expect(200);
    expect.soft(page.body.interruption?.canRetry).toBe(true);
    await checkBlocker(true);
    // Discard can retire a prior wake's origin, never a new explicit reference to a missing message.
    await expect(buildExecutionContinuation({ db, companyId, issueId, agentId: t.agentId, summary: null,
      exposeLowTrustRaw: false, context: { previousRunId: failed!.id, wakeCommentIds: [ids[0]] },
    })).rejects.toThrow("continuation_source_context_missing");
    expect(await t.runs()).toHaveLength(2);
    closeProcessRunAdmission();
    try {
      await request(app).post(`${path}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: failed!.id }).expect(202);
      await expect.poll(t.runs).toHaveLength(3);
    } finally {
      resetProcessRunAdmissionForTests();
    }
    const runs = await t.drain();
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect(runs[2]!.contextSnapshot).toMatchObject({ wakeCommentIds: [good],
      parkedInputTaken: { runId: runs[2]!.id, commentIds: [good] },
      parkedInputOpening: { runId: runs[2]!.id, commentIds: [good] } });
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 90_000);

  realProcessIt("keeps Retry reachable when another author discards their refused message before a safe message", async () => {
    const t = await task();
    const { db, companyId, issueId, owner } = t;
    const other = randomUUID();
    await db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: other, status: "active", membershipRole: "owner" });
    const board = (userId: string) => routeApp(db, { type: "board", source: "session", userId, isInstanceAdmin: false,
      companyIds: [companyId], memberships: [{ companyId, membershipRole: "owner", status: "active" }] }, issueRoutes);
    const app = board(owner), otherApp = board(other);
    const path = `/api/issues/${issueId}`;
    const value = randomUUID();
    await createRunOutputSecretStore(db).registerAll(companyId, t.first.id, [value]);
    const ids: string[] = [];
    closeProcessRunAdmission();
    try {
      const first = await request(app).post(`${path}/comments`).send({
        body: "Related agent", metadata: { version: 1, sections: [{ rows: [{ type: "agent_link", agentId: value }] }] },
      }).expect(201);
      ids.push(first.body.id);
      await expect.poll(async () => (await t.runs())[1]?.contextSnapshot?.wakeCommentIds).toEqual(ids);
      const second = await request(otherApp).post(`${path}/comments`).send({ body: "Check April too." }).expect(201);
      ids.push(second.body.id);
      await expect.poll(async () => (await t.runs())[1]?.contextSnapshot?.wakeCommentIds).toEqual(ids);
    } finally {
      resetProcessRunAdmissionForTests();
    }
    const [bad, good] = ids;
    const [, failed] = await t.drain();
    expect(failed).toMatchObject({ errorCode: "setup_failed", error: "provider_input_id_holds_registered_value",
      resultJson: { providerInputRefusal: { commentId: bad, fieldPath: "paperclipWake.comments[0].metadata.sections[0].rows[0].agentId" } } });
    const queue = async () => (await request(app).get(`${path}/queued-comments`).expect(200)).body;
    const before = await queue();
    expect(before.entries.map((entry: any) => entry.comment.id)).toEqual([bad, good]);
    await request(app).delete(`${path}/queued-comments/${bad}`).send({ queueId: before.queueId, revision: before.revision }).expect(200);
    expect((await queue()).entries.map((entry: any) => entry.comment.id)).toEqual([good]);
    const page = await request(app).get(path).expect(200);
    expect.soft(page.body.interruption?.canRetry).toBe(true);
    expect.soft(((await t.runs())[1]!.resultJson as any)?.providerInputRefusal?.commentId).toBe(bad);
    closeProcessRunAdmission();
    try {
      await request(app).post(`${path}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: failed!.id }).expect(202);
      await expect.poll(t.runs).toHaveLength(3);
    } finally {
      resetProcessRunAdmissionForTests();
    }
    const runs = await t.drain();
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect(runs[2]!.contextSnapshot).toMatchObject({ wakeCommentIds: [good] });
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 90_000);

  realProcessIt("discarding one unsafe message keeps the later refusal pointing at the surviving unsafe message", async () => {
    const t = await task();
    const { db, companyId, issueId, owner } = t;
    const app = routeApp(db, { type: "board", source: "session", userId: owner, isInstanceAdmin: false, companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] }, issueRoutes);
    const path = `/api/issues/${issueId}`;
    const value = randomUUID();
    await createRunOutputSecretStore(db).registerAll(companyId, t.first.id, [value]);
    const ids: string[] = [];
    closeProcessRunAdmission();
    try {
      for (const [index, unsafe] of [true, false, true].entries()) {
        const sent = await request(app).post(`${path}/comments`).send(unsafe ? {
          body: `Related agent ${index}`, metadata: { version: 1, sections: [{ rows: [{ type: "agent_link", agentId: value }] }] },
        } : { body: "Check April too." }).expect(201);
        ids.push(sent.body.id);
        await expect.poll(async () => (await t.runs())[1]?.contextSnapshot?.wakeCommentIds).toEqual(ids);
      }
    } finally {
      resetProcessRunAdmissionForTests();
    }
    const [first, safe, last] = ids;
    const [, failed] = await t.drain();
    expect(failed).toMatchObject({ resultJson: { providerInputRefusal: { commentId: first,
      fieldPath: "paperclipWake.comments[0].metadata.sections[0].rows[0].agentId" } } });
    const queue = async () => (await request(app).get(`${path}/queued-comments`).expect(200)).body;
    const before = await queue();
    expect(before.entries.map((entry: any) => entry.comment.id)).toEqual([first, safe, last]);
    await request(app).delete(`${path}/queued-comments/${first}`).send({ queueId: before.queueId, revision: before.revision }).expect(200);
    const afterQueue = await queue();
    expect(afterQueue.entries.map((entry: any) => entry.comment.id)).toEqual([safe, last]);
    const lastPath = "paperclipWake.comments[1].metadata.sections[0].rows[0].agentId";
    const page = await request(app).get(path).expect(200);
    expect.soft(page.body.interruption?.canRetry).toBe(false);
    expect.soft(page.body.interruption?.failure?.detail).toContain(lastPath);
    expect.soft(page.body.interruption?.failure?.detail).not.toContain("comments[0]");
    const [persisted] = (await t.runs()).slice(1, 2);
    expect.soft(persisted?.resultJson).toMatchObject({ providerInputRefusal: { commentId: last, fieldPath: lastPath } });
    const notices = (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)))
      .filter(comment => comment.authorType === "system" && comment.presentation?.title === "Message not sent");
    expect.soft(notices).toHaveLength(1);
    expect.soft(notices[0]?.body).toContain(lastPath);
    expect.soft(notices[0]?.body).not.toContain("comments[0]");
    expect.soft(notices[0]?.clientRequestId).toBe(`unmaskable-comment:${last}`);
    let blocker: Awaited<ReturnType<typeof getExecutionBlocker>> = null;
    const rollback = new Error("end blocker read");
    await expect(db.transaction(async tx => {
      await tx.update(issueRecoveryActions).set({ cause: "legacy_execution_requires_reconciliation",
        evidence: { runId: failed!.id } }).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      blocker = await getExecutionBlocker(tx as unknown as Db, companyId, issueId);
      throw rollback;
    })).rejects.toBe(rollback);
    expect.soft((blocker as any)?.canRetry).toBe(false);
    expect.soft((blocker as any)?.nextAction).toContain(lastPath);
    expect.soft((blocker as any)?.nextAction).not.toContain("comments[0]");
    // The safe message is never deleted by getting the refusal pointed at it.
    const remaining = await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, issueId));
    expect(remaining.map(row => row.id)).toContain(safe);
  }, 90_000);

  realProcessIt("keeps a generated protected value out of persisted diagnostics, events and responses", async () => {
    const t = await task();
    const { db, companyId, issueId, owner } = t;
    const app = routeApp(db, { type: "board", source: "session", userId: owner, isInstanceAdmin: false, companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] }, issueRoutes);
    const path = `/api/issues/${issueId}`;
    const value = randomUUID();
    await createRunOutputSecretStore(db).registerAll(companyId, t.first.id, [value]);
    const sent = await request(app).post(`${path}/comments`).send({
      body: "Related agent", metadata: { version: 1, sections: [{ rows: [{ type: "agent_link", agentId: value, name: "Generated" }] }] },
    }).expect(201);
    await expect.poll(async () => (await t.runs()).length, { timeout: 15_000 }).toBe(2);
    await t.drain();
    const page = await request(app).get(path).expect(200);
    const queue = await request(app).get(`${path}/queued-comments`).expect(200);
    const surfaces = {
      runs: await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)),
      events: await db.select().from(heartbeatRunEvents),
      wakes: await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)),
      // The author's own submitted comment is the registered input, not a diagnostic.
      diagnostics: (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)))
        .filter(comment => comment.id !== sent.body.id),
      actions: await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)),
      activity: await db.select().from(activityLog).where(eq(activityLog.entityId, issueId)),
      issue: await db.select().from(issues).where(eq(issues.id, issueId)),
      responses: [page.body.interruption, queue.body.state, queue.body.queueId,
        queue.body.entries.map((entry: any) => ({ id: entry.comment.id, position: entry.position, canDiscard: entry.canDiscard }))],
    };
    const serialized = JSON.stringify(surfaces);
    const evidence = { key: "agentId", valueSha256: createHash("sha256").update(value).digest("hex"), leaked: serialized.includes(value) };
    const proofLine = `PROTECTED_FIELD_PROOF ${JSON.stringify(evidence)}\n`;
    if (process.env.PROTECTED_FIELD_PROOF_FILE) await writeFile(process.env.PROTECTED_FIELD_PROOF_FILE, proofLine);
    else process.stderr.write(proofLine);
    expect(evidence.leaked).toBe(false);
  }, 90_000);
});
