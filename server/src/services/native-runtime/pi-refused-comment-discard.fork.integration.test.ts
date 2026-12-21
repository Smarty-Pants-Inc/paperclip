import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { eq } from "drizzle-orm";
import { issueRecoveryActions, type Db } from "@paperclipai/db";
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
});
