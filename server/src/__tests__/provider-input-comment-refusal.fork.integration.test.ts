// Ours: a comment wake whose never-rewritten id field holds a registered secret value is refused, the run names the
// field path (never the value), the comment's author is told, the hold names changing the input (not Retry), and nothing
// continues the same input automatically. Real PostgreSQL, the real comment route and the real heartbeat.
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  authUsers,
  companyMemberships,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueRecoveryActions,
  issues,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { onePasswordSecretValues } from "../services/connectors/onepassword/catalog.js";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const FIELD_PATH = "paperclipWake.comments[0].metadata.sections[0].rows[0].agentId";
const REFUSAL_CODE = "provider_input_id_holds_registered_value";

describeEmbeddedPostgres("a comment wake with a secret value in a never-rewritten id field", () => {
  const ctx = useEmbeddedPostgres("paperclip-comment-input-refusal-");

  async function fixture() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Comment input refusal");
    await ctx.db.insert(authUsers).values({ id: userId, name: "Board Tester", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    const agentId = randomUUID();
    await ctx.db.insert(agents).values({
      id: agentId, companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: { command: "/usr/bin/true", cwd: process.cwd() },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
    });
    const issueId = randomUUID();
    await ctx.db.insert(issues).values({
      id: issueId, companyId, identifier: `CIR-${issueId.slice(0, 6).toUpperCase()}`,
      title: "Refuse a secret id in a comment wake", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: 1,
    });
    const earlierRunId = randomUUID();
    const now = Date.now();
    await ctx.db.insert(heartbeatRuns).values({
      id: earlierRunId, companyId, agentId, issueId, invocationSource: "on_demand", runtimeMode: "legacy",
      status: "succeeded", responsibleUserId: userId, contextSnapshot: { issueId },
      createdAt: new Date(now - 120_000), startedAt: new Date(now - 110_000), finishedAt: new Date(now - 100_000),
    });
    // A made-up value (not a real credential) registered by the task's earlier run.
    const secretValue = randomUUID();
    await createRunOutputSecretStore(ctx.db).registerAll(companyId, earlierRunId, [secretValue]);
    return {
      companyId, userId, actor, agentId, issueId, earlierRunId, secretValue,
      app: routeApp(ctx.db, actor, issueRoutes),
      runs: () => ctx.db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, earlierRunId))),
    };
  }

  it("names the field path, tells the author, changes the input and does not offer or run Retry", async () => {
    const f = await fixture();
    const metadata = {
      version: 1,
      sections: [{
        title: "Related agent",
        rows: [{ type: "agent_link", agentId: f.secretValue, name: "Unused reference" }],
      }],
    };
    const sent = await request(f.app).post(`/api/issues/${f.issueId}/comments`).send({
      body: "Please continue with this note.",
      metadata,
    });
    expect(sent.status).toBe(201);
    const commentId = sent.body.id as string;

    await expect.poll(async () => (await f.runs()).map(run => run.status), { timeout: 15_000 })
      .toEqual(["failed"]);
    await heartbeatService(ctx.db).drainActiveRunExecutions();

    const runs = await f.runs();
    expect(runs).toHaveLength(1);
    const run = runs[0]!;
    const runText = JSON.stringify({ error: run.error, resultJson: run.resultJson });
    // Recovery matches this code exactly. Only the structured detail names the field.
    expect.soft(run.error).toBe(REFUSAL_CODE);
    expect.soft(run.resultJson).toMatchObject({
      providerInputRefusal: { code: REFUSAL_CODE, fieldPath: FIELD_PATH },
    });
    expect(runText.includes(f.secretValue)).toBe(false);

    const events = await ctx.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id));
    expect(JSON.stringify(events).includes(f.secretValue)).toBe(false);

    // The comment's author gets a notice shaped like writeUnmaskableAnswerNotice.
    const comments = await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    const authorNotice = comments.find(comment =>
      comment.clientRequestId === `unmaskable-comment:${commentId}`);
    expect.soft(authorNotice).toBeDefined();
    if (authorNotice) {
      expect(authorNotice.presentation).toMatchObject({
        kind: "system_notice", tone: "warning", detailsDefaultOpen: true, density: "compact", title: "Message not sent",
      });
      expect(authorNotice.body).toContain(FIELD_PATH);
      expect(authorNotice.body).toContain("Your message");
      expect(authorNotice.body).not.toMatch(/\bretry\b/i);
      expect(JSON.stringify(authorNotice).includes(f.secretValue)).toBe(false);
    }
    const visibleRefusals = async () => (await ctx.db.select({ presentation: issueComments.presentation })
      .from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system"))))
      .filter(row => row.presentation?.title === "Message not sent");
    expect.soft(await visibleRefusals()).toHaveLength(1);
    expect.soft(authorNotice?.body).toMatch(/\bdiscard\b/i);
    expect.soft(authorNotice?.body).toMatch(/\bchange\b/i);

    // The hold's step names changing the input, not Retry, and names the field path.
    const [issueAfter] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const actions = await ctx.db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    const hold = actions.find(action => action.status === "active");
    expect(issueAfter?.status).toBe("blocked");
    expect.soft(hold).toBeDefined();
    if (hold) {
      expect.soft(hold.nextAction).toContain(FIELD_PATH);
      expect.soft(hold.nextAction).toMatch(/\bchange\b/i);
      expect.soft(hold.nextAction).not.toMatch(/\bretry\b/i);
      expect(JSON.stringify(hold).includes(f.secretValue)).toBe(false);
    }
    const blocker = await getExecutionBlocker(ctx.db, f.companyId, f.issueId);
    expect.soft(blocker?.canRetry ?? false).toBe(false);
    const page = await request(f.app).get(`/api/issues/${f.issueId}`).expect(200);
    expect.soft(page.body.interruption).toMatchObject({ canRetry: false, failure: { detail: expect.stringContaining(FIELD_PATH) } });
    // Rebuild the action from the failed run after an interrupted handoff.
    await ctx.db.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() })
      .where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    await ctx.db.update(issues).set({ status: "in_progress", updatedAt: new Date(Date.now() - 600_000) }).where(eq(issues.id, f.issueId));
    await ctx.db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 600_000) }).where(eq(heartbeatRuns.id, run.id));
    const hb = heartbeatService(ctx.db);
    await hb.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
    const rebuilt = await ctx.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.status, "active")));
    expect.soft(rebuilt).toMatchObject([{ nextAction: expect.stringContaining(FIELD_PATH) }]);
    await hb.checkAssignedWorkInvariant({ companyId: f.companyId, issueId: f.issueId });
    await hb.drainActiveRunExecutions();

    expect.soft(await visibleRefusals()).toHaveLength(1);
    // Nothing continued the same input automatically.
    expect((await f.runs()).map(entry => entry.status)).toEqual(["failed"]);
    const wakes = await ctx.db.select().from(agentWakeupRequests).where(
      eq(agentWakeupRequests.companyId, f.companyId));
    expect(wakes.filter(wake =>
      wake.reason === "issue_continuation_needed" || wake.reason === "issue_assignment_recovery"))
      .toEqual([]);
    const activity = await ctx.db.select().from(activityLog).where(
      eq(activityLog.entityId, f.issueId));
    const storedDiagnostics = JSON.stringify({ run, events, comments: comments.filter(c => c.id !== commentId), actions, activity });
    expect(storedDiagnostics.includes(f.secretValue)).toBe(false);
  }, 120_000);

  it.each([[0, false], [1, false], [1, true]] as const)("identifies only the refused comment in a two-author batch, position %i, recovery writes first: %s", async (bad, recoveryFirst) => {
    const f = await fixture();
    const other = randomUUID();
    await ctx.db.insert(authUsers).values({ id: other, name: "Second", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await ctx.db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: other, membershipRole: "admin", status: "active" });
    const authors = [f.app, routeApp(ctx.db, { ...f.actor, userId: other }, issueRoutes)];
    const ids: string[] = [];
    closeProcessRunAdmission();
    try {
      for (const [index, app] of authors.entries()) {
        const sent = await request(app).post(`/api/issues/${f.issueId}/comments`).send({ body: `Note ${index}`,
          ...(index === bad ? { metadata: { version: 1, sections: [{ rows: [{ type: "agent_link", agentId: f.secretValue }] }] } } : {}),
        }).expect(201);
        ids.push(sent.body.id);
        await expect.poll(async () => (await f.runs())[0]?.contextSnapshot?.wakeCommentIds).toEqual(ids);
      }
    } finally {
      resetProcessRunAdmissionForTests();
    }
    if (recoveryFirst) {
      // On this task reject the first writer's warning. Only recovery can insert
      // a warning with the hold and source run, using the same message key.
      await ctx.db.execute(sql`alter table issue_comments add constraint require_recovery_receipt check (
        issue_id <> ${sql.raw(`'${f.issueId}'`)} or author_type <> 'system' or presentation->>'title' <> 'Message not sent'
        or metadata->>'sourceRunId' is not null)`);
    }
    const hb = heartbeatService(ctx.db);
    await hb.resumeQueuedRuns();
    await expect.poll(async () => (await f.runs()).map(run => run.status), { timeout: 15_000 }).toEqual(["failed"]);
    await hb.drainActiveRunExecutions();
    const comments = await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(comments.filter(row => ids.includes(row.id)).map(row => row.authorUserId).sort()).toEqual([f.userId, other].sort());
    const notices = comments.filter(row => row.presentation?.title === "Message not sent");
    if (recoveryFirst) expect(notices[0]?.metadata?.sourceRunId).toBe((await f.runs())[0]?.id);
    expect(notices).toMatchObject([{ clientRequestId: `unmaskable-comment:${ids[bad]}`,
      body: expect.stringContaining(FIELD_PATH.replace("comments[0]", `comments[${bad}]`)) }]);
  }, 30_000);

  it("does not copy a stored metadata key or a data-bearing parent name into a notice", async () => {
    const f = await fixture();
    const dataKey = "userSuppliedName";
    // Previously stored provider metadata can contain arbitrary keys, unlike new board rows.
    const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorType: "user", authorUserId: f.userId, body: "Earlier message",
      metadata: sql`${JSON.stringify({ [dataKey]: { [f.secretValue]: 1 } })}::jsonb`,
    }).returning();
    const hb = heartbeatService(ctx.db);
    await hb.wakeup(f.agentId, { source: "on_demand", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: f.userId,
      payload: { issueId: f.issueId, commentId: comment.id }, contextSnapshot: { issueId: f.issueId,
        source: "issue.comment", wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id] } });
    await hb.drainActiveRunExecutions();
    const [run] = await f.runs();
    expect(run).toMatchObject({ status: "failed", error: REFUSAL_CODE });
    const notices = await ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), ne(issueComments.id, comment.id)));
    expect.soft(notices.some(row => row.clientRequestId === `unmaskable-comment:${comment.id}`)).toBe(true);
    const publicText = JSON.stringify([notices, run.error, run.resultJson]);
    expect(publicText.includes(dataKey)).toBe(false);
    expect(publicText.includes(f.secretValue)).toBe(false);
  });

  it("names a task field shared by later wakes and runs the same plain text on a different task", async () => {
    const f = await fixture();
    // Synthetic result, through the catalog's selector and both stores as in the tool gateway.
    const item = { id: f.issueId, vaultId: f.issueId };
    expect(onePasswordSecretValues("onepassword_get_item", item)).toEqual([]);
    const values = onePasswordSecretValues("onepassword_get_item", {
      ...item, fields: [{ fieldType: "Concealed", value: f.issueId }],
    });
    expect(values).toHaveLength(1);
    await createRunSecretRedactionRegistry(ctx.db).registerToolValues(f.companyId, f.earlierRunId, values);
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.earlierRunId, values);
    const [other] = await ctx.db.insert(issues).values({ companyId: f.companyId, title: "Different task", status: "in_progress",
      assigneeAgentId: f.agentId, responsibleUserId: f.userId, issueNumber: 2 }).returning();
    const hb = heartbeatService(ctx.db);
    for (const issueId of [f.issueId, f.issueId, other.id]) {
      const sent = await request(f.app).post(`/api/issues/${issueId}/comments`).send({ body: "Please continue." }).expect(201);
      await expect.poll(async () => (await f.runs()).find(row => row.contextSnapshot?.wakeCommentId === sent.body.id)?.status,
        { timeout: 15_000 }).toBe(issueId === other.id ? "succeeded" : "failed");
      await hb.drainActiveRunExecutions();
    }
    const failed = (await f.runs()).filter(row => row.contextSnapshot?.issueId === f.issueId);
    expect(failed.map(row => row.error)).toEqual([REFUSAL_CODE, REFUSAL_CODE]);
    const fieldPath = "paperclipWake.executionContinuation.issueId";
    for (const run of failed) {
      expect.soft(run.resultJson?.providerInputRefusal).toEqual({ code: REFUSAL_CODE, fieldPath });
      expect(JSON.stringify(run.resultJson?.providerInputRefusal ?? {}).includes(f.issueId)).toBe(false);
    }
    const page = await request(f.app).get(`/api/issues/${f.issueId}`).expect(200);
    expect.soft(page.body.interruption).toMatchObject({ canRetry: false, failure: { detail: expect.stringContaining(fieldPath) } });
    const notices = await ctx.db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system")));
    const explanation = notices.find(row => row.body.includes(fieldPath));
    expect(explanation?.body).toMatch(/change the source/i);
    expect(explanation?.body).not.toMatch(/your message|send the message again|\bretry\b/i);
    expect(notices.some(row => row.clientRequestId?.startsWith("unmaskable-comment:"))).toBe(false);
    for (const row of notices) expect(row.body.includes(f.issueId)).toBe(false);
  }, 60_000);

  it("leaves one system-owned notice after a board move rebuilds a task-field refusal action", async () => {
    const f = await fixture();
    const item = { id: f.issueId, vaultId: f.issueId };
    const values = onePasswordSecretValues("onepassword_get_item", {
      ...item, fields: [{ fieldType: "Concealed", value: f.issueId }],
    });
    expect(values).toHaveLength(1);
    await createRunSecretRedactionRegistry(ctx.db).registerToolValues(f.companyId, f.earlierRunId, values);
    await createRunOutputSecretStore(ctx.db).registerAll(f.companyId, f.earlierRunId, values);
    const hb = heartbeatService(ctx.db);
    const fieldPath = "paperclipWake.executionContinuation.issueId";
    await request(f.app).post(`/api/issues/${f.issueId}/comments`).send({ body: "Please continue." }).expect(201);
    await expect.poll(async () => (await f.runs()).map(row => row.status), { timeout: 15_000 }).toEqual(["failed"]);
    await hb.drainActiveRunExecutions();
    const [failed] = await f.runs();
    expect(failed).toMatchObject({ errorCode: "setup_failed", error: REFUSAL_CODE });
    expect(failed?.resultJson?.providerInputRefusal).toEqual({ code: REFUSAL_CODE, fieldPath });
    const notices = async () => (await ctx.db.select().from(issueComments).where(and(
      eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.issueId),
      eq(issueComments.authorType, "system"),
    ))).filter(row => row.presentation?.title === "Message not sent");
    const initialNotices = await notices();
    expect.soft(initialNotices).toHaveLength(1);
    expect.soft(initialNotices[0]?.metadata?.recoveryResponsibility).toBe("system");
    const actions = async () => ctx.db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    const [initialHold] = (await actions()).filter(action => action.status === "active");
    expect.soft(initialHold).toBeDefined();
    expect.soft((await ctx.db.select().from(issues).where(eq(issues.id, f.issueId)))[0]?.status).toBe("blocked");

    // A board move Blocked -> In progress resolves the hold; recovery then rebuilds the
    // action from the same failed run at attempt 1.
    await request(f.app).patch(`/api/issues/${f.issueId}`).send({ status: "in_progress" }).expect(200);
    await hb.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
    await hb.checkAssignedWorkInvariant({ companyId: f.companyId, issueId: f.issueId });
    await hb.drainActiveRunExecutions();
    const rebuilt = (await actions()).filter(action => action.status === "active");
    expect.soft(rebuilt).toHaveLength(1);
    expect.soft(rebuilt[0]?.id).not.toBe(initialHold?.id);
    expect.soft(rebuilt[0]?.attemptCount).toBe(1);
    const finalNotices = await notices();
    expect.soft(finalNotices).toHaveLength(1);
    expect.soft(finalNotices[0]?.metadata?.recoveryResponsibility).toBe("system");
    expect.soft(finalNotices[0]?.body).toContain(fieldPath);
  }, 60_000);

  it("still masks an ordinary text field and sends it", async () => {
    const f = await fixture();
    const body = `Continue with ${f.secretValue} as ordinary text.`;
    const sent = await request(f.app).post(`/api/issues/${f.issueId}/comments`).send({ body });
    expect(sent.status).toBe(201);
    const commentId = sent.body.id as string;

    const commentRun = async () => (await f.runs()).find(run =>
      JSON.stringify(run.contextSnapshot ?? {}).includes(commentId));
    await expect.poll(async () => (await commentRun())?.status, { timeout: 15_000 }).toBe("succeeded");
    await heartbeatService(ctx.db).drainActiveRunExecutions();

    const [comment] = await ctx.db.select().from(issueComments).where(eq(issueComments.id, commentId));
    expect(comment?.body).toBe(body);
    const run = await commentRun();
    expect(run).toBeDefined();
    const prepared = JSON.stringify(run?.contextSnapshot ?? {});
    expect(prepared.includes(f.secretValue)).toBe(false);
    expect(prepared.includes(REDACTED_EVENT_VALUE)).toBe(true);
    expect(run?.errorCode).not.toBe(REFUSAL_CODE);
  }, 120_000);
});
