// Ours: a comment wake whose never-rewritten id field holds a registered secret value is refused, the run names the
// field path (never the value), the comment's author is told, the hold names changing the input (not Retry), and nothing
// continues the same input automatically. Real PostgreSQL, the real comment route and the real heartbeat.
import { randomBytes, randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  authUsers,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueRecoveryActions,
  issues,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { createRunOutputSecretStore } from "../services/run-secret-redaction.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { providerInputRefusalFieldPath } from "../services/provider-input-redaction.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const FIELD_PATH = "paperclipWake.comments[0].metadata.sections[0].rows[0].agentId";
const REFUSAL_CODE = "provider_input_id_holds_registered_value";

describeEmbeddedPostgres("a comment wake with a secret value in a never-rewritten id field", () => {
  const ctx = useEmbeddedPostgres("paperclip-comment-input-refusal-");

  async function fixture(options: { secrets?: string[] } = {}) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Comment input refusal");
    await ctx.db.insert(authUsers).values({ id: userId, name: "Board Tester", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    const otherUserId = randomUUID();
    await ctx.db.insert(authUsers).values({ id: otherUserId, name: "Other Tester", email: `${otherUserId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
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
    // Made-up values (not real credentials) registered by the task's earlier run.
    const secrets = options.secrets ?? [randomUUID()];
    const secretValue = secrets[0]!;
    await createRunOutputSecretStore(ctx.db).registerAll(companyId, earlierRunId, secrets);
    return {
      companyId, userId, otherUserId, actor, agentId, issueId, earlierRunId, secretValue, secrets,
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
    // The failure names the refused field's path and never the registered value.
    expect.soft(run.error).toContain(FIELD_PATH);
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
    const holdNotice = comments.find(comment => comment.id !== commentId
      && comment.clientRequestId !== `unmaskable-comment:${commentId}`
      && (comment.presentation as { kind?: string } | null)?.kind === "system_notice");
    expect.soft(holdNotice).toBeDefined();
    if (holdNotice) {
      expect(holdNotice.body).toContain(FIELD_PATH);
      expect(holdNotice.body).toMatch(/\bchange\b/i);
      expect(holdNotice.body).not.toMatch(/\bretry\b/i);
    }

    // The hold's step names changing the input, not Retry, and names the field path.
    const [issueAfter] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const actions = await ctx.db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    const hold = actions.find(action => action.status === "active");
    expect(issueAfter?.status).toBe("blocked");
    expect.soft(hold).toBeDefined();
    if (hold) {
      expect(hold.nextAction).toContain(FIELD_PATH);
      expect(hold.nextAction).toMatch(/\bchange\b/i);
      expect(hold.nextAction).not.toMatch(/\bretry\b/i);
      expect(JSON.stringify(hold).includes(f.secretValue)).toBe(false);
    }
    const blocker = await getExecutionBlocker(ctx.db, f.companyId, f.issueId);
    expect(blocker?.canRetry ?? false).toBe(false);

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

  it("keeps a refused field path to safe schema segments and records only a genuine refusal", async () => {
    const secretKey = `sk_live_${randomBytes(12).toString("hex")}`;
    const nestedValue = `tok_${randomBytes(12).toString("hex")}`;
    const f = await fixture({ secrets: [secretKey, nestedValue] });
    const error = await buildPaperclipWakePayload({
      db: ctx.db, companyId: f.companyId, agentId: f.agentId, runId: null,
      contextSnapshot: { issueId: f.issueId, chatCompletionUpdates: { receipt: { [secretKey]: { id: nestedValue } } } },
    }).then(() => null, (caught: unknown) => caught);
    const path = providerInputRefusalFieldPath(error);
    expect(path).toBeTruthy();
    expect(path).toContain("[key]");
    const evidence = JSON.stringify({ message: error instanceof Error ? error.message : String(error), path });
    expect(evidence.includes(secretKey)).toBe(false);
    expect(evidence.includes(nestedValue)).toBe(false);
    // A fieldPath on an unrelated error is not a genuine masker refusal.
    expect(providerInputRefusalFieldPath(Object.assign(new Error("other failure"), {
      fieldPath: "paperclipWake.comments[0].metadata.sections[0].rows[0].agentId",
    }))).toBeNull();
  }, 60_000);

  it("notifies the author of the offending comment, not the latest clean comment in the wake", async () => {
    const f = await fixture();
    const metadata = {
      version: 1 as const,
      sections: [{
        title: "Related agent",
        rows: [{ type: "agent_link" as const, agentId: f.secretValue, name: "Unused reference" }],
      }],
    };
    const [bad] = await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      body: "First message with the offending field.", metadata,
    }).returning();
    const [clean] = await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.otherUserId,
      body: "Second unrelated message.",
    }).returning();
    await heartbeatService(ctx.db).wakeup(f.agentId, {
      source: "issue.comment", triggerDetail: "comment", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: clean!.id, wakeCommentIds: [bad!.id, clean!.id] },
      requestedByActorType: "user", requestedByActorId: f.otherUserId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: clean!.id, wakeCommentId: clean!.id, wakeCommentIds: [bad!.id, clean!.id] },
    });
    await expect.poll(async () => (await f.runs()).map(run => run.status), { timeout: 15_000 }).toEqual(["failed"]);
    await heartbeatService(ctx.db).drainActiveRunExecutions();

    const comments = await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(comments.some(comment => comment.clientRequestId === `unmaskable-comment:${bad!.id}`)).toBe(true);
    expect(comments.some(comment => comment.clientRequestId === `unmaskable-comment:${clean!.id}`)).toBe(false);
    expect(comments.find(comment => comment.id === clean!.id)?.deletedAt).toBeNull();
    const recent = JSON.stringify(comments.filter(comment => comment.clientRequestId?.startsWith("unmaskable-")));
    expect(recent.includes(f.secretValue)).toBe(false);
  }, 120_000);

  it("gives source-specific guidance on the issue read and never offers Retry", async () => {
    const cases = [
      { fieldPath: "paperclipWake.comments[0].metadata.sections[0].rows[0].agentId",
        expected: [/comment/i, /edit|delete/i, /change/i, /parked input/i] },
      { fieldPath: "paperclipWake.issue.id",
        expected: [/server-generated/i, /admin/i, /cannot be edited/i] },
    ] as const;
    for (const entry of cases) {
      const f = await fixture();
      const runId = randomUUID();
      await ctx.db.insert(heartbeatRuns).values({
        id: runId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, invocationSource: "on_demand",
        runtimeMode: "legacy", status: "failed", errorCode: "setup_failed",
        error: `${REFUSAL_CODE}: ${entry.fieldPath}`, responsibleUserId: f.userId,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId },
        resultJson: { providerInputRefusal: { code: REFUSAL_CODE, fieldPath: entry.fieldPath } },
        createdAt: new Date(), startedAt: new Date(), finishedAt: new Date(),
      });
      const read = await request(f.app).get(`/api/issues/${f.issueId}`);
      expect(read.status).toBe(200);
      const interruption = read.body.interruption as {
        canRetry?: boolean; state?: string; failure?: { code?: string; detail?: string; title?: string };
      } | null;
      expect(interruption?.canRetry ?? false).toBe(false);
      expect(interruption?.failure?.code).toBe(REFUSAL_CODE);
      const detail = interruption?.failure?.detail ?? "";
      for (const pattern of entry.expected) expect(detail).toMatch(pattern);
      expect(detail).not.toMatch(/\bretry\b/i);
    }
  }, 120_000);

  it("never resolves a provider-input refusal hold into a generic automatic continuation", async () => {
    const f = await fixture();
    const blockedAt = new Date(Date.now() - 2 * 60 * 60_000);
    await ctx.db.update(issues).set({ status: "blocked", blockedTransitionAt: blockedAt, updatedAt: blockedAt })
      .where(eq(issues.id, f.issueId));
    const failedRunId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: failedRunId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, invocationSource: "on_demand",
      runtimeMode: "legacy", status: "failed", errorCode: "setup_failed",
      error: `${REFUSAL_CODE}: paperclipWake.comments[0].metadata.sections[0].rows[0].agentId`,
      responsibleUserId: f.userId, contextSnapshot: { issueId: f.issueId, taskId: f.issueId },
      resultJson: {
        providerInputRefusal: { code: REFUSAL_CODE, fieldPath: "paperclipWake.comments[0].metadata.sections[0].rows[0].agentId" },
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
      },
      createdAt: new Date(blockedAt.getTime() - 60_000), startedAt: new Date(blockedAt.getTime() - 60_000),
      finishedAt: new Date(blockedAt.getTime() - 1_000),
    });
    const [hold] = await ctx.db.insert(issueRecoveryActions).values({
      companyId: f.companyId, sourceIssueId: f.issueId, kind: "stranded_assigned_issue", status: "active",
      ownerType: "board", cause: "stranded_assigned_issue",
      fingerprint: `source_scoped_recovery:${f.companyId}:${f.issueId}:stranded_assigned_issue`,
      evidence: {
        previousStatus: "in_progress", latestRunId: failedRunId, latestRunErrorCode: "setup_failed",
        routingPolicy: "board_escalation_no_takeover_v1",
      },
      nextAction: "Change the refused comment field, then send the message again.",
      attemptCount: 1, updatedAt: blockedAt,
    }).returning();
    await ctx.db.insert(activityLog).values({
      companyId: f.companyId, actorType: "system", actorId: "system", action: "issue.updated",
      entityType: "issue", entityId: f.issueId,
      details: { status: "blocked", previousStatus: "in_progress", source: "recovery.reconcile_stranded_assigned_issue" },
      createdAt: blockedAt,
    });
    const wakeIds: string[] = [];
    const sweep = assignedWorkSweep(ctx.db, {
      enqueueWakeup: async (agentId, opts) => {
        const [wake] = await ctx.db.insert(agentWakeupRequests).values({
          companyId: f.companyId, agentId, source: "automation", triggerDetail: "system",
          reason: opts?.reason ?? null, payload: opts?.payload ?? null, status: "queued",
        }).returning();
        wakeIds.push(wake!.id);
        return { id: wake!.id } as never;
      },
    });
    const result = await sweep.checkIssue({ companyId: f.companyId, issueId: f.issueId });
    expect(result).toMatchObject({ outcome: "left_to_hold_owner" });
    expect(wakeIds).toEqual([]);
    const [afterHold] = await ctx.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
    expect(afterHold).toMatchObject({ status: "active", outcome: null, resolvedAt: null });
    const [afterIssue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(afterIssue?.status).toBe("blocked");
  }, 120_000);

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
