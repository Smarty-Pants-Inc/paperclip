import { randomUUID } from "node:crypto";
import { agents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { expect, it } from "vitest";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../__tests__/helpers/route-test-harness.js";
import { createHeartbeatRunPreparation } from "./heartbeat/run-preparation.js";
import { prepareHeartbeatTaskContext } from "./heartbeat/task-context.js";
import { issueService } from "./issues.js";
import { nativeCompletionRequestsWithSources } from "./native-runtime/completion-contracts.js";
import { maskProviderInputAfterEnvironment } from "./provider-input-redaction.js";
import { createRunOutputSecretStore } from "./run-secret-redaction.js";

describeEmbeddedPostgres("provider input excerpts", () => {
  const ctx = useEmbeddedPostgres("paperclip-provider-excerpts-");

  async function task(chat = false) {
    const { db } = ctx;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Excerpts");
    const [agent] = await db.insert(agents).values({ companyId, name: "Worker", adapterType: "paperclip_runner" }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Excerpts", assigneeAgentId: agent!.id,
      ...(chat ? { conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" } : {}) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, invocationSource: "on_demand",
      status: "running", nativeIssueId: issueId, contextSnapshot: { issueId } });
    const scope = { companyId, issueId, runId };
    const register = (value: string) => createRunOutputSecretStore(db).registerAll(companyId, runId, [value]);
    return { ...scope, scope, agent: agent!, userId, register };
  }

  it("cuts a chat completion and markdown from the masked comment even when the environment registers it late", async () => {
    const { db } = ctx;
    for (const late of [false, true]) {
      const f = await task(true);
      const value = `Z${randomUUID()}`;
      const lead = "x".repeat(4_000 - 4);
      const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
        authorUserId: f.userId, authorType: "user", body: `${lead}${value} keep the ending` }).returning();
      if (!late) await f.register(value);
      const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, conversationMode: true,
        wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
      const preparation = createHeartbeatRunPreparation(db);
      const issue = await preparation.getIssueExecutionContext(f.companyId, f.issueId);
      const prepared = await prepareHeartbeatTaskContext(db, {
        run: { id: f.runId }, agent: f.agent, task: { issueRef: issue, issueContext: issue, context, taskSession: null },
        policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
        services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
      });
      if (late) await f.register(value);
      const { paperclipWakePayload, safeWakeComments, safeWakeCommentContext, refreshProviderExcerpts } = prepared;
      const locals = await maskProviderInputAfterEnvironment(db, f.scope, context,
        { paperclipWakePayload, safeWakeComments, safeWakeCommentContext }, refreshProviderExcerpts);
      const { requests } = nativeCompletionRequestsWithSources(locals.safeWakeComments);
      const full = (context.paperclipWakeComment as { body: string }).body;
      const preview = String(locals.paperclipWakePayload?.comments[0]?.body);
      expect({ late, clipped: locals.paperclipWakePayload?.comments[0]?.bodyTruncated,
        end: full.endsWith(" keep the ending"), fullMasked: !full.includes(value), prefix: full.startsWith(preview),
        requirement: requests.length === 1 && requests[0] === preview,
        fragment: JSON.stringify([context, requests]).includes(lead + value[0]) })
        .toEqual({ late, clipped: true, end: true, fullMasked: true, prefix: true, requirement: true, fragment: false });
    }
  });
});
