import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { agents, chatDeliveries, chatIdentityLinks, completionContracts, heartbeatRuns, issueRecoveryActions,
  issues, statusDecisions } from "@paperclipai/db";
import { attentionService } from "../../services/attention.js";
import { GitHubWakeLabelRefreshRequired, readCurrentGitHubWakeLabels, resolveGitHubWakeAuthority } from "../../services/chat-channels/github/wake-authority.js";
import { buildPaperclipRuntimeMcpServers } from "../../services/heartbeat/run-preparation.js";
import { createAssignedMcpTools } from "../../services/native-runtime/assigned-mcp-tools.js";
import { finalizeNativeRun } from "../../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../../services/native-runtime/paperclip-control-plane-port.js";
import { initializeRunIdentity } from "../../services/run-identity.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

describeEmbeddedPostgres("saved GitHub reviews after a settings change", () => {
  const h = createChatChannelHarness();
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));

  async function fixture(manual = false) {
    const f = await reviews.reviewCheckWorkerFixture("running");
    const db = h.db;
    const settings = await f.management.configuration(f.endpoint.id, "owner-user");
    const [saved] = await db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    if (!manual) {
      const normalizedEvent = { ...saved!.normalizedEvent };
      delete normalizedEvent.githubManual;
      normalizedEvent.githubAutomatic = { context: f.event, revision: settings.revision, policy: settings.configuration.defaults };
      await db.update(chatDeliveries).set({ normalizedEvent }).where(eq(chatDeliveries.id, saved!.id));
    }
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    vi.stubGlobal("fetch", f.providerFetch);
    onTestFinished(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs(); });
    const { companyId, agentId, issueId, runId } = f.session;
    await initializeRunIdentity(db, { companyId, runId, issueId, responsibleUserId: "owner-user",
      messageIds: [String(f.run.contextSnapshot?.wakeCommentId)], cause: "instruction" });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const [server] = await buildPaperclipRuntimeMcpServers({ db, agent: agent!, runId });
    const assigned = await createAssignedMcpTools({ gateway: createToolGatewayService(db),
      gatewayPublicId: new URL(server!.url).pathname.split("/").at(-1)!, bearerToken: server!.token });
    const tool = (name: string) => String(assigned.definitions().find(t => String(t.name).includes(name))!.name);
    const read = () => assigned.execute({ tool: tool("read_pull_request"), arguments: { section: "metadata" } });
    const begin = () => assigned.execute({ tool: tool("begin_review"), arguments: { reviewedCommit: f.event.headSha } });
    await expect(read()).resolves.toMatchObject({ data: { pull: { head: { sha: f.event.headSha } } } });
    const revise = (requiredLabels: string[], disableEvent = false) => f.management.saveConfiguration(f.endpoint.id, {
      expectedRevision: settings.revision, configuration: { ...settings.configuration,
        defaults: { ...settings.configuration.defaults, requiredLabels,
          ...(disableEvent ? { events: ["synchronize"] } : {}) } },
    }, "owner-user");
    // The provider's current labels need not match the original webhook.
    const currentPull = (labels: string[], sha = f.event.headSha) => f.setSupplementalProviderFetch(async input => {
      if (!String(input).endsWith(`/pulls/${f.event.pullNumber}`)) return undefined;
      f.requests.push(String(input));
      const repo = { id: Number(f.event.repositoryId), full_name: f.event.repository };
      return Response.json({ number: f.event.pullNumber, state: "open", base: { repo, ref: f.event.baseBranch },
        head: { sha, repo }, labels: labels.map(name => ({ name })) });
    });
    currentPull([]);
    return { ...f, read, begin, revise, currentPull };
  }

  it.each(["required_label_missing", "event_disabled"])("gives a definitive preflight result for %s", async reason => {
    const f = await fixture();
    await f.revise(reason === "event_disabled" ? [] : ["ready"], reason === "event_disabled");
    const requests = f.requests.length;
    await expect(f.begin()).resolves.toMatchObject({ data: { status: "not_admitted", retryable: false,
      reasonCode: "github_review_no_longer_admitted", admissionReason: reason,
      message: expect.stringMatching(/finish the task as done.*do not block/i) } });
    expect(f.requests).toHaveLength(requests + (reason === "required_label_missing" ? 1 : 0));
    expect(f.writes).toHaveLength(0);
  });

  it("runs a delayed review admitted on refreshed same-head labels, even though the saved labels are stale", async () => {
    const f = await fixture();
    await f.revise(["ready"]);
    f.currentPull(["ready"]);
    const [delivery] = await h.db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    const refresh = await resolveGitHubWakeAuthority(h.db, f.endpoint, delivery!, "refresh_if_denied")
      .catch(error => { if (error instanceof GitHubWakeLabelRefreshRequired) return error; throw error; });
    if (!(refresh instanceof GitHubWakeLabelRefreshRequired)) throw new Error("Expected the saved labels to require refresh");
    const current = await readCurrentGitHubWakeLabels(h.db, f.providerFetch, refresh.target);
    await expect(resolveGitHubWakeAuthority(h.db, f.endpoint, delivery!, current)).resolves.toMatchObject({ kind: "allowed" });
    await expect(f.begin()).resolves.toMatchObject({ data: { reviewedCommit: f.event.headSha, reviewId: expect.any(String) } });
  });

  it("does not use a different head's labels to authorize or retire this review", async () => {
    const f = await fixture();
    await f.revise(["ready"]);
    f.currentPull(["ready"], "d".repeat(40));
    await expect(f.begin()).rejects.toThrow();
    expect(f.writes).toHaveLength(0);
  });

  it.each([true, false])("does not turn lost authority into a finished review (manual: %s)", async manual => {
    const f = await fixture(manual);
    await f.revise(["ready"]);
    if (manual) await expect(f.read()).resolves.toMatchObject({ data: { pull: { head: { sha: f.event.headSha } } } });
    await h.db.update(chatIdentityLinks).set({ status: "revoked" }).where(eq(chatIdentityLinks.endpointId, f.endpoint.id));
    await expect(f.begin()).rejects.toThrow(/authorized|permission|access|available|denied/i);
  });

  it("keeps an automatic request with an unauthorized repository head forbidden", async () => {
    const f = await fixture();
    const [delivery] = await h.db.select().from(chatDeliveries).where(eq(chatDeliveries.endpointId, f.endpoint.id));
    const event = delivery!.normalizedEvent;
    await h.db.update(chatDeliveries).set({ normalizedEvent: { ...event,
      githubAutomatic: { ...event.githubAutomatic as object, context: { ...f.event, headRepository: "another/fork" } },
    } }).where(eq(chatDeliveries.id, delivery!.id));
    await expect(f.begin()).rejects.toMatchObject({ status: 403, message: "Automatic GitHub task authority is no longer available" });
  });

  it("delivers the reason to the assigned read tool and accepts completion without a board card", async () => {
    const f = await fixture();
    await f.revise(["ready"]);
    const refusal = await f.read().then(() => null, (error: { message: string; details?: Record<string, unknown> }) => error);
    expect(refusal).not.toBeNull();
    expect.soft(refusal).toMatchObject({ details: { reasonCode: "github_review_no_longer_admitted",
      admissionReason: "required_label_missing", retryable: false }, message: expect.stringMatching(/finish the task as done.*do not block/i) });

    // Replay the two reports through the native control plane: the observed system
    // blocker on a bare refusal, or done when the tool explicitly says to finish.
    const finish = refusal?.details?.retryable === false && /finish the task as done.*do not block/i.test(refusal.message);
    const db = h.db;
    const { companyId, issueId, agentId } = f.session;
    const contractId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "low",
      completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Handle the review request",
        criteria: [{ id: "objective", requirement: "Apply the current policy" }] }, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test" });
    const decisions: string[] = [];
    let runId = f.run.id;
    for (let attempt = 0; attempt < 3; attempt++) {
      await db.update(issues).set({ executionRunId: runId, status: "in_progress" }).where(eq(issues.id, issueId));
      await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId,
        nativeSessionId: runId, runnerInstanceId: contractId, completionContractId: contractId, completionContractSha256: contractId,
        startedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const identity = { companyId, issueId, agentId, runId, sessionId: runId };
      const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId,
        completionContractSha256: contractId, sourceInstanceId: contractId, controlPlaneSourceInstanceId: randomUUID() });
      await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: contractId });
      const result = finish ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: "The current policy excludes this review." }
        : { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "blocked" as const, summary: refusal!.message,
          completionClaim: { contractRevision: "standalone-v1", objectiveSatisfied: false, criteria: [],
            remainingWork: [{ description: "Review the change", blocksCompletion: true }] },
          blocker: { owner: { kind: "system" as const, name: "review tools" }, scope: "task_wide" as const,
            reasonCode: "tool_output_failure" as const, unblockAction: "Restore access to the review tool." } };
      await port.completeRun({ result, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL,
        reportedWorkDisposition: result.reportedWorkDisposition }, callerResultId: randomUUID() });
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
      decisions.push(decision!.reasonCode);
      const [retry] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.retryOfRunId, runId)));
      if (!retry) break;
      runId = retry.id;
    }
    expect.soft(decisions).not.toContain("native_environment_blocker_exhausted");
    expect.soft(decisions).toHaveLength(1);
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(task).toMatchObject({ status: "done", unblockDescriptor: null });
    await expect(db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).resolves.toHaveLength(0);
    const feed = await attentionService(db).list(companyId, { userId: "owner-user", all: true, allowUnscopedAll: true });
    expect(feed.items.filter(item => item.subject.id === issueId).map(item => item.sourceKind)).toEqual([]);
  });
});
