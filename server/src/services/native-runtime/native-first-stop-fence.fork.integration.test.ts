import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, isNull } from "drizzle-orm";
import { expect } from "vitest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { authUsers, companyMemberships, completionContracts, heartbeatRuns, issueAccessGrants, issues, nativeRunFinalizations } from "@paperclipai/db";
import { INTERACTION_DELIVERY_DENIED } from "../agent-interaction-delivery.js";
import { savedStallNoticeDenied } from "./stall-notice-access.fork.js";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession } from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

// Exercise the last turn reservation, AFTER session publication. The companion
// blocked-notification test proves this intermediate state with the board Stop.
describeEmbeddedPostgres("first-turn admission during a warm Codex launch", () => {
  const environment = nativeRestartFixture();
  realProcessIt.each(["ordinary", "Stop", "permitted", "trigger revoked", "co-blocker revoked"])("checks authority after opening: %s", async scenario => {
    const stopped = scenario === "Stop", denied = scenario.endsWith("revoked");
    const notice = scenario === "permitted" || denied;
    const fixture = await environment.seedRun(`FIRST-${randomUUID()}`);
    const { db, issueId, runId, native } = fixture;
    const { companyId, agentId, runtimeRoot } = environment.current;
    const person = randomUUID(), trigger = randomUUID(), other = randomUUID();
    const summaries = [{ id: trigger, title: "Private trigger title" }, { id: other, title: "Private second title" }];
    const context = { issueId, wakeReason: "issue_blocker_stalled", dependencyBlockedInteraction: true,
      blockerStall: { stalledIssueId: trigger }, unresolvedBlockerSummaries: summaries, unresolvedBlockerIssueIds: [trigger, other] };
    const revokedId = scenario === "trigger revoked" ? trigger : other;
    const grantId = randomUUID();
    if (notice) {
      await db.insert(authUsers).values({ id: person, name: "Owner", email: `${person}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, membershipRole: "owner", status: "active" });
      await db.update(issues).set({ status: "blocked", responsibleUserId: person }).where(eq(issues.id, issueId));
      for (const summary of summaries) {
        await db.insert(issues).values({ ...summary, companyId, visibility: "private", status: "blocked", responsibleUserId: person });
        await db.insert(issueAccessGrants).values({ id: summary.id === revokedId ? grantId : randomUUID(), issueId: summary.id,
          subjectType: "agent", subjectId: agentId, source: "explicit" });
      }
    }
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const root = join(runtimeRoot, runId), home = join(runtimeRoot, `home-${runId}`);
    await mkdir(root);
    await mkdir(home);
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const lifecyclePolicy = { mode: "warm" as const, idleTimeoutMs: 60_000 };
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: notice ? renderPaperclipWakePrompt({ ...context, reason: context.wakeReason }) : "Respond to the notice.", workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy,
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    const [admitted] = await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution },
      ...(notice ? { contextSnapshot: context, responsibleUserId: person } : {}),
      usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId)).returning();
    expect(await savedStallNoticeDenied(db, admitted!)).toBe(false);
    const report = join(root, "result.json"), calls = join(root, "calls.log");
    await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    const env = { CODEX_HOME: home, PATH: process.env.PATH };
    const runner = createRunnerdCodexTransport({ ...environment.transportOptions(fixture, join(runtimeRoot, `session-${runId}`)),
      codexArgs: ["--state-file", join(root, "state.json"), "--terminal-result-file", report, "--call-log", calls, "--request-log", join(root, "requests.log"), "--durable-turn-ids"],
      runtimeContext, runnerRuntimeContext: runtimeContext, sourceCodexHome: home, environment: env, closeGraceMs: 1_000 });
    const backend = createNativeSessionBackend(execution, { runnerInstanceId: native.runnerInstanceId,
      environment: env, codexTransportFactory: () => runner.transport });
    let openings = 0;
    try {
      const outcome = executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: native.runnerInstanceId,
        turnTimeoutMs: 15_000, getFreshSessionHandoff: async () => {
          openings++;
          if (denied) {
            const revoked = await db.update(issueAccessGrants).set({ revokedAt: new Date() }).where(and(
              eq(issueAccessGrants.id, grantId), eq(issueAccessGrants.issueId, revokedId), isNull(issueAccessGrants.revokedAt))).returning();
            expect(revoked).toHaveLength(1);
            expect(await savedStallNoticeDenied(db, admitted!)).toBe(true);
          }
          if (stopped) await db.update(heartbeatRuns).set({ resultJson: { cancelledByActorType: "user",
            executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId));
          return null;
        } });
      if (stopped) await expect(outcome).rejects.toThrow("native_cancellation_pending_recovery");
      else if (denied) await expect.soft(outcome).rejects.toThrow("The saved notification is no longer permitted");
      else await expect(outcome).resolves.toMatchObject({ exitCode: 0 });
      expect(openings).toBe(1);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect.soft(run!.resultJson?.firstTurnDispatchCommitted === true).toBe(!stopped && !denied);
      const methods = (await readFile(calls, "utf8")).split("\n");
      expect.soft(methods.filter(method => method === "turn/start")).toHaveLength(stopped || denied ? 0 : 1);
      const requests = await readFile(join(root, "requests.log"), "utf8");
      for (const { title } of summaries) expect.soft(requests.includes(title)).toBe(notice && !denied);
      if (denied) {
        expect.soft(run!.errorCode).toBe(INTERACTION_DELIVERY_DENIED);
        const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        expect(owner).toMatchObject({ phase: "terminal_failure", failureCode: INTERACTION_DELIVERY_DENIED, nextAttemptAt: null,
          failureDetail: { nextAction: expect.stringContaining("Check access") } });
        for (const { title } of summaries) expect(JSON.stringify(owner!.failureDetail)).not.toContain(title);
      }
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  });
});
