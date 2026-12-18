// test-budget:allow-standalone-db: Exercise the fork's inherited-start exception without changing upstream's never-opened suite.
import { randomUUID } from "node:crypto";
import { expect, it } from "vitest";
import { agents, companies, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";

describeEmbeddedPostgres("inherited checkpoint after an interrupted start", () => {
  const database = useEmbeddedPostgres("native-resume-refusal-");

  it.each([
    { code: "native_session_interrupted", process: { processPid: 42 }, keep: false },
    { code: "runner_harness_state_mismatch", process: {}, keep: true },
    { code: "native_continuation_requires_reconciliation", process: {}, keep: false },
    { code: "native_continuation_requires_reconciliation", process: { processPid: 42 }, keep: true },
    { code: "native_continuation_requires_reconciliation", process: { processGroupId: 42 }, keep: true },
    { code: "native_continuation_requires_reconciliation", process: { processStartedAt: new Date(1000) }, keep: true },
  ])("keeps the follower as the barrier: $keep ($code, $process)", async ({ code, process, keep }) => {
    const { db } = database;
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), normalizedSessionId = randomUUID();
    const source = randomUUID(), follower = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Interrupted start", issuePrefix: `R${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue the chat" });
    const run = (id: string, cursor: string | null) => ({
      id, companyId, agentId, nativeIssueId: issueId, nativeSessionId: normalizedSessionId, runtimeMode: "native",
      runnerProfileJson: { sessionCheckpoint: {
        backendKind: "runner", driverKind: "codex_app_server", sessionId: "thread", providerSessionId: "thread", cursor,
        identity: { companyId, agentId, issueId, runId: id, sessionId: normalizedSessionId },
      } },
    });
    await db.insert(heartbeatRuns).values([
      { ...run(source, "2"), status: "succeeded", createdAt: new Date(0) },
      { ...run(follower, null), status: "failed", errorCode: code, createdAt: new Date(1000), ...process },
    ]);
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: follower, phase: "terminal_failure", failureCode: code });
    const selected = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId, beforeCreatedAt: new Date(2000) });
    expect(selected?.id).toBe(keep ? follower : source);
  });
});
