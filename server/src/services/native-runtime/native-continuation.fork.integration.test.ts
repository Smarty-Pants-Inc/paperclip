import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";
import { REFUSED_AGENT_FILES_NOTICE } from "../agent-instruction-working-copies.js";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeRuntimeContext } from "./runtime-context.js";

// test-budget:allow-standalone-db: this resumed session also owns its on-disk instructions.
describeEmbeddedPostgres("resumed native turns", () => {
  const ctx = useEmbeddedPostgres("agent-files-notice-");
  let cwd: string;
  beforeAll(async () => {
    cwd = await mkdtemp(join(tmpdir(), "agent-files-notice-"));
    await writeFile(join(cwd, "AGENTS.md"), "Keep an audit trail.");
  });
  afterAll(async () => { if (cwd) await rm(cwd, { recursive: true, force: true }); });

  it("delivers the one-time agent-files notice through the full framing of a resumed turn", async () => {
    const { db } = ctx;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Resumed turns");
    const [agent] = await db.insert(agents).values({
      companyId, name: "Writer", adapterType: "paperclip_runner",
      adapterConfig: { instructionsFilePath: join(cwd, "AGENTS.md") },
    }).returning();
    const agentId = agent!.id;
    const [issue] = await db.insert(issues).values({
      companyId, title: "Audit", status: "in_progress", assigneeAgentId: agentId,
    }).returning();
    const issueId = issue!.id;
    const normalizedSessionId = randomUUID();
    const binding = { db, companyId, agentId, issueId, nativeSessionId: normalizedSessionId,
      summary: null, exposeLowTrustRaw: false };
    const prior = await buildExecutionContinuation({ ...binding, context: { issueId, wakeReason: "issue_assigned" } });
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId, issueId, runtimeMode: "native", nativeSessionId: normalizedSessionId, status: "succeeded",
      contextSnapshot: { issueId, executionContinuation: prior },
    }).returning();
    const [comment] = await db.insert(issueComments).values({
      companyId, issueId, authorType: "user", authorUserId: userId, body: "Please add the audit trail.",
    }).returning();
    const runId = randomUUID();
    const context = { issueId, wakeReason: "issue_commented", wakeCommentIds: [comment!.id] };
    const wake = await buildPaperclipWakePayload({
      db, companyId, agentId, runId, contextSnapshot: context,
      executionContinuationPromise: buildExecutionContinuation({
        ...binding, context, runId, previousContextRunId: run!.id,
      }),
    });
    const runtimeContext = await buildNativeRuntimeContext({
      db, agent: agent!, runId, runtimeConfig: {}, runtimeSkillEntries: [], appTools: "disabled",
    });
    const turn = (wakePayload: unknown) => buildNativeExecutionInput({
      companyId, runId, agentId, issue: issue!, taskPrompt: issue!.title, wakePayload, runtimeContext,
      resumedSession: true, previousTurn: { runId: run!.id, task: issue! }, normalizedSessionId, provider: "codex",
      workspace: { id: randomUUID(), cwd, repoUrl: null, repoRef: null, branchName: null },
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: issue!.title, criteria: [{ id: "objective", requirement: "Record changes" }] } },
    });

    expect(turn(wake).continuationPrompt).toContain(comment!.body);
    const refused = turn({ ...wake, agentFilesNotice: REFUSED_AGENT_FILES_NOTICE });
    expect(refused.continuationPrompt).toBeNull();
    expect(refused.task.prompt).toContain(comment!.body);
    expect(refused.task.prompt.split(REFUSED_AGENT_FILES_NOTICE)).toHaveLength(2);
  });
});
