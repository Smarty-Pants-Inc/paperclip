// test-budget:allow-standalone-db: fork-only caught RED for the protected-text trusted positions; the owning suite (paperclip-control-plane-port.test.ts) is an upstream file that fork cases may not extend
import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunResults } from "@paperclipai/db";
import type { PrpEvent } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { attachRunOutputRedactor, registerRunProtectedText } from "../run-protected-text.js";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { emitAgentTaskRun } from "../agent-task-run-telemetry.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

// Trusted positions for protected text, through the real control-plane port and database: a run's
// protected text keeps its value only where routing reads it.
describe("protected text at trusted positions", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), contractId = randomUUID();
  const contractSha = "protected-text-positions-contract";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("protected-text-positions-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Protected text positions", issuePrefix: "PTP" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Ledger worker", adapterType: "paperclip_runner", status: "running" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Ledger task", status: "in_progress", assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "positions-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "positions-v1", objective: "Positions", criteria: [{ id: "objective", requirement: "Complete" }] },
      canonicalSha256: contractSha, createdByActorType: "system", createdByActorId: "test" });
  }, 120_000);
  afterAll(async () => { await temporary?.cleanup(); });

  async function openPort() {
    const identity = { companyId, agentId, issueId, runId: randomUUID(), sessionId: randomUUID() };
    const runnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: identity.runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: identity.sessionId, runnerInstanceId: runnerId,
      completionContractId: contractId, completionContractSha256: contractSha });
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contractId, completionContractSha256: contractSha,
      sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "positions-control" });
    await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId });
    return { identity, runnerId, port };
  }

  it.each(["blocked", "done"] as const)("keeps a protected blocker owner name only where a %s result routes it", async disposition => {
    const f = await openPort();
    registerRunProtectedText(f.identity.runId, ["ledger worker"]);
    const blocker = { owner: { kind: "agent", name: "ledger worker" }, scope: "task_wide", reasonCode: "work_incomplete",
      unblockAction: "Re-read the ledger file and save the ledger document." } as const;
    await f.port.completeRun({ result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: disposition, blocker },
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: disposition } });
    const [row] = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, f.identity.runId));
    const stored = row!.resultJson as { result: { blocker: { owner: { name: string } } } };
    // A blocked result routes to its owner, so the name is kept; a done result's optional blocker does not route.
    expect(stored.result.blocker.owner.name).toBe(disposition === "blocked" ? "ledger worker" : "***REDACTED***");
  });

  it("does not treat an object key spelled [] as an array element of a trusted position", async () => {
    const f = await openPort();
    registerRunProtectedText(f.identity.runId, ["returned_word_alias"]);
    const notice = (details: unknown, sourceSeq: number) => ({ schema: "paperclip.prp.event.v3", schemaVersion: 3,
      sourceEventId: `${f.runnerId}:${sourceSeq}`, sourceInstanceId: f.runnerId, sourceSeq, sourceKind: "runner",
      runId: f.identity.runId, normalizedSessionId: f.identity.sessionId, turnId: "notice-turn", eventType: "provider.notice.recorded",
      priority: 0, emittedAt: new Date().toISOString(), payload: { category: "returned_word_alias", details } }) as unknown as PrpEvent;
    await f.port.appendEvent(notice([{ name: "returned_word_alias", value: "a" }], 1));
    await f.port.appendEvent(notice({ "[]": { name: "returned_word_alias", value: "b" } }, 2));
    const rows = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.identity.runId))
      .orderBy(asc(heartbeatRunEvents.seq));
    const payloads = rows.map(row => JSON.stringify(row.payload)).filter(text => text.includes("details"));
    expect(payloads).toHaveLength(2);
    // A real details[] element keeps its discriminator; an object key named "[]" is free data.
    expect(payloads[0]).toContain('"name":"returned_word_alias"');
    expect(payloads[1]).not.toContain('"name":"returned_word_alias"');
  });

  // The process keeps a run's protected text only while it can write that run's output, and only until the run ends.
  const receives = (runId: string) => {
    const got: string[] = [];
    attachRunOutputRedactor(runId, { addProtectedValues: texts => { got.push(...texts); } });
    return got;
  };
  const text = "private-ledger-value-7Kq2";

  it("keeps nothing for a run with no redactor alive in this process", async () => {
    const f = await openPort();
    // Another run of the task, whose output no redactor in this process writes.
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId });
    registerRunProtectedText(runId, [text]);
    expect(receives(runId)).toEqual([]);
    // A run whose redactor is alive here keeps it for a later redactor of the same run.
    registerRunProtectedText(f.identity.runId, [text]);
    expect(receives(f.identity.runId)).toContain(text);
  });

  it("releases the text when the run ends; its live redactor still masks it", async () => {
    const f = await openPort();
    const live = attachRunOutputRedactor(f.identity.runId, createAgentIdentityRedactor());
    registerRunProtectedText(f.identity.runId, [text]);
    const [ended] = await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, f.identity.runId)).returning();
    await emitAgentTaskRun(db, ended!);
    expect(receives(f.identity.runId)).toEqual([]);
    expect(live.redact(`saw ${text}`)).not.toContain(text);
  });

  it("drops text of a run whose end this process never sees after the time limit", async () => {
    const f = await openPort();
    registerRunProtectedText(f.identity.runId, [text]);
    expect(receives(f.identity.runId)).toContain(text);
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      vi.setSystemTime(Date.now() + 25 * 60 * 60_000);
      expect(receives(f.identity.runId)).toEqual([]);
    } finally { vi.useRealTimers(); }
  });
});
