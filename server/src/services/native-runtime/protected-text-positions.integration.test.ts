// test-budget:allow-standalone-db: fork-only caught RED for the protected-text trusted positions; the owning suite (paperclip-control-plane-port.test.ts) is an upstream file that fork cases may not extend
import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunResults } from "@paperclipai/db";
import type { PrpEvent } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { attachRunOutputRedactor, holdRunProtectedText, registerRunProtectedText, registerStoredRunProtectedText } from "../run-protected-text.js";
import { createAgentIdentityRedactor, secretOutputForms } from "../agent-identity-redaction.js";
import { createRunSecretRedactionRegistry, runContextWithRedactionHistory } from "../run-secret-redaction.js";
import { emitAgentTaskRun } from "../agent-task-run-telemetry.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { prepareConversationTurn } from "../agent-conversations.js";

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

  // The process keeps a run's protected text for later redactors only while it executes the run, and never after the
  // run ended. Redactors that are alive always take a registration.
  const receives = (runId: string) => {
    const got: string[] = [];
    attachRunOutputRedactor(runId, { addProtectedValues: texts => { got.push(...texts); } });
    return got;
  };
  const text = "private-ledger-value-7Kq2";

  it("keeps text for later redactors only while the run executes in this process", async () => {
    const f = await openPort();
    // The port's redactor is alive and takes the text, but no execution of the run is open here: nothing is kept.
    registerRunProtectedText(f.identity.runId, [text]);
    expect(receives(f.identity.runId)).toEqual([]);
    const close = holdRunProtectedText(f.identity.runId);
    registerRunProtectedText(f.identity.runId, [text]);
    expect(receives(f.identity.runId)).toContain(text);
    // A run that executes for days keeps its text: there is no time limit.
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      vi.setSystemTime(Date.now() + 25 * 60 * 60_000);
      expect(receives(f.identity.runId)).toContain(text);
    } finally { vi.useRealTimers(); }
    close();
    expect(receives(f.identity.runId)).toEqual([]);
  });

  it("drops the text when the run ends, and keeps none registered late; live redactors still mask both", async () => {
    const f = await openPort();
    const close = holdRunProtectedText(f.identity.runId);
    // A warm session keeps a redactor of the run alive after the run ends.
    const live = attachRunOutputRedactor(f.identity.runId, createAgentIdentityRedactor());
    registerRunProtectedText(f.identity.runId, [text]);
    const [ended] = await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, f.identity.runId)).returning();
    await emitAgentTaskRun(db, ended!);
    expect(receives(f.identity.runId)).toEqual([]);
    // A tool value approved for the run after it ended.
    const late = "late-approved-value-9Rt4";
    registerRunProtectedText(f.identity.runId, [late]);
    expect(receives(f.identity.runId)).toEqual([]);
    expect(live.redact(`saw ${text} and ${late}`)).toBe("saw ***REDACTED*** and ***REDACTED***");
    close();
  });

  it("gives a new redactor the run's stored tool values in the forms a live registration gives", async () => {
    const f = await openPort();
    // A multi-line value a tool returned to the run in another process: only the run's store has it.
    const value = "item notes\nrecovery-line-4fQz8Lw2\nsecond-line-Zp9mK3vT";
    await createRunSecretRedactionRegistry(db).registerToolValues(companyId, f.identity.runId, [value]);
    const close = holdRunProtectedText(f.identity.runId);
    await registerStoredRunProtectedText(db, companyId, f.identity.runId);
    const reloaded = receives(f.identity.runId);
    close();
    const other = randomUUID();
    const closeLive = holdRunProtectedText(other);
    registerRunProtectedText(other, secretOutputForms([value]));
    expect(new Set(reloaded)).toEqual(new Set(receives(other)));
    closeLive();
    // A warm checkpoint written by a redactor attached after the reload: one line, raw and escaped twice, is masked.
    const closeAgain = holdRunProtectedText(f.identity.runId);
    await registerStoredRunProtectedText(db, companyId, f.identity.runId);
    const checkpoint = attachRunOutputRedactor(f.identity.runId, createAgentIdentityRedactor());
    closeAgain();
    const summary = JSON.stringify(JSON.stringify({ summary: "found recovery-line-4fQz8Lw2 in the item" }));
    const written = JSON.stringify(checkpoint.redact({ summary: "found recovery-line-4fQz8Lw2", nested: summary }));
    expect(written).not.toContain("recovery-line-4fQz8Lw2");
  });

  it("keeps a value a tool returned during reattachment when the context is written from an earlier read", async () => {
    const f = await openPort();
    // The reattachment reads the run's context; then a tool returns a value to the run, before this process holds it.
    const [read] = await db.select({ contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.identity.runId));
    const value = "vault entry\nreattach-line-6Hd2Qp9w\nother-line-Xc4Tn7Lb";
    await createRunSecretRedactionRegistry(db).registerToolValues(companyId, f.identity.runId, [value]);
    registerRunProtectedText(f.identity.runId, secretOutputForms([value]));
    // Preparation writes the whole context it read earlier.
    await db.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory({ ...(read!.contextSnapshot as object), executionWorkspaceId: randomUUID() }) })
      .where(eq(heartbeatRuns.id, f.identity.runId));
    const close = holdRunProtectedText(f.identity.runId);
    await registerStoredRunProtectedText(db, companyId, f.identity.runId);
    // The dispatch's fresh redactors: the one that writes warm checkpoints, and the port's, which writes the database checkpoint.
    const warm = attachRunOutputRedactor(f.identity.runId, createAgentIdentityRedactor());
    const port = new PaperclipControlPlanePort(db, { ...f.identity, completionContractId: contractId, completionContractSha256: contractSha,
      sourceInstanceId: f.runnerId, controlPlaneSourceInstanceId: "positions-control" });
    close();
    const summary = { summary: "the item says reattach-line-6Hd2Qp9w" };
    expect(JSON.stringify(warm.redact(summary))).not.toContain("reattach-line-6Hd2Qp9w");
    expect(JSON.stringify(port.normalizeReplayPayload(summary as never))).not.toContain("reattach-line-6Hd2Qp9w");
  });

  it("keeps a value a tool returned while a conversation turn reattaches, through the turn's own context write", async () => {
    const f = await openPort();
    const chatId = randomUUID();
    await db.insert(issues).values({ id: chatId, companyId, title: "Ledger chat", status: "in_progress", assigneeAgentId: agentId,
      workMode: "standard", conversationAgentId: agentId, conversationUserId: "chat-user", conversationState: "active" });
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: chatId } }).where(eq(heartbeatRuns.id, f.identity.runId));
    // The heartbeat reads the run; then a tool returns a value to it before the conversation turn is prepared.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.identity.runId));
    const value = "chat vault entry\nchat-line-8Jw3Rk5q\nother-line-Bn2Vx6Hs";
    await createRunSecretRedactionRegistry(db).registerToolValues(companyId, f.identity.runId, [value]);
    const prepared = await prepareConversationTurn(db, run!);
    expect(prepared.conversation).toBe(true);
    const close = holdRunProtectedText(f.identity.runId);
    await registerStoredRunProtectedText(db, companyId, f.identity.runId);
    const warm = attachRunOutputRedactor(f.identity.runId, createAgentIdentityRedactor());
    const port = new PaperclipControlPlanePort(db, { ...f.identity, completionContractId: contractId, completionContractSha256: contractSha,
      sourceInstanceId: f.runnerId, controlPlaneSourceInstanceId: "positions-control" });
    close();
    const summary = { summary: "the item says chat-line-8Jw3Rk5q" };
    expect(JSON.stringify(warm.redact(summary))).not.toContain("chat-line-8Jw3Rk5q");
    expect(JSON.stringify(port.normalizeReplayPayload(summary as never))).not.toContain("chat-line-8Jw3Rk5q");
  });
});
