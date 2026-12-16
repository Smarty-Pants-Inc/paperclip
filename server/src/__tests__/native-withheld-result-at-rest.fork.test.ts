import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import {
  agents,
  authUsers,
  companies,
  completionContracts,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  workspaceOperations,
} from "@paperclipai/db";
import {
  CONTROL_PLANE_CONFORMANCE_OPEN,
  CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../vendor/paperclip-runner/testing.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { withAcceptedNativeResult } from "../services/heartbeat/run-completion.js";
import { finalizeNativeRun, readRegisteredSecrets, recordNativeFinalizationFailure, recordNativeSecretProtectionFailure } from "../services/native-runtime/native-run-finalizer.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { nativeResponsePresentationWork } from "../services/native-runtime/native-response-presentation-work.js";
import { nativeResultCommitWork } from "../services/native-runtime/native-result-commit-work.js";
import { exhaustedNativeFinalizationJoinedSql, refinalizeSavedNativeResult } from "../services/native-runtime/exhausted-finalization-retry.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { NativeRunCoordinatorStore } from "../services/native-runtime/native-run-coordinator-store.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import * as secretStore from "../services/run-secret-redaction.js";

const external = resolveExternalTestDatabaseUrl("PAPERCLIP_NATIVE_FINALIZATION_TEST_DATABASE_URL");
const WITHHELD = "native_run_secret_protection_failed";

// The accepted result is stored when the runner posts it, before settlement reads the run's secrets again. A run whose
// secrets cannot be read is withheld, but its stored result kept the raw summary.
describe("a withheld native run's stored result", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = "73000000-0000-4000-8000-000000000001";
  const agentId = "73000000-0000-4000-8000-000000000002";
  let next = 0;

  beforeAll(async () => {
    if (!external) temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-withheld-at-rest-");
    db = createDb(external ?? temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Native withheld result", issuePrefix: "NWR" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Withheld agent", adapterType: "codex_local", status: "running" });
  }, 30_000);

  afterEach(() => vi.restoreAllMocks());

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** A native run that posted its result (a unique marker as its summary) and is waiting for settlement. */
  async function acceptedRun(options: { conversation?: boolean; secretInSummary?: "whole" | "fragment" | "second" } = {}) {
    const n = ++next;
    const id = (part: number) => `73000000-0000-4000-8000-${String(n * 10 + part).padStart(12, "0")}`;
    const [issueId, contractId, runId] = [id(3), id(4), id(5)];
    const marker = `WITHHELD-MARKER-${runId}`;
    const userId = `withheld-user-${n}`;
    if (options.conversation) {
      await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
      await db.insert(authUsers).values({ id: userId, name: "Conversation owner", email: `${userId}@example.test`,
        createdAt: new Date("2020-01-01T00:00:00Z"), updatedAt: new Date("2020-01-01T00:00:00Z") });
    }
    await db.insert(issues).values({
      id: issueId, companyId, title: `Withheld result ${n}`, status: "in_progress", assigneeAgentId: agentId, workMode: "standard",
      ...(options.conversation ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", conversationSessionGeneration: 0 } : {}),
    });
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "withheld-test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "withheld-test", objective: "Withheld result", criteria: [{ id: "objective", requirement: "Keep it" }] },
      canonicalSha256: `withheld-contract-${n}`, createdByActorType: "system", createdByActorId: "test",
    });
    if (options.conversation) {
      await db.insert(issueComments).values({ id: id(6), companyId, issueId, authorUserId: userId, body: "Please answer.",
        createdAt: new Date("2020-01-01T00:00:00Z") });
    }
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      runtimeModeReason: "persisted_before_kill_switch", nativeIssueId: issueId, nativeSessionId: runId,
      runnerInstanceId: contractId, completionContractId: contractId,
      completionContractSha256: `withheld-contract-${n}`,
      contextSnapshot: options.conversation ? { issueId, source: "issue.comment", wakeCommentId: id(6), conversationSessionGeneration: 0 } : { issueId },
      ...(options.conversation ? { responsibleUserId: userId } : {}),
    });
    if (options.conversation) await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    if (options.conversation) {
      // A conversation turn is presented from the durable coordinator's own shape of the result, with its final message.
      const store = new NativeRunCoordinatorStore(db, { companyId, issueId, runId, agentId, normalizedSessionId: runId,
        runnerSourceInstanceId: contractId, completionContractId: contractId, completionContractSha256: `withheld-contract-${n}`,
        completionContractRevision: "withheld-test", completionContractCriterionIds: [] });
      await store.completeRun({ result: { schema: (CONTROL_PLANE_CONFORMANCE_RESULT as { schema: string }).schema, reportedWorkDisposition: "done",
        summary: marker, completionClaim: { contractRevision: "withheld-test", objectiveSatisfied: true, criteria: [], remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
        terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: `withheld-turn-${n}` });
    } else {
    const port = new PaperclipControlPlanePort(db, {
      companyId, issueId, runId, agentId, sessionId: runId, completionContractId: contractId,
      completionContractSha256: `withheld-contract-${n}`, sourceInstanceId: contractId,
      controlPlaneSourceInstanceId: `withheld-control-${n}`,
    });
    await port.openRun({
      ...CONTROL_PLANE_CONFORMANCE_OPEN,
      identity: { companyId, issueId, runId, agentId, sessionId: runId },
      sourceInstanceId: contractId,
    });
    await port.completeRun({
      result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: options.secretInSummary === "whole" ? `${marker} holds ${registeredValue(runId)}`
        : options.secretInSummary === "fragment" ? `${marker} ends ${registeredValue(runId).slice(0, 6)}`
        : options.secretInSummary === "second" ? `${marker} echoes ${registeredValue(`${runId}:b`)}` : marker },
      terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      callerResultId: `withheld-result-${n}`,
    });
    }
    await db.insert(workspaceOperations).values({
      companyId, heartbeatRunId: runId, issueId, phase: "workspace_finalize", status: "succeeded",
    });
    if (options.conversation) {
      // The turn's final message, as the runner reported it: it is the reply the conversation shows.
      const [accepted] = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId));
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 170, eventType: "item.completed", payload: { prpEvent: {
        runId, normalizedSessionId: runId, turnId: accepted.turnId, sourceEventId: `withheld-final-${n}`,
        payload: { kind: "agentMessage", channel: "final", providerPhase: "final", text: marker } } } });
    }
    return { issueId, runId, marker, userId };
  }

  // Independent of the run's id, so that no piece of the value is also a piece of the marker text.
  const registeredValues = new Map<string, string>();
  const registeredValue = (runId: string) => {
    if (!registeredValues.has(runId)) registeredValues.set(runId, `sec-${randomUUID()}`);
    return registeredValues.get(runId)!;
  };

  /** The run's own registered secret value, stored by the real store. */
  async function registerSecret(runId: string) {
    await secretStore.createRunOutputSecretStore(db).registerAll(companyId, runId, [registeredValue(runId)]);
    expect(await secretStore.createRunOutputSecretStore(db).valuesForRun(companyId, runId)).toEqual([registeredValue(runId)]);
  }

  /** The stored values cannot be decrypted: the real read fails, with no mock. */
  async function corruptRegisteredSecret(runId: string) {
    await registerSecret(runId);
    await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
      '{paperclipOutputSecretRedactions,0,material}', '{"corrupt": true}'::jsonb) where id = ${runId}`);
    await expect(secretStore.createRunOutputSecretStore(db).valuesForRun(companyId, runId)).rejects.toThrow();
  }

  const storedResult = (runId: string) =>
    db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId)).then((rows) => rows[0]!);
  const finalization = (runId: string) =>
    db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then((rows) => rows[0]!);
  /**
   * One pickup by the server's own result-commit worker (the one it registers on its queue): the worker finds the due run
   * and finalizes it. Returns the run's finalization row. Moving the clock to the retry time is done by hand, with an UPDATE
   * of the row's nextAttemptAt (see `dueAgain`): the worker's own timer is not run.
   */
  async function reconcileNativeFinalizations(_db: unknown, runIds: string[]) {
    const work = nativeResultCommitWork(db);
    for (const runId of runIds) {
      for (const entry of await work.load({ companyId, runId })) await work.check(entry);
    }
    return Promise.all(runIds.map((runId) => finalization(runId)));
  }
  const commentsOf = (issueId: string) =>
    db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.companyId, companyId)));

  it("keeps its raw summary until the failure is recorded (the probe's finding)", async () => {
    const { runId, marker } = await acceptedRun();
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
  });

  it("is withheld in the same transaction that records the permanent failure, keeping its structure and digest", async () => {
    const { issueId, runId, marker } = await acceptedRun();
    const before = await storedResult(runId);
    await recordNativeSecretProtectionFailure({ db, runId, projectRunStatus: true, withhold: { mode: "replace" } });
    const after = await storedResult(runId);
    const envelope = after.resultJson as Record<string, any>;
    expect(JSON.stringify(after.resultJson)).not.toContain(marker);
    expect(envelope.outputWithheldAt).toEqual(expect.any(String));
    expect(envelope.result.schema).toBe((before.resultJson as Record<string, any>).result.schema);
    expect(envelope.result.reportedWorkDisposition).toBe((before.resultJson as Record<string, any>).result.reportedWorkDisposition);
    expect(envelope.terminal).toEqual((before.resultJson as Record<string, any>).terminal);
    expect(after.canonicalSha256).toBe(before.canonicalSha256);
    expect(after.schemaStatus).toBe("accepted");
    expect(await finalization(runId)).toMatchObject({ phase: "terminal_failure", failureCode: WITHHELD, resultId: before.id });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual([expect.objectContaining({ status: "failed" })]);
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toEqual([expect.objectContaining({ status: "blocked" })]);
  });

  it("has no default withhold mode: a permanent secret-protection failure is recorded only with one, and `defer` rewrites nothing", async () => {
    const { runId, marker } = await acceptedRun();
    await expect(recordNativeFinalizationFailure({ db, runId, error: new Error(WITHHELD), projectRunStatus: true, permanent: true }))
      .rejects.toThrow(/recordNativeSecretProtectionFailure/);
    expect(await finalization(runId)).not.toMatchObject({ phase: "terminal_failure" });
    await recordNativeSecretProtectionFailure({ db, runId, projectRunStatus: true, withhold: { mode: "defer" } });
    expect(await finalization(runId)).toMatchObject({ phase: "retryable_failure", failureCode: "native_run_secrets_unavailable" });
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
    expect((await storedResult(runId)).resultJson).not.toHaveProperty("outputWithheldAt");
  });

  it("is rolled back with the failure record when a later write of that transaction fails", async () => {
    const { runId, marker } = await acceptedRun();
    const before = await finalization(runId);
    const name = `refuse_run_update_${runId.replace(/-/g, "")}`;
    await db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if new.id = '${runId}' then raise exception 'fixture: the run row refuses this update'; end if; return new; end $$`));
    await db.execute(sql.raw(`create trigger ${name} before update on heartbeat_runs for each row execute function ${name}()`));
    try {
      await expect(recordNativeSecretProtectionFailure({
        db, runId, projectRunStatus: true, withhold: { mode: "replace" },
      })).rejects.toMatchObject({ cause: expect.objectContaining({ message: expect.stringContaining("the run row refuses this update") }) });
    } finally {
      await db.execute(sql.raw(`drop trigger ${name} on heartbeat_runs`));
      await db.execute(sql.raw(`drop function ${name}()`));
    }
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
    expect(await finalization(runId)).toMatchObject({ phase: before.phase, failureCode: null });
  });

  it("does not touch the stored result of any other failure", async () => {
    const { runId, marker } = await acceptedRun();
    await recordNativeFinalizationFailure({ db, runId, error: new Error("native_finalization_invalid"), projectRunStatus: true });
    const after = await storedResult(runId);
    expect(JSON.stringify(after.resultJson)).toContain(marker);
    expect(after.resultJson).not.toHaveProperty("outputWithheldAt");
  });

  it("is withheld when another process recovers the run and no other registration exists: no complete mask can ever be made", async () => {
    const { issueId, runId, marker } = await acceptedRun();
    await corruptRegisteredSecret(runId);
    const before = await storedResult(runId);
    await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([
      expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD }),
    ]);
    const after = await storedResult(runId);
    expect(JSON.stringify(after.resultJson)).not.toContain(marker);
    expect(after.canonicalSha256).toBe(before.canonicalSha256);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual([expect.objectContaining({ status: "failed" })]);
    expect(JSON.stringify(await commentsOf(issueId))).not.toContain(marker);
  });

  it("is deferred, not erased, when the stored ciphertext fails authentication: a failed decryption does not prove the material bad", async () => {
    const { runId, marker } = await acceptedRun();
    await registerSecret(runId);
    await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
      '{paperclipOutputSecretRedactions,0,material,ciphertext}', to_jsonb(encode(decode(md5(random()::text), 'hex'), 'base64'))) where id = ${runId}`);
    const failure = await secretStore.createRunOutputSecretStore(db).valuesForRun(companyId, runId).then(() => null, (error: unknown) => error);
    expect(failure).toBeInstanceOf(Error);
    expect(failure).not.toBeInstanceOf(secretStore.RunSecretMaterialUnreadableError);
    await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([
      expect.objectContaining({ phase: "retryable_failure", failureCode: "native_run_secrets_unavailable" }),
    ]);
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual([expect.objectContaining({ status: "running" })]);
  });

  it("is deferred, not erased, when the cipher cannot be set up for the stored material (a real cipher setup error)", async () => {
    const { runId, marker } = await acceptedRun();
    await registerSecret(runId);
    // An iv of the wrong length is rejected by the cipher itself, before it authenticates anything.
    await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
      '{paperclipOutputSecretRedactions,0,material,iv}', to_jsonb('AAEC'::text)) where id = ${runId}`);
    const failure = await secretStore.createRunOutputSecretStore(db).valuesForRun(companyId, runId).then(() => null, (error: unknown) => error);
    expect(failure).toBeInstanceOf(Error);
    expect(failure).not.toBeInstanceOf(secretStore.RunSecretMaterialUnreadableError);
    await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([
      expect.objectContaining({ phase: "retryable_failure", failureCode: "native_run_secrets_unavailable" }),
    ]);
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
  });

  it("is deferred, not erased, when the master key was changed against intact material, and commits when the key is back", async () => {
    const { runId, marker } = await acceptedRun();
    await registerSecret(runId);
    const original = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    const otherKey = join(mkdtempSync(join(tmpdir(), "withheld-other-key-")), "master.key");
    writeFileSync(otherKey, Buffer.alloc(32, 7).toString("base64"), { mode: 0o600 });
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", otherKey);
    await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([
      expect.objectContaining({ phase: "retryable_failure", failureCode: "native_run_secrets_unavailable" }),
    ]);
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
    vi.unstubAllEnvs();
    if (original !== undefined) process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = original;
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
    await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([expect.objectContaining({ phase: "committed" })]);
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
  });

  it("is committed whole when another process recovers the run and reads its registered secrets (control)", async () => {
    const { runId, marker } = await acceptedRun();
    await registerSecret(runId);
    await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([
      expect.objectContaining({ phase: "committed" }),
    ]);
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
  });

  it("is not failed again by the finalizer when the live heartbeat already read the registered secrets", async () => {
    const { runId, marker } = await acceptedRun();
    await corruptRegisteredSecret(runId);
    // The heartbeat read them before it settled (and would have withheld the run had that read failed). A second read
    // here that failed would fail the running heartbeat's run for good.
    const finalized = await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", registeredSecretsRead: true });
    expect(finalized.phase).toBe("committed");
    expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
  });

  describe("when the registered-secret read fails for a reason that does not prove the material unprotectable", () => {
    /** The worker's own retry: the finalization is due again, and the worker picks it up. */
    async function dueAgain(runId: string) {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
    }

    it("defers a key file that cannot be opened (the real store, a missing key file), then commits when it can", async () => {
      const { runId, marker } = await acceptedRun();
      await registerSecret(runId);
      const keyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", `/nonexistent-${runId}/master.key`);
      await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([
        expect.objectContaining({ phase: "retryable_failure", failureCode: "native_run_secrets_unavailable" }),
      ]);
      expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
      vi.unstubAllEnvs();
      if (keyFile !== undefined) process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = keyFile;
      await dueAgain(runId);
      await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([expect.objectContaining({ phase: "committed" })]);
    });

    /**
     * A real database fault, with no stand-in: a role that may open one connection. A second connection of the role is refused
     * by the server with SQLSTATE 53300, as a pool under load is. The role may read only the table the secret read needs.
     */
    async function limitedRole(grant: boolean) {
      const role = `gg_limited_${++next}_${Date.now()}`;
      await db.execute(sql.raw(`create role ${role} login password 'limited-role-password' connection limit 1`));
      if (grant) await db.execute(sql.raw(`grant select on heartbeat_runs to ${role}`));
      const url = new URL(external ?? temporary.connectionString);
      url.username = role;
      url.password = "limited-role-password";
      return { role, url: url.toString() };
    }

    it("repeats a refused connection (a real SQLSTATE 53300) and reads the registered values once it is accepted", async () => {
      const { runId } = await acceptedRun();
      await registerSecret(runId);
      const { url } = await limitedRole(true);
      const holder = createDb(url, { maxConnections: 1 } as never);
      const limited = createDb(url, { maxConnections: 1 } as never);
      try {
        await holder.execute(sql`select 1`);
        // The holder frees the role's only connection while the read is still repeating.
        setTimeout(() => { void holder.$client.end({ timeout: 1 }); }, 80);
        const started = Date.now();
        await expect(readRegisteredSecrets(limited, { companyId, id: runId })).resolves.toEqual([registeredValue(runId)]);
        expect(Date.now() - started).toBeGreaterThanOrEqual(50);
      } finally {
        await limited.$client.end({ timeout: 1 });
        await holder.$client.end({ timeout: 1 }).catch(() => undefined);
      }
    });

    it("stops after three refused attempts and does not repeat a deterministic refusal", async () => {
      const { runId } = await acceptedRun();
      await registerSecret(runId);
      const busy = await limitedRole(true);
      const holder = createDb(busy.url, { maxConnections: 1 } as never);
      const limited = createDb(busy.url, { maxConnections: 1 } as never);
      const noAccess = await limitedRole(false);
      const denied = createDb(noAccess.url, { maxConnections: 1 } as never);
      try {
        await holder.execute(sql`select 1`);
        const started = Date.now();
        await expect(readRegisteredSecrets(limited, { companyId, id: runId })).rejects.toMatchObject({ cause: { code: "53300" } });
        expect(Date.now() - started).toBeGreaterThanOrEqual(150); // 50 + 100 ms between the three attempts
        const deniedAt = Date.now();
        await expect(readRegisteredSecrets(denied, { companyId, id: runId })).rejects.toMatchObject({ cause: { code: "42501" } });
        expect(Date.now() - deniedAt).toBeLessThan(150); // no pause: it was not repeated
      } finally {
        await Promise.all([limited, holder, denied].map((client) => client.$client.end({ timeout: 1 }).catch(() => undefined)));
      }
    });
  });

  describe("when the run's secrets stay unreadable through every retry", () => {
    const missingKeyFile = (runId: string) => `/nonexistent-${runId}/master.key`;

    async function restoreKey(original: string | undefined) {
      vi.unstubAllEnvs();
      if (original !== undefined) process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = original;
    }
    const dueAgain = (runId: string) =>
      db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));

    it("never reads as succeeded: it fails with a fixed message, keeps the answer closed, and Retry commits it once the key is back", async () => {
      const { issueId, runId, marker } = await acceptedRun();
      // The run's accepted terminal state is what a succeeded run's exhausted finalization used to project.
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"prpRunTerminalState":"succeeded"}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
      await registerSecret(runId);
      const original = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", missingKeyFile(runId));
      // Three quick pickups, then the two automatic backoffs, each followed by three more: nine pickups in all.
      let row = await finalization(runId);
      for (let pickup = 1; pickup <= 9; pickup += 1) {
        expect(row.phase, `before pickup ${pickup}`).not.toBe("terminal_failure");
        [row] = await reconcileNativeFinalizations(db, [runId]);
        expect(JSON.stringify((await storedResult(runId)).resultJson), `pickup ${pickup}`).toContain(marker);
        if (row.phase !== "terminal_failure") await dueAgain(runId);
      }
      expect(row).toMatchObject({ phase: "terminal_failure", failureCode: "native_finalization_retry_exhausted" });
      expect(row.failureDetail).toMatchObject({ originalFailureCode: "native_run_secrets_unavailable" });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run).toMatchObject({ status: "failed", errorCode: "native_run_secrets_unavailable" });
      expect(run.error).toContain("kept and not published");
      expect(JSON.stringify(run)).not.toContain(marker);
      expect(JSON.stringify(await commentsOf(issueId))).not.toContain(marker);
      expect((await storedResult(runId)).resultJson).not.toHaveProperty("outputWithheldAt");
      const [loaded] = await db.select({ retry: exhaustedNativeFinalizationJoinedSql(nativeRunFinalizations) }).from(heartbeatRuns)
        .leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(eq(heartbeatRuns.id, runId));
      expect(loaded.retry).toBe(true);
      // The saved answer never supplies a response while it is unpublished.
      const runOwn = { nativeResult: { schema: (CONTROL_PLANE_CONFORMANCE_RESULT as { schema: string }).schema, summary: "masked copy" } };
      expect(await withAcceptedNativeResult(db, run, runOwn)).toEqual(runOwn);
      // The task offers Retry for it, and the run count shows no provider turn was started.
      const task = () => db.select().from(issues).where(eq(issues.id, issueId)).then((rows) => rows[0]!);
      expect(await taskInterruptionPresentation(db, await task())).toMatchObject({ state: "failed", canRetry: true, observedRunId: runId });
      const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.nativeIssueId, issueId)).then((rows) => rows.length);
      expect(await runs()).toBe(1);
      // The key is repaired. Retry re-applies the saved answer, with no new provider run, and it commits unchanged.
      await restoreKey(original);
      const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: "board-user", actorSource: "session",
        idempotencyKey: `retry-${runId}`, observedRunId: runId });
      expect(receipt).toMatchObject({ accepted: true, stale: false, observedRunId: runId, finalizeRunId: runId });
      await refinalizeSavedNativeResult(db, { companyId, runId });
      expect(await finalization(runId)).toMatchObject({ phase: "committed" });
      expect(await runs()).toBe(1);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual([expect.objectContaining({ status: "succeeded" })]);
      expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
      expect((await storedResult(runId)).resultJson).not.toHaveProperty("outputWithheldAt");
    }, 60_000);

    it("shows a conversation's answer exactly once after Retry, and again after presentation repair (the agent never goes silent)", async () => {
      const { issueId, runId, marker, userId } = await acceptedRun({ conversation: true });
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"prpRunTerminalState":"succeeded"}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
      await registerSecret(runId);
      const original = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", missingKeyFile(runId));
      let row = await finalization(runId);
      for (let pickup = 1; pickup <= 9 && row.phase !== "terminal_failure"; pickup += 1) {
        [row] = await reconcileNativeFinalizations(db, [runId]);
        if (row.phase !== "terminal_failure") await dueAgain(runId);
      }
      expect(row).toMatchObject({ phase: "terminal_failure" });
      const replies = () => db.select().from(issueComments).where(eq(issueComments.createdByRunId, runId));
      const task = () => db.select().from(issues).where(eq(issues.id, issueId)).then((rows) => rows[0]!);
      expect(await replies()).toEqual([]);
      expect(await task()).toMatchObject({ status: "in_review", conversationState: "active" });
      await restoreKey(original);
      const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
        idempotencyKey: `retry-${runId}`, observedRunId: runId });
      expect(receipt).toMatchObject({ accepted: true, finalizeRunId: runId });
      // The same turn is eligible for its reply again: the conversation is not left in review.
      expect(await task()).toMatchObject({ status: "in_progress", conversationState: "active" });
      await refinalizeSavedNativeResult(db, { companyId, runId });
      expect(await finalization(runId)).toMatchObject({ phase: "committed" });
      const work = nativeResponsePresentationWork(db);
      for (const entry of await work.load({ companyId, issueId, runId })) await work.check(entry);
      expect(await replies()).toEqual([expect.objectContaining({ body: marker, authorAgentId: agentId })]);
      // Presentation repair, run again, posts nothing more.
      await reconcileNativeFinalizations(db, [runId]);
      for (const entry of await work.load({ companyId, issueId, runId })) await work.check(entry);
      expect(await replies()).toHaveLength(1);
    }, 60_000);

    it("leaves a plain task alone on Retry while an unrelated active chat exists, and rolls nothing back", async () => {
      // The chat: an active conversation whose turn is the run its task executes, with a matching generation.
      const chat = await acceptedRun({ conversation: true });
      const plain = await acceptedRun();
      // The plain task's run carries the same marks (a generation in its context), but its task is not a conversation.
      await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"conversationSessionGeneration":0}'::jsonb`,
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"prpRunTerminalState":"succeeded"}'::jsonb` }).where(eq(heartbeatRuns.id, plain.runId));
      await db.update(issues).set({ executionRunId: plain.runId }).where(eq(issues.id, plain.issueId));
      await registerSecret(plain.runId);
      const original = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", missingKeyFile(plain.runId));
      let row = await finalization(plain.runId);
      for (let pickup = 1; pickup <= 9 && row.phase !== "terminal_failure"; pickup += 1) {
        [row] = await reconcileNativeFinalizations(db, [plain.runId]);
        if (row.phase !== "terminal_failure") await dueAgain(plain.runId);
      }
      expect(row).toMatchObject({ phase: "terminal_failure" });
      // A later write for the exhaustion left the plain task in review, still named as its run's task.
      await db.update(issues).set({ executionRunId: plain.runId, status: "in_review" }).where(eq(issues.id, plain.issueId));
      await restoreKey(original);
      const [owner] = await db.select({ id: issues.createdByUserId }).from(issues).where(eq(issues.id, plain.issueId));
      const receipt = await requestTaskRetry({ db, companyId, issueId: plain.issueId, actorId: owner?.id ?? "board-user", actorSource: "session",
        idempotencyKey: `retry-${plain.runId}`, observedRunId: plain.runId });
      expect(receipt).toMatchObject({ accepted: true, finalizeRunId: plain.runId });
      // The rearm took effect (nothing rolled back) and left the plain task's status as the exhaustion set it.
      expect(await finalization(plain.runId)).toMatchObject({ phase: expect.stringMatching(/workspace_finalizing|arbitrating/), failureCode: null });
      expect(await db.select().from(issues).where(eq(issues.id, plain.issueId))).toEqual([expect.objectContaining({ status: "in_review" })]);
      expect(await db.select().from(issues).where(eq(issues.id, chat.issueId))).toEqual([expect.objectContaining({ status: "in_progress", conversationState: "active" })]);
    }, 60_000);

    it("recovers by itself when the key returns during a backoff, before the budget is used up", async () => {
      const { runId, marker } = await acceptedRun();
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"prpRunTerminalState":"succeeded"}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
      await registerSecret(runId);
      const original = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", missingKeyFile(runId));
      let row = await finalization(runId);
      for (let pickup = 1; pickup <= 3; pickup += 1) {
        [row] = await reconcileNativeFinalizations(db, [runId]);
        await dueAgain(runId);
      }
      // The third failure used the quick budget: the longer backoff is scheduled and the run is still not finished.
      expect(row).toMatchObject({ phase: "retryable_failure" });
      expect(row.recoveryHistory).toEqual([expect.objectContaining({ kind: "automatic_finalization_backoff", delayMs: 120_000 })]);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual([expect.objectContaining({ status: "running" })]);
      await restoreKey(original);
      await dueAgain(runId);
      await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([expect.objectContaining({ phase: "committed" })]);
      expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
    }, 60_000);
  });

  describe("when the output copy of the registered values is malformed", () => {
    const toolRegistry = () => secretStore.createRunSecretRedactionRegistry(db);
    const corrupt = (runId: string, key: string) => db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
      ${sql.raw(`'{${key},0,material}'`)}, '{"corrupt": true}'::jsonb) where id = ${runId}`);
    /** A tool handed the run a secret: the gateway registers it in both stores, with independent material. */
    async function registerInBothStores(runId: string) {
      await registerSecret(runId);
      await toolRegistry().registerToolValues(companyId, runId, [registeredValue(runId)]);
      expect(await toolRegistry().redactionValuesForRun(companyId, runId)).toEqual([registeredValue(runId)]);
    }
    const text = async (runId: string) => JSON.stringify((await storedResult(runId)).resultJson);
    const pieces = (value: string) => Array.from({ length: value.length - 5 }, (_, at) => value.slice(at, at + 6));
    const expectNoPiece = async (runId: string) => {
      for (const piece of pieces(registeredValue(runId))) expect(await text(runId), `piece ${piece}`).not.toContain(piece);
    };
    const pickup = (runId: string) => reconcileNativeFinalizations(db, [runId]);
    const deferred = { phase: "retryable_failure", failureCode: "native_run_secrets_unavailable" };

    it("keeps the answer, masked by the values the tool registry proves it holds, and keeps publication closed", async () => {
      const { issueId, runId, marker } = await acceptedRun({ secretInSummary: "whole" });
      await registerInBothStores(runId);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      const before = await storedResult(runId);
      expect(await text(runId)).toContain(registeredValue(runId));
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      const after = await storedResult(runId);
      expect(await text(runId)).toContain(marker);
      await expectNoPiece(runId);
      expect(after.resultJson).toHaveProperty("outputWithheldAt");
      expect(after.canonicalSha256).toBe(before.canonicalSha256);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual([expect.objectContaining({ status: "failed" })]);
      expect(JSON.stringify(await commentsOf(issueId))).not.toContain(marker);
    });

    it("leaves no 6-character piece of a value at the edge of a kept string (the redaction floor is 8)", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "fragment" });
      await registerInBothStores(runId);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      expect(await text(runId)).toContain(registeredValue(runId).slice(0, 6));
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).toContain(marker);
      await expectNoPiece(runId);
    });

    it("masks the spans that carry a piece of a value, and keeps the rest of the prose", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "whole" });
      await registerInBothStores(runId);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      // A piece in the middle of a sentence, which neither a whole value nor an edge test reaches.
      await db.update(nativeRunResults).set({ resultJson: sql`jsonb_set(${nativeRunResults.resultJson}, '{result,summary}',
        to_jsonb(${`${marker} then ${registeredValue(runId).slice(2, 12)} and more text`}::text))` }).where(eq(nativeRunResults.runId, runId));
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).toContain(marker);
      expect(await text(runId)).toContain("and more text");
      await expectNoPiece(runId);
    });

    it("replaces the text only when the lookup succeeded and the registry holds none of the output values", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "whole" });
      await registerSecret(runId);
      await toolRegistry().registerToolValues(companyId, runId, [`other-${randomUUID()}`]);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).not.toContain(marker);
      await expectNoPiece(runId);
    });

    it("masks when each value is readable from one copy or the other: output A damaged, the registry holds A, the output holds B", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "second" });
      const b = registeredValue(`${runId}:b`);
      await secretStore.createRunOutputSecretStore(db).registerAll(companyId, runId, [registeredValue(runId), b]);
      await toolRegistry().registerToolValues(companyId, runId, [registeredValue(runId)]);
      await corrupt(runId, "paperclipOutputSecretRedactions"); // entry 0 only (A)
      expect(await text(runId)).toContain(b);
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).toContain(marker);
      expect(await text(runId)).not.toContain(b);
      expect(await text(runId)).not.toContain(b.slice(0, 6));
      await expectNoPiece(runId);
    });

    it("masks a value registered only in the registry: output A damaged, the registry holds A and B, the answer echoes B", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "second" });
      const b = registeredValue(`${runId}:b`);
      await registerSecret(runId);
      await toolRegistry().registerToolValues(companyId, runId, [registeredValue(runId), b]);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      expect(await text(runId)).toContain(b);
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).toContain(marker);
      expect(await text(runId)).not.toContain(b);
      expect(await text(runId)).not.toContain(b.slice(0, 6));
    });

    it("replaces the text when a value cannot be resolved from either copy: output B damaged, the registry holds only A", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "second" });
      const b = registeredValue(`${runId}:b`);
      await secretStore.createRunOutputSecretStore(db).registerAll(companyId, runId, [registeredValue(runId), b]);
      await toolRegistry().registerToolValues(companyId, runId, [registeredValue(runId)]);
      await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
        '{paperclipOutputSecretRedactions,1,material}', '{"corrupt": true}'::jsonb) where id = ${runId}`);
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).not.toContain(marker);
      expect(await text(runId)).not.toContain(b);
    });

    it("replaces the text when the registry holds the fingerprint but its value does not hash to it", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "whole" });
      await registerSecret(runId);
      await toolRegistry().registerToolValues(companyId, runId, [`impostor-${randomUUID()}`]);
      // The registry entry claims the output value's fingerprint, but its material resolves to another value.
      const [fingerprint] = await db.execute(sql`select context_snapshot #>> '{paperclipOutputSecretRedactions,0,fingerprintSha256}' as f from heartbeat_runs where id = ${runId}`) as unknown as Array<{ f: string }>;
      await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
        '{paperclipSecretRedactions,0,fingerprintSha256}', to_jsonb(${fingerprint.f}::text)) where id = ${runId}`);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).not.toContain(marker);
    });

    it("replaces the text when the registry is empty, or is itself malformed: a malformed fallback is a permanent cause", async () => {
      const empty = await acceptedRun({ secretInSummary: "whole" });
      await registerSecret(empty.runId);
      await corrupt(empty.runId, "paperclipOutputSecretRedactions");
      await expect(pickup(empty.runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(empty.runId)).not.toContain(empty.marker);
      const both = await acceptedRun({ secretInSummary: "whole" });
      await registerInBothStores(both.runId);
      await corrupt(both.runId, "paperclipOutputSecretRedactions");
      await corrupt(both.runId, "paperclipSecretRedactions");
      await expect(pickup(both.runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(both.runId)).not.toContain(both.marker);
      await expectNoPiece(both.runId);
    });

    it("names a value by what its material resolves to: an absent fingerprint with intact material is covered, and masked", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "second" });
      const b = registeredValue(`${runId}:b`);
      await secretStore.createRunOutputSecretStore(db).registerAll(companyId, runId, [registeredValue(runId), b]);
      await toolRegistry().registerToolValues(companyId, runId, [registeredValue(runId)]);
      await corrupt(runId, "paperclipOutputSecretRedactions"); // A damaged; the registry holds A
      await db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot #- '{paperclipOutputSecretRedactions,1,fingerprintSha256}' where id = ${runId}`);
      expect(await text(runId)).toContain(b);
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).toContain(marker);
      expect(await text(runId)).not.toContain(b);
    });

    it("replaces the text when an entry has neither its fingerprint nor readable material: the value cannot be named or resolved", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "second" });
      const b = registeredValue(`${runId}:b`);
      await secretStore.createRunOutputSecretStore(db).registerAll(companyId, runId, [registeredValue(runId), b]);
      await toolRegistry().registerToolValues(companyId, runId, [registeredValue(runId)]);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot #- '{paperclipOutputSecretRedactions,1,fingerprintSha256}',
        '{paperclipOutputSecretRedactions,1,material}', '{"corrupt": true}'::jsonb) where id = ${runId}`);
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).not.toContain(marker);
      expect(await text(runId)).not.toContain(b);
    });

    it("defers when the registry's material has a valid shape but fails authentication, then masks once the registry is repaired", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "whole" });
      await registerInBothStores(runId);
      const [good] = await db.execute(sql`select context_snapshot #> '{paperclipSecretRedactions,0,material}' as m from heartbeat_runs where id = ${runId}`) as unknown as Array<{ m: unknown }>;
      // Valid scheme, iv, tag and a ciphertext of the right shape: only the authentication fails (no stand-in).
      await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
        '{paperclipSecretRedactions,0,material,ciphertext}', to_jsonb(encode(decode(md5(random()::text), 'hex'), 'base64'))) where id = ${runId}`);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining(deferred)]);
      expect(await text(runId)).toContain(marker);
      expect(await text(runId)).toContain(registeredValue(runId));
      await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
        '{paperclipSecretRedactions,0,material}', ${JSON.stringify(good.m)}::jsonb) where id = ${runId}`);
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      await expectNoPiece(runId);
      expect(await text(runId)).toContain(marker);
    });

    it("defers while the tool registry cannot be read for a reason that may pass (a missing key file), then masks", async () => {
      const { runId, marker } = await acceptedRun({ secretInSummary: "whole" });
      await registerInBothStores(runId);
      await corrupt(runId, "paperclipOutputSecretRedactions");
      const original = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", `/nonexistent-${runId}/master.key`);
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining(deferred)]);
      expect(await text(runId)).toContain(marker);
      expect((await storedResult(runId)).resultJson).not.toHaveProperty("outputWithheldAt");
      vi.unstubAllEnvs();
      if (original !== undefined) process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = original;
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      await expect(pickup(runId)).resolves.toEqual([expect.objectContaining({ phase: "terminal_failure", failureCode: WITHHELD })]);
      expect(await text(runId)).toContain(marker);
      await expectNoPiece(runId);
    });
  });

  it("never supplies a run's response from a result whose finalization was withheld, even before its text is rewritten", async () => {
    const { runId, marker } = await acceptedRun();
    const run = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then((rows) => rows[0]!);
    const runOwn = { nativeResult: { schema: (CONTROL_PLANE_CONFORMANCE_RESULT as { schema: string }).schema, summary: "the run's own, masked copy" } };
    // A finalization that failed for another reason still supplies it, as before.
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: "native_workspace_sync_out_retry_exhausted" })
      .where(eq(nativeRunFinalizations.runId, runId));
    expect(JSON.stringify(await withAcceptedNativeResult(db, run, runOwn))).toContain(marker);
    await db.update(nativeRunFinalizations).set({ failureCode: WITHHELD }).where(eq(nativeRunFinalizations.runId, runId));
    expect(await withAcceptedNativeResult(db, run, runOwn)).toEqual(runOwn);
  });
});
