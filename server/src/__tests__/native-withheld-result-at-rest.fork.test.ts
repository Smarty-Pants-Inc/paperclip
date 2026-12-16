import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import {
  agents,
  companies,
  completionContracts,
  createDb,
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
import { finalizeNativeRun, recordNativeFinalizationFailure } from "../services/native-runtime/native-run-finalizer.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { nativeResultCommitWork } from "../services/native-runtime/native-result-commit-work.js";
import { exhaustedNativeFinalizationJoinedSql, refinalizeSavedNativeResult } from "../services/native-runtime/exhausted-finalization-retry.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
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
  async function acceptedRun() {
    const n = ++next;
    const id = (part: number) => `73000000-0000-4000-8000-${String(n * 10 + part).padStart(12, "0")}`;
    const [issueId, contractId, runId] = [id(3), id(4), id(5)];
    const marker = `WITHHELD-MARKER-${runId}`;
    await db.insert(issues).values({
      id: issueId, companyId, title: `Withheld result ${n}`, status: "in_progress", assigneeAgentId: agentId, workMode: "standard",
    });
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "withheld-test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "withheld-test", objective: "Withheld result", criteria: [{ id: "objective", requirement: "Keep it" }] },
      canonicalSha256: `withheld-contract-${n}`, createdByActorType: "system", createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      runtimeModeReason: "persisted_before_kill_switch", nativeIssueId: issueId, nativeSessionId: runId,
      runnerInstanceId: contractId, completionContractId: contractId,
      completionContractSha256: `withheld-contract-${n}`, contextSnapshot: { issueId },
    });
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
      result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: marker },
      terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      callerResultId: `withheld-result-${n}`,
    });
    await db.insert(workspaceOperations).values({
      companyId, heartbeatRunId: runId, issueId, phase: "workspace_finalize", status: "succeeded",
    });
    return { issueId, runId, marker };
  }

  /** The run's own registered secret value, stored by the real store. */
  async function registerSecret(runId: string) {
    await secretStore.createRunOutputSecretStore(db).registerAll(companyId, runId, [`registered-value-${runId}`]);
    expect(await secretStore.createRunOutputSecretStore(db).valuesForRun(companyId, runId)).toEqual([`registered-value-${runId}`]);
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
    await recordNativeFinalizationFailure({
      db, runId, error: new Error(WITHHELD), projectRunStatus: true, permanent: true,
    });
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

  it("is rolled back with the failure record when a later write of that transaction fails", async () => {
    const { runId, marker } = await acceptedRun();
    const before = await finalization(runId);
    const name = `refuse_run_update_${runId.replace(/-/g, "")}`;
    await db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if new.id = '${runId}' then raise exception 'fixture: the run row refuses this update'; end if; return new; end $$`));
    await db.execute(sql.raw(`create trigger ${name} before update on heartbeat_runs for each row execute function ${name}()`));
    try {
      await expect(recordNativeFinalizationFailure({
        db, runId, error: new Error(WITHHELD), projectRunStatus: true, permanent: true,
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

  it("is withheld when another process recovers the run and its registered secrets cannot be read, and no comment is posted", async () => {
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
    const dropped = () => Object.assign(new Error("fixture: connection closed"), { code: "CONNECTION_CLOSED" });
    const sqlstate = (code: string) => () => Object.assign(new Error("fixture: the query failed"), { name: "PostgresError", code });

    /** The worker's own retry: the finalization is due again, and the worker picks it up. */
    async function dueAgain(runId: string) {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
    }

    function failReads(error: () => Error) {
      const real = secretStore.createRunOutputSecretStore;
      vi.spyOn(secretStore, "createRunOutputSecretStore").mockImplementation((database) => ({
        ...real(database),
        valuesForRun: async () => { throw error(); },
      }));
    }

    it.each([
      ["a dropped connection", dropped],
      ["SQLSTATE 08006 (a connection failure)", sqlstate("08006")],
      ["SQLSTATE 53300 (too many connections)", sqlstate("53300")],
    ])("retries %s once and commits the accepted answer", async (_name, fault) => {
      const { runId, marker } = await acceptedRun();
      await registerSecret(runId);
      const real = secretStore.createRunOutputSecretStore;
      let calls = 0;
      vi.spyOn(secretStore, "createRunOutputSecretStore").mockImplementation((database) => ({
        ...real(database),
        valuesForRun: async (company, run) => {
          if (++calls === 1) throw fault();
          return real(database).valuesForRun(company, run);
        },
      }));
      const finalized = await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
      expect(calls).toBe(2);
      expect(finalized.phase).toBe("committed");
      expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
    });

    it("does not repeat a deterministic SQL error, and defers it", async () => {
      const { runId, marker } = await acceptedRun();
      await registerSecret(runId);
      let calls = 0;
      failReads(() => { calls += 1; return sqlstate("42P01")(); });
      await expect(finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" })).rejects.toThrow(/native_run_secrets_unavailable/);
      expect(calls).toBe(1);
      expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
    });

    it.each([["08006", "a connection failure"], ["53300", "too many connections"], ["57P01", "the server shutting down"]])(
      "defers SQLSTATE %s (%s), keeps the answer, and the worker commits it on the next pickup", async (code) => {
        const { issueId, runId, marker } = await acceptedRun();
        await registerSecret(runId);
        failReads(sqlstate(code));
        await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([
          expect.objectContaining({ phase: "retryable_failure", failureCode: "native_run_secrets_unavailable" }),
        ]);
        expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
        expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual([expect.objectContaining({ status: "running" })]);
        expect(JSON.stringify(await commentsOf(issueId))).not.toContain(marker);
        vi.restoreAllMocks();
        await dueAgain(runId);
        await expect(reconcileNativeFinalizations(db, [runId])).resolves.toEqual([expect.objectContaining({ phase: "committed" })]);
        expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
      });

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

    it("keeps the result closed and does not fail the run for good while the connection stays down", async () => {
      const { issueId, runId, marker } = await acceptedRun();
      await registerSecret(runId);
      failReads(dropped);
      await expect(finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" })).rejects.toThrow(/native_run_secrets_unavailable/);
      expect(await finalization(runId)).not.toMatchObject({ phase: "terminal_failure" });
      expect(await finalization(runId)).not.toMatchObject({ phase: "committed" });
      expect(JSON.stringify((await storedResult(runId)).resultJson)).toContain(marker);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual([expect.objectContaining({ status: "running" })]);
      expect(JSON.stringify(await commentsOf(issueId))).not.toContain(marker);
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
      await db.update(heartbeatRuns).set({ resultJson: { prpRunTerminalState: "succeeded" } }).where(eq(heartbeatRuns.id, runId));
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

    it("recovers by itself when the key returns during a backoff, before the budget is used up", async () => {
      const { runId, marker } = await acceptedRun();
      await db.update(heartbeatRuns).set({ resultJson: { prpRunTerminalState: "succeeded" } }).where(eq(heartbeatRuns.id, runId));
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
