// test-budget:allow-standalone-db: one database for warm sessions that close on a real Runner and an object store.
import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { chmod, readFile, readdir, readlink, rename, rm, stat, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import type { AddressInfo } from "node:net";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { activityLog, companies, completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups,
  nativeRunFinalizations } from "@paperclipai/db";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary-hq.js";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { ingress, installProvider, sandbox, unseal } from "../../__tests__/helpers/warm-pi-box.js";
import { getStorageService } from "../../storage/index.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { releasableRetainedOrphanCondition } from "../environment-retained-orphan-settlement.js";
import { replacedSandboxUnsaved } from "../replaced-sandbox-cleanup.js";
import { warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { AgentDirectoryOperationBusyError } from "../agent-directory-working-copies.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { verifyNativeHarnessBackupStampAsync } from "./native-harness-backup-stamp.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { materializeAsset } from "./runtime-context.js";
import { storeStillHolds } from "./native-turn-end-backup.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const hash = (value: string) => createHash("sha256").update(value).digest("hex");
/** A save is proved by one question for exactly the version it made. The close's own question asks what the store would serve now, without a version. */
const PROOF = "HEAD of the saved version";
const kind = (request: { method: string; path: string }) => request.method === "HEAD" && request.path.includes("versionId=") ? PROOF : request.method;

async function files(root: string) {
  const found: Record<string, string> = {};
  for (const entry of await readdir(root, { recursive: true, withFileTypes: true })) {
    const path = join(entry.parentPath, entry.name), name = path.slice(root.length + 1);
    if (name !== "runner-state.json" && !entry.isDirectory()) found[name] = entry.isSymbolicLink() ? await readlink(path) : hash(await readFile(path, "utf8"));
  }
  return found;
}

describeEmbeddedPostgres("one session backup a run", () => {
  const environment = nativeRestartFixture();
  const store = createMaintenanceS3Boundary({ versioned: true });
  beforeAll(async () => {
    await new Promise<void>(resolve => store.server.listen(0, "127.0.0.1", resolve));
    vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${(store.server.address() as AddressInfo).port}`);
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
  });
  afterAll(async () => {
    vi.unstubAllEnvs();
    await new Promise<void>(resolve => { store.server.close(() => resolve()); store.server.closeAllConnections(); });
    expect(store.snapshot().errors).toEqual([]);
  });

  /** One turn of a real warm Runner, the save at its end, then `between`, then the close of its box. */
  async function warmSession(options: { since?: string; mapped?: boolean; finalized?: boolean; between?: (box: Box) => Promise<unknown>;
    /** Runs when the close has decided on a full save and takes the session out of the box. */
    onTransfer?: (box: Box) => Promise<unknown>;
    /** Collects the agent's files at the close. While the agent's folder is in use it says so, and the close is tried again. */
    collect?: () => Promise<void> } = {}) {
    const { since, mapped = false, finalized = true, onTransfer, collect } = options;
    vi.stubEnv("PAPERCLIP_KEEP_TURN_END_BACKUP_SINCE", since);
    const providerKey = mapped ? "boat" : "test-container";
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, runId), remoteCwd = join(workspace, "box");
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner"), pack = join(runtime, "provider-pack");
    const remoteState = join(runtime, "sessions", hash(native.normalizedSessionId), "runner");
    const history = join("pi-sessions", hash(native.normalizedSessionId), "session.jsonl");
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    await installProvider(pack, workspace, join(remoteState, history), mapped, "");
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Finish the fixture.", workspace: { id: runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Finished.", completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.insert(environments).values({ id: environmentId, name: `Box ${runId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: providerKey, providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", startedAt: new Date(), runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, runId));
    const tunnel = await ingress(workspace, 0);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    const root = scopedRunnerdStateRoot(execution), scopeDigest = root.split("/").at(-1)!;
    const log: string[] = [];
    let copies = 0, transferred: (() => Promise<unknown>) | undefined;
    const runner = sandbox(tunnel.runnerPort, false, mapped, () => false, async () => { copies++; await transferred?.(); }, async () => {});
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey,
      environmentId, leaseId, remoteCwd, runner, effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true,
        nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false, independentControlCommands: true,
        incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
      sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
      async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
          generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } };
    const rows = () => db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId)).orderBy(asc(nativeHarnessBackups.createdAt));
    const stamp = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]?.metadata?.nativeHarnessBackup;
    const box = { db, companyId, agentId, runId, leaseId, execution, remoteState, history, leaseStamp: stamp, saved: join(root, "failover-backups", "current", "runner"), rows };
    try {
      expect(await executePaperclipNativeSession({ db, execution, useRunnerd: true, runnerInstanceId: native.runnerInstanceId,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
        runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        onLog: async (stream, chunk) => { log.push(`${stream} ${chunk}`); },
        instructionWorkingCopy: collect && { runId, root: workspace, hasChanges: async () => true, checkpointWarm: async () => true, collectStopped: collect } })).toMatchObject({ exitCode: 0, timedOut: false });
      if (finalized) await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await waitForCondition("the save at the turn's end", async () => (await stamp()) != null, 20_000);
      const [turnEnd] = await rows(), turnEndStamp = await stamp(), turnEndCopies = copies;
      await options.between?.(box);
      const requests = store.snapshot().requests.length, logged = log.length;
      transferred = onTransfer && (() => onTransfer(box));
      const close = () => closeWarmNativeSessionsForEnvironment({ environmentId, reason: "the box closes" });
      let result = await close();
      for (let retries = 0; result.busy && retries < 3; retries++) result = await close();
      expect(result).toMatchObject({ closed: 1, failed: 0 });
      const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      return { ...box, turnEnd: turnEnd!, turnEndStamp, stamp: await stamp(), after: await rows(), owner: owner!, providerLeaseId, scopeDigest, workspace,
        copies: copies - turnEndCopies, log: log.slice(logged),
        requests: store.snapshot().requests.slice(requests).filter(request => request.path.includes(scopeDigest)).map(kind) };
    } finally {
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      await tunnel.close();
      await unseal(workspace);
    }
  }
  /** Whether a second server, a process of its own, would start this session's next run now or wait for this server to let it go. */
  async function onAnotherServer(box: Box) {
    // The database's address can hold a password. A failed command's error repeats its arguments and its output, so the
    // address goes in on stdin, and the error that leaves here is one of our own.
    const question = JSON.stringify({ url: environment.current.temporary.connectionString, execution: box.execution,
      runId: box.runId, savedAt: ((await box.leaseStamp()) as { completedAt: string }).completedAt });
    const asked = promisify(execFile)(process.execPath, ["--import", createRequire(import.meta.url).resolve("tsx"), "--input-type=module", "--eval", `
      import { createDb } from "@paperclipai/db";
      import { waitForLiveWarmSessionOwner } from "./src/services/native-runtime/remote-warm-session-recovery.ts";
      let input = "";
      for await (const chunk of process.stdin) input += chunk;
      const { url, execution, runId, savedAt } = JSON.parse(input);
      const answer = await waitForLiveWarmSessionOwner({ db: createDb(url), execution, priorRunId: runId, checkpointedAt: async () => new Date(savedAt) })
        .then(() => "starts", error => error.name);
      process.stdout.write("answer=" + answer, () => process.exit(0));`],
    { cwd: createRequire(import.meta.url).resolve("../../../package.json").replace(/\/package\.json$/u, ""), timeout: 120_000 });
    asked.child.stdin!.on("error", () => undefined).end(question);
    const { stdout } = await asked.catch((error: { code?: unknown; signal?: unknown }) => {
      throw new Error(`The second server ended early: code ${Number(error.code)}, signal ${/^SIG[A-Z]+$/u.exec(String(error.signal))?.[0] ?? "none"}`);
    });
    return /answer=(\w+)/u.exec(stdout)?.[1];
  }
  type Session = Awaited<ReturnType<typeof warmSession>>;
  type Box = Pick<Session, "db" | "companyId" | "agentId" | "runId" | "leaseId" | "execution" | "remoteState" | "history" | "leaseStamp" | "saved" | "rows">;
  const twoBackups = (session: Session) => {
    expect(session.after.map(row => row.status)).toEqual(["superseded", "current"]);
    expect(session.after.every(row => !("close" in row.reference))).toBe(true);
    expect(session.requests).toEqual(expect.arrayContaining(["PUT", PROOF]));
    expect(session.stamp).not.toEqual(session.turnEndStamp);
  };
  /**
   * The first close of a server process is a sample: it saves in full and compares. Here that first comparison cannot be
   * made, so the next close is the sample, and there the server's own copy of the turn's backup is damaged just before the
   * two are compared. Every later close then saves in full, until the switch is set to a later time. Each case starts there.
   */
  let on: string | undefined;
  const differed = (box: Box) => box.db.select().from(activityLog).where(eq(activityLog.action, "native_harness_backup.turn_end_differed"));
  async function switchedOn() {
    if (on) return on;
    const since = "2026-01-01T00:00:00Z";
    const uncompared = await warmSession({ since, onTransfer: box => rm(join(box.saved, "runner-state.json"), { force: true }) });
    twoBackups(uncompared);
    expect(await differed(uncompared)).toEqual([]);
    const sample = await warmSession({ since, onTransfer: box => writeFile(join(box.saved, box.history), "damaged\n") });
    twoBackups(sample);
    expect(await differed(sample)).toMatchObject([
      { companyId: sample.companyId, runId: null, agentId: null, details: { runId: sample.runId, backupId: sample.turnEnd.id, differingEntries: 1, journal: null } }]);
    const ended = await warmSession({ since });
    twoBackups(ended);
    // Neither a sample nor a close after a difference asks the store anything beyond its own save.
    for (const session of [uncompared, sample, ended]) expect(session.requests).not.toContain("HEAD");
    return on = new Date(Date.now() + 1).toISOString();
  }

  it("samples until one comparison is done, and ends the keeping once it differs, until it is switched on again", async () => {
    expect((await warmSession({ since: await switchedOn() })).after).toHaveLength(1);
  }, 120_000);

  it.each([["", false, "none"], [" when the provider maps file modes", true, "none"], [" when saves are packed", false, "zstd"]])("keeps the turn's backup when nothing changed%s", async (_, mapped, encoding) => {
    const since = await switchedOn();
    vi.stubEnv("PAPERCLIP_HARNESS_BACKUP_ENCODING", encoding);
    const session = await warmSession({ since, mapped }).finally(() => vi.stubEnv("PAPERCLIP_HARNESS_BACKUP_ENCODING", undefined));
    expect(session.after).toHaveLength(1);
    const [kept] = session.after;
    expect(kept).toMatchObject({ id: session.turnEnd.id, status: "current", manifestSha256: session.turnEnd.manifestSha256,
      createdAt: session.turnEnd.createdAt });
    const { close, ...reference } = kept!.reference as Record<string, unknown>;
    expect(reference).toEqual(session.turnEnd.reference);
    expect(reference.encoding).toBe(encoding === "zstd" ? "zstd" : undefined);
    expect(close).toMatchObject({ at: expect.any(String), folderSha256: expect.stringMatching(/^[0-9a-f]{64}$/), versionId: expect.any(String) });
    const note = (close as { journal: { sha256: string; lastControllerCommandSeq: number; compactedThroughControllerSeq: number;
      processedCommands: Record<string, { commandType: string }>; processedCommandFingerprints: Record<string, string> } }).journal;
    // One HEAD instead of a second upload, download and transfer out of the box.
    expect(session.requests).toEqual(["HEAD"]);
    expect(session.copies).toBe(0);
    // The run's log is sealed when the run ends. Of a later line it takes only the transport's own; any other marks the log incomplete.
    expect(session.log.filter(line => !/^stderr \[paperclip-runner\] transport mode=/u.test(line))).toEqual([]);
    expect(session.stamp).toEqual(session.turnEndStamp);
    expect(await verifyNativeHarnessBackupStampAsync(session.stamp, session.providerLeaseId, new AbortController().signal)).toBe(true);

    // Another server restores it from the store: the closed box's folder, with the journal as the turn left it.
    const backupRoot = join(session.workspace, "restored");
    expect(await restoreDurableNativeHarnessBackup({ db: session.db, storage: getStorageService(), companyId: session.companyId,
      scopeDigest: session.scopeDigest, backupRoot })).toBe(true);
    const restored = join(backupRoot, "current", "runner");
    expect(await files(restored)).toEqual(await files(session.remoteState));
    const journal = async (path: string) => JSON.parse(await readFile(join(path, "runner-state.json"), "utf8"));
    const [before, closed] = [await journal(restored), await journal(session.remoteState)];
    expect(before.lifecycle).toBe("suspended");
    expect(before.nextSourceSeq).toBe(closed.nextSourceSeq);
    expect(Object.values(note.processedCommands).map(command => command.commandType).sort()).toEqual(["runner.drain", "runner.suspend"]);
    // Nothing of the closed journal is lost: the restored one and the note give it back whole.
    const { sha256, ...last } = note;
    expect({ ...before, ...last, processedCommands: { ...before.processedCommands, ...last.processedCommands },
      processedCommandFingerprints: { ...before.processedCommandFingerprints, ...last.processedCommandFingerprints } }).toEqual(closed);
    expect(sha256).toBe(hash(await readFile(join(session.remoteState, "runner-state.json"), "utf8")));
  }, 120_000);

  it("lets a second server go on with the session once the close is over, and not before", async () => {
    let whileOpen: string | undefined, whileCollecting: unknown;
    const recorded = async (box: Box) => (await box.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, box.runId)))[0]!.failureDetail?.warmSessionClosed;
    let open: Box | undefined;
    const session = await warmSession({ since: await switchedOn(), between: async box => { open = box; whileOpen = await onAnotherServer(box); },
      // The backup is kept by now, and the agent's files are still being collected.
      collect: async () => { whileCollecting = [(await open!.rows()).map(row => "close" in row.reference), await recorded(open!)]; } });
    expect(session.after).toHaveLength(1);
    expect([whileOpen, whileCollecting]).toEqual(["NativeControllerRecoveryWaitingError", [[true], undefined]]);
    // The waiting run asks the server that held the session. It answers, and is still running.
    await session.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
      warmOwnerHandoverHint({ companyId: session.companyId, runId: session.runId, controllerBootId: currentControllerBootId() })));
    await waitForCondition("the record of the close", async () => (await recorded(session)) != null, 20_000);
    expect(await onAnotherServer(session)).toBe("starts");
  }, 240_000);

  it("counts the turn as saved for a sandbox that was replaced since, so that its disk can go", async () => {
    // The turn's backup is captured before its run ends. The close is what proves that it covers that end.
    const session = await warmSession({ since: await switchedOn() });
    expect(session.after.map(row => "close" in row.reference)).toEqual([true]);
    const { db, companyId, runId, leaseId } = session;
    const finishedAt = new Date(Date.parse((session.stamp as { completedAt: string }).completedAt) + 1);
    await db.update(heartbeatRuns).set({ finishedAt }).where(eq(heartbeatRuns.id, runId));
    const [lease] = await db.update(environmentLeases).set({ status: "failed", cleanupStatus: "success", metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
      remoteExecutionTermination: { state: "stopped", leaseId, runId },
      reusableSandboxKeptAfterReplacement: { disposition: "retire" } })}::jsonb` }).where(eq(environmentLeases.id, leaseId)).returning();
    const releasable = async () => (await db.select({ id: environmentLeases.id }).from(environmentLeases)
      .where(and(eq(environmentLeases.companyId, companyId), releasableRetainedOrphanCondition()))).map(row => row.id).includes(leaseId);
    expect([await replacedSandboxUnsaved(db, lease!), await releasable()]).toEqual([false, true]);
    // A run that ended after the closed folder was read may have left a turn that no backup holds.
    const { at } = (session.after[0]!.reference as unknown as { close: { at: string } }).close;
    await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.parse(at) + 1) }).where(eq(heartbeatRuns.id, runId));
    expect([await replacedSandboxUnsaved(db, lease!), await releasable()]).toEqual([true, false]);
  }, 120_000);

  it("ends with one backup when the agent's folder was in use at the first close", async () => {
    let edits = "", collected: string | undefined, tries = 0;
    const session = await warmSession({ since: await switchedOn(), between: async () => { edits = "edited while the box was idle"; },
      collect: async () => {
        if (++tries === 1) throw new AgentDirectoryOperationBusyError();
        collected = edits;
      } });
    expect(tries).toBe(2);
    expect(collected).toBe("edited while the box was idle");
    expect(session.after.map(row => ({ id: row.id, kept: "close" in row.reference }))).toEqual([{ id: session.turnEnd.id, kept: true }]);
    expect(session.requests).toEqual(["HEAD"]);
  }, 120_000);

  it("puts the turn's stamp on the closing run's lease row together with the note", async () => {
    const session = await warmSession({ since: await switchedOn(), between: box => box.db.update(environmentLeases)
      .set({ metadata: sql`${environmentLeases.metadata} - 'nativeHarnessBackup'` }).where(eq(environmentLeases.heartbeatRunId, box.runId)) });
    expect(session.after).toHaveLength(1);
    expect(session.stamp).toEqual(session.turnEndStamp);
  }, 120_000);

  it("goes on when a sample differed in another company", async () => {
    const session = await warmSession({ since: await switchedOn(), between: async box => {
      const companyId = randomUUID();
      await box.db.insert(companies).values({ id: companyId, name: "Another company", issuePrefix: "OTHER" });
      await box.db.insert(activityLog).values({ companyId, actorType: "system", actorId: "native-harness-backup",
        action: "native_harness_backup.turn_end_differed", entityType: "native_harness_backup", entityId: "turn_end" });
    } });
    expect(session.after).toHaveLength(1);
  }, 120_000);

  it.each([["while it is switched off", undefined], ["before the time from which it is switched on", 24 * 60 * 60_000]])("changes nothing %s", async (_, ahead) => {
    const session = await warmSession({ since: ahead && new Date(Date.now() + ahead).toISOString() || undefined });
    twoBackups(session);
    expect(session.requests).not.toContain("HEAD");
    // This sweep records no close today, and still does not.
    expect(session.owner.failureDetail ?? {}).not.toHaveProperty("warmSessionClosed");
  }, 120_000);

  it.each<[string, ((box: Box) => Promise<unknown>) | { finalized: false }]>([
    ["the run is not finished yet", { finalized: false }],
    ["a process wrote into the session's folder after the turn", box => writeFile(join(box.remoteState, dirname(box.history), "late.txt"), "late\n")],
    ["a file's mode changed", async box => {
      const file = join(box.remoteState, box.history);
      await chmod(file, ((await stat(file)).mode & 0o777) ^ 0o100);
    }],
    ["the saved journal differs in more than the close", async box => {
      const file = join(box.saved, "runner-state.json"), journal = JSON.parse(await readFile(file, "utf8"));
      await writeFile(file, JSON.stringify({ ...journal, nextSourceSeq: journal.nextSourceSeq + 1 }));
    }],
    ["the Runner reconnected after the turn", async box => {
      const file = join(box.saved, "runner-state.json"), journal = JSON.parse(await readFile(file, "utf8"));
      await writeFile(file, JSON.stringify({ ...journal, reconnectCount: journal.reconnectCount + 1, diagnostics: ["a line of an earlier reconnect"] }));
    }],
    ["the server's own copy lost the conversation", box => rename(join(box.saved, "pi-sessions"), join(box.saved, "../../aside"))],
    ["the server's own copy has other bytes", box => writeFile(join(box.saved, box.history), "damaged\n")],
    ["another session's stamp is on the lease", box => box.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      '{nativeHarnessBackup,sessionScopeSha256}', to_jsonb(repeat('0', 64)))` }).where(eq(environmentLeases.heartbeatRunId, box.runId))],
    ["the stored object was written again", async box => {
      const { companyId, objectKey } = (await box.rows())[0]!.reference as { companyId: string; objectKey: string };
      const { stream } = await getStorageService().getObject(companyId, objectKey), chunks: Buffer[] = [];
      for await (const chunk of stream) chunks.push(chunk as Buffer);
      await getStorageService().putFile({ companyId, objectKey, namespace: "native-harness-backups", originalFilename: null,
        contentType: "application/octet-stream", body: Buffer.concat(chunks) });
    }],
    ["the stored object is gone", async box => {
      const { companyId, objectKey } = (await box.rows())[0]!.reference as { companyId: string; objectKey: string };
      await getStorageService().deleteObject(companyId, objectKey);
    }],
    ["provider work was recorded after the turn's backup", box => box.db.insert(heartbeatRunEvents).values({ companyId: box.companyId, runId: box.runId,
      agentId: box.agentId, seq: 1_000_000, eventType: "session.updated", stream: "system", level: "info" })],
    ["the turn has no recorded end", box => box.db.delete(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, box.runId),
      inArray(heartbeatRunEvents.eventType, ["turn.completed", "turn.cancelled"])))],
  ])("saves in full when %s", async (_, change) => {
    const session = await warmSession({ since: await switchedOn(), ...(typeof change === "function" ? { between: change } : change) });
    twoBackups(session);
    // The store is asked only when nothing else already stands in the way.
    expect(session.requests.filter(method => method === "HEAD")).toHaveLength(_.startsWith("the stored object") ? 1 : 0);
    // Whatever was wrong, the full save leaves a whole copy on this server and its stamp on the lease.
    expect(await verifyNativeHarnessBackupStampAsync(session.stamp, session.providerLeaseId, new AbortController().signal)).toBe(true);
  }, 120_000);

  it("keeps the turn's backup when the store gives up the connection of an earlier question", async () => {
    const since = await switchedOn();
    store.dropReusedConnections(true);
    try {
      for (const _ of [1, 2]) {
        const session = await warmSession({ since });
        expect(session.after).toHaveLength(1);
        expect(session.requests).toEqual(["HEAD"]);
      }
    } finally { store.dropReusedConnections(false); }
  }, 120_000);

  it("sends a failing store three requests in all, whether closes come one by one or together", async () => {
    const since = await switchedOn();
    const heads = () => store.snapshot().requests.filter(request => kind(request) === "HEAD").length;
    // One close that is kept starts the count again. Closes at the same time all get their answer.
    const kept = await warmSession({ since });
    expect(kept.requests).toEqual(["HEAD"]);
    const { id, reference, manifestSha256 } = kept.after[0]!, { companyId, scopeDigest, objectKey, byteSize } = reference as Record<string, never>;
    const { versionId, etag } = (reference as { close: { versionId: string; etag: string } }).close;
    const ask = () => storeStillHolds(getStorageService(), { id, companyId, scopeDigest, manifestSha256, objectKey, byteSize, versionId, etag });
    const together = () => Promise.all(Array.from({ length: 6 }, ask));
    expect(await together()).toEqual(Array(6).fill(true));

    // The SDK would repeat this answer twice by itself.
    store.failHeads(500);
    try {
      const before = heads();
      for (const total of [1, 2]) {
        twoBackups(await warmSession({ since }));
        expect(heads() - before).toBe(total);
      }
      expect(await together()).toEqual(Array(6).fill(false));
      expect(heads() - before).toBe(3);
      twoBackups(await warmSession({ since }));
      expect(heads() - before).toBe(3);
    } finally { store.failHeads(undefined); }
  }, 240_000);
});
