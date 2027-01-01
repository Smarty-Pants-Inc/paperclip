// A save that is nearly done is kept when another server asks for the conversation.
// After a turn the server saves the conversation: it copies it out of the computer, then uploads it. A request during the copy is
// covered in native-warm-handover-capture.fork.integration.test.ts. Here it comes after the copy, while the upload is open. Real: the
// Runner, PostgreSQL, the save. Played: the provider, the computer and the object store. The line SAVES counts copies and uploads.
import { execFileSync, spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { watch, type FSWatcher } from "node:fs";
import { chmod, cp, mkdir, readFile, readdir, readlink, rename, stat, symlink, writeFile } from "node:fs/promises";
import https from "node:https";
import { createServer } from "node:net";
import { dirname, join } from "node:path";
import { getCACertificates, setDefaultCACertificates } from "node:tls";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createRunnerTestTlsTunnel } from "../../__tests__/helpers/docker-command-runner.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary-hq.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary, DurablePrpControlPlane,
  inspectDurablePrpCheckpointHeader, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { logger } from "../../middleware/logger.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { loadNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { buildNativeHarnessBackupManifestStreamed, cancelNativeSession, closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession,
  idleWarmNativeSessionOwners, readNativeSessionIdleWork, resolveNativeHarnessPersistenceProfile,
  scopedRunnerdStateRoot, syncRemoteRunnerDirectoryOut, verifyNativeHarnessBackupStreamed, WARM_IDLE_CLOSE_RETRY_MS } from "./native-session-executor.js";
import { verifyNativeHarnessBackupStampAsync } from "./native-harness-backup-stamp.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { sha256DirectoryTreeStreamed, sha256FileStreamed } from "./off-loop-file-work.js";
import { predecessorWarmOwner } from "./native-restart-recovery.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const hash = (value: string) => createHash("sha256").update(value).digest("hex");

// Holds a finished upload just before its stamp is written: the last moment at which a new turn can make the save out of date.
const held = vi.hoisted(() => ({ beforeStamp: undefined as undefined | (() => Promise<void>) }));
vi.mock("./native-harness-backup-publication.js", async load => {
  const real = await load<typeof import("./native-harness-backup-publication.js")>();
  return { ...real, publishNativeHarnessBackup: (input: Parameters<typeof real.publishNativeHarnessBackup>[0]) =>
    real.publishNativeHarnessBackup(!input.pendingRoot.includes(".pending-custody-") ? input
      : { ...input, stamp: input.stamp && (async root => { await held.beforeStamp?.(); await input.stamp!(root); }) }) };
});

// The Runner speaks the app-server protocol to the Pi facade. Only that external process is a fixture.
async function installProvider(pack: string, workspace: string, history: string, mapped: boolean, turnOption: string) {
  const nodePath = "node_modules/node/bin/node", lock = "pnpm-lock.yaml";
  await mkdir(join(pack, "dist/cli"), { recursive: true });
  await mkdir(dirname(join(pack, nodePath)), { recursive: true });
  await cp(process.execPath, join(pack, nodePath));
  await writeFile(join(pack, lock), "test\n");
  await writeFile(join(pack, "dist/cli/pi-rpc-command.sh"),
    `#!/bin/sh\nset -eu\nmkdir -p '${dirname(history)}'\nprintf '%s\\n' '{"turn":1}' > '${history}'\n` +
    `cd '${dirname(history)}'\nmkdir -p empty\nchmod 600 session.jsonl\nln -sf session.jsonl latest\ncd - >/dev/null\n` +
    (mapped ? `chmod 755 '${dirname(history)}/empty'\nprintf 'fixture' > '${dirname(history)}/notes'\nchmod 644 '${dirname(history)}/notes'\n` : "") +
    `exec '${fakeCodexAppServer}' --state-file '${workspace}/provider.json' --terminal-result-file '${workspace}/result.json' --durable-turn-ids${turnOption}\n`, { mode: 0o755 });
  const artifact = async (path: string) => ({ path, sha256: await sha256FileStreamed(join(pack, path)) });
  const distDigest = await sha256DirectoryTreeStreamed(join(pack, "dist"), path => new Error(path));
  const dist = { path: "dist", sha256: distDigest };
  const payload = { target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "0".repeat(40),
    pins: { nodeMinimum: "24.11.0" }, compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc },
    pi_rpc: { runtime: dist, resources: dist }, distDigest,
    artifacts: { nodeCommand: await artifact(nodePath), productionLock: await artifact(lock) } };
  await writeFile(join(pack, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
    payload, digest: `sha256:${hash(canonicalProviderPackJson(payload))}` }));
}

async function ingress(root: string, port: number) {
  const key = join(root, "test.key"), cert = join(root, "test.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
    "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  const probe = createServer();
  await new Promise<void>((resolve, reject) => probe.once("error", reject).listen(port, "127.0.0.1", resolve));
  const address = probe.address();
  if (!address || typeof address === "string") throw new Error("No runner port");
  const tunnel = await createRunnerTestTlsTunnel({ key, cert, port: address.port });
  await new Promise<void>(resolve => probe.close(() => resolve()));
  const previous = getCACertificates("default"), agent = https.globalAgent;
  const ca = [...previous, await readFile(cert, "utf8")];
  setDefaultCACertificates(ca);
  https.globalAgent = new https.Agent({ ca });
  return { runnerPort: address.port, url: `wss://127.0.0.1:${tunnel.port}`, async close() {
    https.globalAgent.destroy(); https.globalAgent = agent; setDefaultCACertificates(previous);
    await tunnel.close();
  } };
}

/** The Runner seals its runtime-context directories. Boat maps every mode to 0700, and the fixture cleanup needs it too. */
async function unseal(root: string) {
  for (const item of await readdir(root, { recursive: true, withFileTypes: true })) {
    if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700);
  }
}

async function treeBytes(root: string) {
  let bytes = 0;
  for (const file of await readdir(root, { recursive: true, withFileTypes: true })) {
    if (file.isFile()) bytes += (await stat(join(file.parentPath, file.name))).size;
  }
  return bytes;
}

function sandbox(runnerPort: number, refuseChecksum: boolean, applyFileMode: boolean, gone: () => boolean,
  copied: (target: string) => Promise<void>, reserve: (source: string) => Promise<void>): CommandManagedRuntimeRunner {
  const sync: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => {
    const results = [];
    for (const { operationId, files } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
        if (operationId.startsWith("runner-checkpoint-dir-")) await reserve(file.sourcePath);
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        if (file.mode) await chmod(file.targetPath, file.mode);
        if (file.kind === "file") bytesTransferred += (await stat(file.targetPath)).size;
        if (file.kind === "directory" && operationId.startsWith("runner-checkpoint-dir-")) {
          // Boat applies the requested mapping mode to every regular file, not just the root.
          if (applyFileMode && file.mode !== undefined) {
            for (const entry of await readdir(file.targetPath, { withFileTypes: true, recursive: true })) {
              if (entry.isFile()) await chmod(join(entry.parentPath, entry.name), file.mode);
            }
          }
          await copied(file.targetPath);
        }
      }
      results.push({ operationId, filesTransferred: files.length, bytesTransferred });
    }
    return { operations: results };
  };
  return { syncIn: sync, syncOut: sync, async execute({ command, args = [], cwd, env, stdin, timeoutMs }) {
    const startedAt = new Date().toISOString();
    if (gone()) throw new Error("sandbox is not running");
    if (refuseChecksum && args[2] === "paperclip-handover-checksum") throw new Error("checksum command unavailable");
    // Each sandbox has its own ingress port. Give this local one an unused loopback port.
    if (args[2] === "paperclip-runner-launch") args = args.map((value, i) => args[i - 1] === "--listen-port" ? String(runnerPort) : value);
    const child = spawn(command, args, { cwd, env: { ...process.env, ...env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "", stderr = "", timedOut = false;
    child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    child.stdin.on("error", () => undefined);
    child.stdin.end(stdin);
    const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, timeoutMs ?? 30_000);
    try {
      return await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut, startedAt, pid: child.pid ?? null }));
      });
    } finally { clearTimeout(timer); }
  } };
}

describeEmbeddedPostgres("a warm conversation is asked for while its save is being uploaded", () => {
  const environment = nativeRestartFixture(), storage = createMaintenanceS3Boundary();
  /** The upload of the conversation waits here; `uploads` counts them. */
  let hold: Promise<void> | undefined, uploading: (() => void) | undefined, uploads: number[] = [];
  const [answer] = storage.server.listeners("request") as ((req: IncomingMessage, res: ServerResponse) => void)[];
  storage.server.removeAllListeners("request").on("request", async (req: IncomingMessage, res: ServerResponse) => {
    if (req.method === "PUT" && decodeURIComponent(req.url!).includes("native-harness-backups")) { uploads.push(Date.now()); uploading?.(); await hold; }
    if (!res.destroyed) answer!(req, res);
  });
  beforeAll(async () => {
    await new Promise<void>(resolve => storage.server.listen(0, "127.0.0.1", resolve));
    for (const [name, value] of Object.entries(storeSettings = { DATABASE_URL: environment.current.temporary.connectionString, PAPERCLIP_STORAGE_PROVIDER: "s3",
      PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"), PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(storage.server.address() as { port: number }).port}`,
      PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture" })) vi.stubEnv(name, value);
  });
  let storeSettings: Record<string, string> = {};
  afterAll(async () => { vi.unstubAllEnvs(); await new Promise<void>(resolve => { storage.server.close(() => resolve()); storage.server.closeAllConnections(); }); });
  realProcessIt.each(["asked during the upload", "asked after the upload", "a new turn begins during the upload",
    "a new turn is over before the stamp", "a new turn is over and asked for before the stamp"])(
    "%s", async variant => {
    const mapped = false, scenario: string = variant === "asked after the upload" ? "after" : variant === "asked during the upload" ? "upload" : "new turn"; uploads = []; hold = held.beforeStamp = undefined;
    const beforeStamp = variant.endsWith("before the stamp");
    // These sessions close at the end of their own turn, before the run is settled, and are never idle.
    const stopped = scenario.startsWith("stopped");
    const slowFiles = scenario === "stopped, and its files take a while", claimedAgain = scenario === "turn failed, and the run was claimed again";
    const turnFailed = scenario.startsWith("turn failed");
    const closesWithTurn = stopped || turnFailed || ["agent files unsaved", "opened again", "Runner lost at the turn's end"].includes(scenario);
    const providerKey = mapped ? "boat" : "test-container";
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, runId), remoteCwd = join(workspace, "box");
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
    const pack = join(runtime, "provider-pack");
    const remoteState = join(runtime, "sessions", hash(native.normalizedSessionId), "runner");
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const history = join("pi-sessions", hash(native.normalizedSessionId), "session.jsonl");
    await installProvider(pack, workspace, join(remoteState, history), mapped,
      turnFailed ? " --fail-turn-immediately" : stopped ? " --hold-turn" : "");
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
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, runId));
    // A real run.attach must retain the exact listener address negotiated with Runner.
    const tunnel = await ingress(workspace, scenario === "new owner" || scenario === "new turn" ? PAPERCLIP_RUNNER_INGRESS_PORT : 0);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true"); for (const [name, value] of Object.entries(storeSettings)) vi.stubEnv(name, value);
    const root = scopedRunnerdStateRoot(execution);
    const backups = join(root, "failover-backups");
    const captures: string[] = [], failures: string[] = [];
    let release!: () => void, staged: string | undefined, watcher: FSWatcher | undefined;
    let capacity = 0, rejectedCopies = 0, advancedDuringCleanup = false;
    const proceed = new Promise<void>(resolve => { release = resolve; });
    let sandboxGone = false;
    let collecting!: () => void, collected!: () => void;
    const collectionStarted = new Promise<void>(resolve => { collecting = resolve; }), collectionEnds = new Promise<void>(resolve => { collected = resolve; });
    const runner = sandbox(tunnel.runnerPort, scenario === "checksum unavailable", mapped, () => sandboxGone, async target => {
      const warm = target.includes("/warm/.pending-");
      captures.push(warm ? "warm" : "suspended");
      if (warm) { staged = target; await proceed; }
    }, async source => {
      if (scenario !== "one transfer capacity") return;
      const incoming = await treeBytes(source);
      // Allow one full copy plus growth of the suspension journal, not two histories.
      if (!capacity) capacity = incoming + 16_384;
      if (incoming + await treeBytes(backups) > capacity) {
        rejectedCopies++;
        throw new Error("ENOSPC: no space for a second checkpoint");
      }
    });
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
    try {
      const run = (turn: typeof execution, runnerInstanceId: string) => executePaperclipNativeSession({ db, execution: turn, useRunnerd: true, runnerInstanceId,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
        runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        instructionWorkingCopy: slowFiles ? { hasChanges: async () => true, collectStopped: async () => { collecting(); await collectionEnds; } }
          : closesWithTurn && !stopped && !turnFailed ? {
          hasChanges: async () => turn === execution, collectStopped: async () => {},
          checkpointWarm: async () => {
            if (turn !== execution) return true;
            if (scenario === "Runner lost at the turn's end") {
              const [, runnerPid] = (await readFile(join(remoteState, "runner-process.identity"), "utf8")).split("\n");
              process.kill(Number(runnerPid), "SIGKILL");
            }
            return false;
          },
        } : scenario !== "slow cleanup" ? undefined : {
          hasChanges: async () => false, collectStopped: async () => {},
          retirementFailed: async () => {
            // The first suspended save failed before it could consume the transfer. Repair
            // the directory, then let a full retry interval pass inside the real cleanup.
            await chmod(backups, 0o700);
            vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
            watcher = watch(dirname(staged!));
            watcher.once("change", () => {
              watcher!.close();
              advancedDuringCleanup = !idleWarmNativeSessionOwners().some(owner => owner.runId === runId);
              vi.advanceTimersByTime(WARM_IDLE_CLOSE_RETRY_MS + 1);
            });
          },
        },
        onLog: async (stream, line) => {
          if (stream === "stderr" && line.includes("remote checkpoint failed")) failures.push(line.trim());
        } });
      // The owner listens on this database for a committed company/run/boot hint.
      const requestHandover = (ownerRunId: string) => db.transaction(tx => notifyDeliveryWork(tx,
        DELIVERY_QUEUES.nativeWarmOwnerHandover,
        warmOwnerHandoverHint({ companyId, runId: ownerRunId, controllerBootId: currentControllerBootId() })));
      // The session's next run, in this same process.
      const continueSession = async () => {
        const nextId = randomUUID();
        const [next] = await db.insert(heartbeatRuns).values({ id: nextId, companyId, agentId, status: "running", runtimeMode: "native",
          nativeIssueId: issueId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
          nativeSessionId: native.normalizedSessionId, startedAt: new Date() }).returning();
        await db.update(issues).set({ executionRunId: nextId }).where(eq(issues.id, issueId));
        const prepared = await prepareNativeHeartbeatRun({ db, run: next!, issue: { id: issueId, title: issue!.title,
          description: null, reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
        await db.insert(nativeRunFinalizations).values({ runId: nextId, companyId, issueId, phase: "observed" });
        const followUp = { ...execution, binding: { ...execution.binding, runId: nextId, executionWorkspaceId: nextId } };
        await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: followUp,
          nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, nextId));
        expect(await run(followUp, prepared.runnerInstanceId)).toMatchObject({ exitCode: 0, timedOut: false });
        return nextId;
      };
      if (closesWithTurn) {
        const lost = scenario === "Runner lost at the turn's end";
        await db.update(heartbeatRuns).set({ startedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        // This process also ran the conversation's last run that succeeded, and kept its session warm for this one.
        const before = scenario === "turn failed, after a run that succeeded" ? randomUUID() : null;
        if (before) {
          const [seeded] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
          const earlier = new Date(Date.now() - 60_000);
          await db.insert(heartbeatRuns).values({ ...seeded!, id: before, wakeupRequestId: null, status: "succeeded", createdAt: earlier, startedAt: earlier, finishedAt: earlier });
          await db.insert(nativeRunFinalizations).values({ runId: before, companyId, issueId, phase: "committed", controllerBootId: currentControllerBootId() });
        }
        const turn = run(execution, native.runnerInstanceId);
        if (stopped) {
          // A person stops the run in its turn. The runtime closes this session itself, without a warm close.
          const ended = turn.then(() => undefined, () => undefined);
          await waitForCondition("the turn", async () => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
            .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "turn.started")))).length > 0, 20_000);
          const runnerPid = Number((await readFile(join(remoteState, "runner-process.identity"), "utf8")).split("\n")[1]);
          if (scenario !== "stopped" && !slowFiles) process.kill(runnerPid, "SIGKILL");
          if (scenario === "stopped with its sandbox") sandboxGone = true;
          await cancelNativeSession(runId, "Stopped by a person").catch(() => undefined);
          if (slowFiles) {
            // Its Runner has ended in good order. This server still brings the files of the stopped sandbox in, so it says nothing yet.
            await collectionStarted;
            await requestHandover(runId);
            await expect(waitForCondition("a record of the close", async () => {
              const [own] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
              return (own!.failureDetail as Record<string, unknown> | null)?.warmSessionClosed !== undefined;
            }, 1_000)).rejects.toThrow("Timed out waiting for a record of the close");
            collected();
          }
          await ended;
          await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
          expect(idleWarmNativeSessionOwners().some(owner => owner.runId === runId)).toBe(false);
        } else if (lost) await expect(turn).rejects.toThrow("runner did not durably suspend before checkpoint");
        else {
          expect(await turn).toMatchObject({ exitCode: turnFailed ? 1 : 0, timedOut: false });
          await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
          expect(readNativeSessionIdleWork()).toBe("none");
        }
        // The next message's run waits on another server, which picks the owner with the product's own query: the session's
        // last run that succeeded. After a failed turn or a lost Runner that is an earlier one.
        const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const [settled] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        const askedId = lost || stopped || turnFailed ? randomUUID() : runId;
        const row = { ...ended!, wakeupRequestId: null, errorCode: null, error: null };
        const thread = (ended!.runnerProfileJson as { sessionCheckpoint?: { providerSessionId?: string } }).sessionCheckpoint?.providerSessionId;
        if (askedId !== runId && !before) {
          const earlier = new Date(Date.now() - 60_000);
          await db.insert(heartbeatRuns).values({ ...row, id: askedId, status: "succeeded", createdAt: earlier, startedAt: earlier, finishedAt: new Date() });
          await db.insert(nativeRunFinalizations).values({ runId: askedId, companyId, issueId, phase: "committed", controllerBootId: settled!.controllerBootId,
            controllerPid: settled!.controllerPid, controllerHostHash: settled!.controllerHostHash, controllerProcessStartedAt: settled!.controllerProcessStartedAt,
            // Before a stopped run, that session was closed with a record: only the stopped run's own can still be open.
            ...(stopped ? { failureDetail: { warmSessionClosed: { controllerBootId: settled!.controllerBootId, at: new Date().toISOString() } } } : {}) });
        }
        // This process stands for both servers, so the session's rows carry another boot while the waiting run reads them.
        const waitsOn = async () => {
          const otherBoot = randomUUID(), undo = new Error("read only");
          let owner: string | null = null;
          await db.transaction(async tx => {
            await tx.update(nativeRunFinalizations).set({ controllerBootId: otherBoot,
              failureDetail: sql`replace(${nativeRunFinalizations.failureDetail}::text, ${currentControllerBootId()}, ${otherBoot})::jsonb` })
              .where(eq(nativeRunFinalizations.controllerBootId, currentControllerBootId()));
            const [waiting] = await tx.insert(heartbeatRuns).values({ ...row, id: randomUUID(), status: "queued", createdAt: new Date(Date.now() + 1_000),
              startedAt: null, finishedAt: null }).returning();
            owner = (await predecessorWarmOwner(tx, waiting!, thread, new Date()))?.runId ?? null;
            throw undo;
          }).catch(error => { if (error !== undo) throw error; });
          return owner;
        };
        const waitEnds = (ms: number) => waitForCondition("the end of the wait", async () => await waitsOn() === null, ms);
        if (before) {
          await db.update(heartbeatRuns).set({ runnerProfileJson: row.runnerProfileJson }).where(eq(heartbeatRuns.id, before));
          await db.update(nativeRunFinalizations).set({ controllerPid: settled!.controllerPid, controllerHostHash: settled!.controllerHostHash,
            controllerProcessStartedAt: settled!.controllerProcessStartedAt }).where(eq(nativeRunFinalizations.runId, before));
          // The next message needs no question to this server: both rows say already that the session is over.
          await waitEnds(1_000);
          for (const id of [before, runId]) expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id)))[0]!.failureDetail)
            .toMatchObject({ warmSessionClosed: { controllerBootId: currentControllerBootId() } });
          return;
        }
        if (stopped) {
          if (scenario === "stopped with its sandbox") {
            // Nobody can look into a sandbox that is gone. The provider's receipt that it stopped is the proof, once it is there.
            expect(await waitsOn()).toBe(runId);
            await requestHandover(runId);
            await expect(waitEnds(1_000)).rejects.toThrow("Timed out waiting for the end of the wait");
            const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
            await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success", metadata: { ...lease!.metadata,
              remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, leaseId));
            await requestHandover(runId);
          }
          // The person's next message needs no question to this server: the run's own row says that its session is over.
          await waitEnds(2_000);
          return;
        }
        // The run that is named closed its session itself: its own row says so, and the settlement left that record there.
        if (askedId !== runId) {
          expect(await waitsOn()).toBe(askedId);
          // The same run has a new claim here, which may open the session again before it is registered: the remembered close is not its.
          if (claimedAgain) await db.update(nativeRunFinalizations).set({ phase: "observed", failureDetail: null,
            controllerGeneration: settled!.controllerGeneration + 1 }).where(eq(nativeRunFinalizations.runId, runId));
          await requestHandover(askedId);
          // A lost Runner saved nothing, so nobody may take the session for closed.
          if (lost || claimedAgain) return void await expect(waitEnds(2_000)).rejects.toThrow("Timed out waiting for the end of the wait");
        }
        await waitEnds(5_000);
        if (scenario === "opened again") {
          // The session's next run opens it in this process again and ends without success, so the last run that succeeded stays
          // the one that is named. Its Runner lives, so the earlier close ends no wait any more, until this session is closed as
          // well. The earlier close's record stands on its row, also when the server that writes it is slow and the write lands
          // after the opening. The waiting run asks for the later run's session, not for the closed one.
          const [closed] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, askedId));
          expect(closed!.failureDetail).toMatchObject({ warmSessionClosed: { controllerBootId: currentControllerBootId() } });
          await unseal(remoteCwd);
          const holder = await continueSession();
          expect(readNativeSessionIdleWork()).toBe("present");
          await db.update(nativeRunFinalizations).set({ failureDetail: closed!.failureDetail }).where(eq(nativeRunFinalizations.runId, askedId));
          expect(await waitsOn()).toBe(holder);
          await requestHandover(askedId);
          await expect(waitEnds(2_000)).rejects.toThrow("Timed out waiting for the end of the wait");
          release();
          await requestHandover(holder);
          await waitEnds(20_000);
          expect(readNativeSessionIdleWork()).toBe("none");
        }
        const saved = await verifyNativeHarnessBackupStreamed({ db, root, execution, runnerInstanceId: native.runnerInstanceId });
        for (const file of ["runner-state.json", history]) {
          expect(await readFile(join(saved!.root, "runner", file), "utf8")).toBe(await readFile(join(remoteState, file), "utf8"));
        }
        expect(JSON.parse(await readFile(join(saved!.root, "runner", "runner-state.json"), "utf8")).lifecycle).toBe("suspended");
        return;
      }
      expect(await run(execution, native.runnerInstanceId)).toMatchObject({ exitCode: 0, timedOut: false });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const binding = { companyId, issueId, runId };
      const before = await loadNativeRunnerCheckpoint(db, binding);
      expect(before?.records.size).toBeGreaterThan(0);
      await waitForCondition("idle capture", () => staged !== undefined);
      if (mapped) {
        expect((await stat(dirname(staged!))).mode & 0o777).toBe(0o700);
        expect((await stat(staged!)).mode & 0o777).toBe(0o700);
        expect((await stat(join(staged!, history))).mode & 0o777).toBe(0o600);
      }
      let closingRun = runId;
      if (scenario === "new owner") {
        // A local continuation can take the owner token before the timer fires. The old
        // capture must refuse even if a hand-over is then requested for the new turn.
        const nextId = await continueSession();
        const armed = vi.spyOn(logger, "info");
        try {
          const handoverArmed = () => armed.mock.calls.some(([fields]) =>
            (fields as { armOrigin?: string })?.armOrigin === "handover");
          await requestHandover(runId);
          expect(handoverArmed()).toBe(false);
          await requestHandover(nextId);
          expect(handoverArmed()).toBe(true);
        } finally { armed.mockRestore(); }
        await waitForCondition("new owner closing", () => !idleWarmNativeSessionOwners().some(owner => owner.runId === nextId));
        release();
        await waitForCondition("new owner closed", () => readNativeSessionIdleWork() === "none", 20_000);
        const prior = await loadNativeRunnerCheckpoint(db, binding);
        for (const key of before!.records.keys()) expect(prior?.records.has(key), key).toBe(true);
        closingRun = nextId;
      } else {
        let letThrough = () => {};
        if (beforeStamp) {
          // The upload is complete and only its stamp is missing. A request for the new turn's session is no request for this save.
          const reached = new Promise<void>(resolve => { held.beforeStamp = () => { held.beforeStamp = undefined; resolve(); return stamping; }; });
          const stamping = new Promise<void>(resolve => { letThrough = resolve; });
          release(); await reached;
          closingRun = await continueSession();
          if (variant.includes("asked for")) {
            await requestHandover(closingRun);
            await waitForCondition("hand-over claimed the new turn's owner", () => !idleWarmNativeSessionOwners().some(owner => owner.runId === closingRun));
          }
          letThrough();
          await waitForCondition("the outdated save to be refused", () => failures.length > 0, 20_000);
          if (!variant.includes("asked for")) await waitForCondition("the save of the new turn", () => uploads.length > 1, 20_000);
        } else if (scenario === "new turn") {
          // Not a hand-over: the conversation goes on here while its save is still being uploaded. That save is out of date.
          const open = new Promise<void>(resolve => { uploading = resolve; }); hold = new Promise<void>(resolve => { letThrough = resolve; });
          release(); await open; uploading = undefined;
          closingRun = await continueSession(); letThrough(); hold = undefined;
          await waitForCondition("the outdated save to be refused", () => failures.length > 0, 20_000);
          await waitForCondition("the save of the new turn", () => uploads.length > 1, 20_000);
        }
        if (scenario === "upload") {
          const open = new Promise<void>(resolve => { uploading = resolve; }); hold = new Promise<void>(resolve => { letThrough = resolve; });
          release(); await open; uploading = undefined;
        }
        if (scenario === "after") {
          release();
          await waitForCondition("idle save", async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]?.metadata?.nativeHarnessBackup != null);
        }
        await requestHandover(closingRun);
        await waitForCondition("hand-over claimed the idle owner", () => !idleWarmNativeSessionOwners().some(owner => owner.runId === closingRun));
        letThrough(); hold = undefined;
      }
      if (scenario !== "after" && scenario !== "new owner" && scenario !== "upload" && scenario !== "new turn") {
        // The hand-over has claimed the owner, but cannot have started suspension yet.
        for (const file of ["runner-state.json", "codex-provider-state.json", history]) {
          expect(await sha256FileStreamed(join(remoteState, file))).toBe(await sha256FileStreamed(join(staged!, file)));
        }
        if (scenario === "changed journal") {
          const path = join(remoteState, "runner-state.json");
          const journal = JSON.parse(await readFile(path, "utf8"));
          await writeFile(path, JSON.stringify({ ...journal, reconnectCount: journal.reconnectCount + 1 }));
        }
        if (scenario === "slow cleanup") await chmod(backups, 0o500);
        if (scenario === "changed history" || scenario === "one transfer capacity") await writeFile(join(remoteState, history), '{"turn":2}\n');
        if (scenario === "new empty directory") await mkdir(join(remoteState, dirname(history), "another"));
        if (scenario === "changed mode") {
          const file = join(remoteState, history);
          await chmod(file, ((await stat(file)).mode & 0o777) ^ 0o100);
        }
        if (scenario === "changed link") {
          const directory = join(remoteState, dirname(history));
          await symlink("./session.jsonl", join(directory, "replacement"));
          await rename(join(directory, "replacement"), join(directory, "latest"));
        }
        release();
      }
      if (scenario === "slow cleanup") {
        await vi.waitFor(() => {
          expect(advancedDuringCleanup).toBe(true);
          expect(idleWarmNativeSessionOwners().some(owner => owner.runId === runId)).toBe(true);
        }, { timeout: 10_000 });
        vi.advanceTimersByTime(WARM_IDLE_CLOSE_RETRY_MS);
        vi.useRealTimers();
        expect(idleWarmNativeSessionOwners().some(owner => owner.runId === runId), "retry took the owner").toBe(false);
      }
      await waitForCondition("suspended owner released", () => readNativeSessionIdleWork() === "none", 20_000);
      process.stdout.write(`SAVES ${variant}: copied ${captures.length} times [${captures.join(", ")}], uploaded ${uploads.length} times, failed: ${failures.join(" | ") || "none"}\n`);
      const kept = await verifyNativeHarnessBackupStreamed({ db, root, execution, runnerInstanceId: native.runnerInstanceId });
      for (const file of ["runner-state.json", history]) expect(await readFile(join(kept!.root, "runner", file), "utf8")).toBe(await readFile(join(remoteState, file), "utf8"));
      if (scenario === "new turn") {
        expect(failures, "an outdated save is still refused").toEqual([expect.stringContaining(beforeStamp
          ? "runner_warm_checkpoint_owner_changed" : "native_harness_storage_owner_superseded")]);
        return;
      }
      expect(failures, "the save under way is not thrown away").toEqual([]);
      if (scenario === "upload" || scenario === "after") return;
      expect(rejectedCopies, "enough space for the first suspended transfer").toBe(0);
      const restart = join(workspace, "restart");
      await mkdir(restart, { mode: 0o700 });
      const restored = await restoreNativeRunnerCheckpoint(db, { ...binding, runId: closingRun }, restart, native.normalizedSessionId);
      if (closingRun === runId) for (const key of before!.records.keys()) expect(restored?.records.has(key), key).toBe(true);
      const identity = inspectDurablePrpCheckpointHeader(restored!.records.get("header")!);
      expect(identity?.runId).toBe(closingRun);
      const plane = new DurablePrpControlPlane({ identity: identity!, stateDirectory: join(restart, "control-plane"),
        expectedRunnerVersion: restored!.runnerVersion, expectedRunnerDigest: restored!.runnerDigest });
      try {
        await plane.start();
        expect(plane.semanticToolResultsSettled()).toBe(true);
        expect(plane.store.state.commands.filter(command => command.type === "runner.suspend").map(command => command.status)).toEqual(["completed"]);
      } finally { await plane.stop(); }
      const saved = join(backups, "current", "runner");
      expect(await readdir(backups)).toEqual(["current"]);
      const verified = await verifyNativeHarnessBackupStreamed({ db, root, execution, runnerInstanceId: native.runnerInstanceId });
      expect(verified?.root).toEqual(join(backups, "current"));
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
      expect(await verifyNativeHarnessBackupStampAsync(lease?.metadata?.nativeHarnessBackup, providerLeaseId,
        new AbortController().signal, verified!.root)).toBe(true);
      for (const name of ["runner-state.json", "codex-provider-state.json", history]) {
        expect(await readFile(join(saved, name), "utf8")).toEqual(await readFile(join(remoteState, name), "utf8"));
      }
      if (mapped) {
        for (const file of ["runner-state.json", "codex-provider-state.json", history]) {
          expect((await stat(join(saved, file))).mode & 0o777).toBe(0o700);
        }
      } else expect((await stat(join(saved, history))).mode).toBe((await stat(join(remoteState, history))).mode);
      expect(await readlink(join(saved, dirname(history), "latest"))).toBe(await readlink(join(remoteState, dirname(history), "latest")));
      expect((await readdir(saved, { recursive: true })).sort()).toEqual((await readdir(remoteState, { recursive: true })).sort());
      expect(captures).toEqual(scenario === "overlap" ? ["warm"] : ["warm", "suspended"]);
      if (mapped && scenario === "overlap") {
        // Independently transfer the same suspended box with the original mapping. Use the
        // publication's timestamp and identity, not its tree digest, to build the control.
        const stock = join(workspace, "stock");
        const [directory] = resolveNativeHarnessPersistenceProfile(execution).directories;
        await syncRemoteRunnerDirectoryOut({ runner, sourcePath: remoteState, targetPath: join(stock, "runner"),
          mode: 0o700, excludeEntries: directory!.excludeEntries });
        const { completedAt, providerSessionIdentity, providerArtifacts } = verified!.manifest;
        const control = await buildNativeHarnessBackupManifestStreamed({ backupRoot: stock, execution,
          runnerInstanceId: native.runnerInstanceId, sourceProviderLeaseId: providerLeaseId, completedAt, providerSessionIdentity });
        if (providerArtifacts) control.providerArtifacts = providerArtifacts;
        expect(control).toEqual(verified!.manifest);
        expect(JSON.stringify(control)).toBe(await readFile(join(backups, "current", "manifest.json"), "utf8"));
      }
      if (scenario === "changed journal" || scenario === "new owner") expect(failures).toEqual([expect.stringContaining("runner_warm_checkpoint_state_changed")]);
      else if (scenario === "slow cleanup") expect(failures).toEqual([expect.stringContaining("EACCES")]);
      else if (!scenario.startsWith("changed")) expect(failures).toEqual([]);
    } finally {
      watcher?.close();
      vi.useRealTimers();
      if (scenario === "slow cleanup") await chmod(backups, 0o700).catch(() => undefined);
      release();
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      await tunnel.close();
      vi.unstubAllEnvs();
      await unseal(workspace);
    }
  }, 90_000);
});
