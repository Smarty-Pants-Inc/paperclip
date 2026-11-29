import { randomUUID } from "node:crypto";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { DurableRecoveryIdentity, SettledOwnDiskCut, SettledOwnDiskProjection } from "../../vendor/paperclip-runner/index.js";
import { NATIVE_PI_SETTLED_HELPERS, type NativePiSettledExpected, type NativePiSettledProof } from "./native-pi-settled.js";
import { REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT } from "./remote-runner-recovery-diagnostics.js";
import type { RemoteSettledOwnDiskAuthority } from "./remote-warm-session-recovery.js";
import { nativeSha256 } from "./canonical.js";

export interface NativePiOwnDiskExpected {
  identity: DurableRecoveryIdentity;
  settled: NativePiSettledExpected;
  /** Provider-issued loss generation for this exact resumed allocation, not a user/agent flag. */
  allocationRestartKey: string;
}
export interface NativePiOwnDiskSource {
  bootId: string;
  runnerStateSha256: string;
  runnerStateValueSha256: string;
  providerStateSha256: string;
  processMarkerSha256: string;
  ancillaryStateSha256: string;
  settled: NativePiSettledProof;
}
/** Read-only predecessor admission; it is deliberately distinct from a live warm-process owner. */
export interface NativePiOwnDiskAdmission {
  authority: RemoteSettledOwnDiskAuthority;
  expected: NativePiOwnDiskExpected;
  source: NativePiOwnDiskSource;
  runnerDirectory: string;
  controllerStateValueSha256: string;
  verifyPredecessor: () => Promise<void>;
}
export class NativePiOwnDiskRefused extends Error {
  constructor(readonly reason: string, readonly diskTailBytes?: number) { super(`native_pi_own_disk_refused:${reason}`); }
}
const REASONS = new Set(["receipt_invalid", "receipt_identity_mismatch", "session_size_mismatch", "session_hash_mismatch",
  "session_entry_mismatch", "session_identity_mismatch", "unsafe_file", "evidence_changed", "settled_state_unavailable",
  "process_unknown", "process_alive", "allocation_not_restarted", "runner_unsettled", "provider_unsettled", "marker_invalid",
  "projection_mismatch", "restore_interrupted", "ancillary_invalid", "operation_invalid"]);

/** Linux resumed/new-machine path only. The exact existing nonce/PID/start-ticks probe is embedded unchanged;
 * it must positively return process_not_running (45). Boot loss additionally excludes the old tool lineage.
 * Session/input/home bytes are never written/copied. Only a checked control projection is staged/published.
 * A pending attempt gates unowned readers; interrupted state is preserved, never silently repaired. */
export const NATIVE_PI_OWN_DISK_SCRIPT = NATIVE_PI_SETTLED_HELPERS
  + `\nconst PROCESS_CHECK = ${JSON.stringify(REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT)};\n` + String.raw`
const childProcess = require("node:child_process");
const FIELDS = ["runnerInstanceId", "environmentLeaseId", "runId", "normalizedSessionId", "turnId", "itemId"];
function canonical(value) {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  if (value !== null && typeof value === "object") return "{" + Object.keys(value).sort().map(key => JSON.stringify(key) + ":" + canonical(value[key])).join(",") + "}";
  return JSON.stringify(value);
}
function parse(bytes, reason) { try { return record(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes))); } catch { refuse(reason); } }
function flush(path) { const fd = fs.openSync(path, "r"); try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); } }
function writeNew(path, bytes) {
  const fd = fs.openSync(path, fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_EXCL | fs.constants.O_NOFOLLOW, 384);
  try { fs.writeFileSync(fd, bytes); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  flush(p.dirname(path));
}
(async () => {
  const input = JSON.parse(fs.readFileSync(0, "utf8")), expected = input.expected, b = input.projection;
  if (!expected || !expected.identity || !expected.settled || !id(expected.allocationRestartKey)) refuse("allocation_not_restarted");
  const identity = expected.identity, settled = expected.settled, directory = input.runnerDirectory;
  if (Object.keys(identity).length !== FIELDS.length || FIELDS.some(field => !id(identity[field]))
    || identity.runnerInstanceId !== settled.runnerInstanceId || identity.runId !== settled.runId
    || identity.normalizedSessionId !== settled.normalizedSessionId) refuse("projection_mismatch");
  const sessionHash = crypto.createHash("sha256").update(identity.normalizedSessionId).digest("hex");
  if (directory !== p.join(settled.remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions", sessionHash, "runner")) refuse("unsafe_file");
  safeDirectory(directory);
  const root = p.dirname(directory), intentPath = p.join(root, ".pi-own-disk-relaunch.json");
  safeDirectory(root);
  const bootId = fs.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
  if (!/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(bootId)) refuse("process_unknown");
  function readIntent() {
    let bytes; try { bytes = readSmall(intentPath, 32768); } catch (error) { if (error.code === "ENOENT") return null; throw error; }
    const value = parse(bytes, "restore_interrupted");
    if (value.schema !== "paperclip.pi-own-disk-relaunch.v1" || !["pending", "committed"].includes(value.state)
      || !["staged", "published", "committed"].includes(value.phase) || !value.proof
      || (value.state === "committed") !== (value.phase === "committed")) refuse("restore_interrupted");
    return value;
  }
  const prior = readIntent();
  const owned = b && prior && canonical(prior.proof) === canonical(b);
  if (prior?.state === "pending" && !owned) refuse("restore_interrupted");
  if (b && (!/^[a-f0-9-]{36}$/.test(b.attemptId) || b.schema !== "paperclip.pi-own-disk-projection.v1"
    || !b.source || FIELDS.some(field => b.source[field] !== identity[field]) || Object.keys(b.source).length !== FIELDS.length
    || !id(b.targetRunId) || b.targetRunId === identity.runId || !id(b.targetLeaseId) || !id(b.providerLeaseId)
    || !/^sha256:[a-f0-9]{64}$/.test(b.claimSha256) || !/^sha256:[a-f0-9]{64}$/.test(b.controllerStateValueSha256) || b.bootId !== bootId)) refuse("projection_mismatch");
  const stage = b ? p.join(directory, ".pi-own-disk-stage-" + b.attemptId) : null;
  const originalPath = stage ? p.join(stage, "original-runner-state.json") : null;
  const canonicalPath = p.join(directory, "runner-state.json");
  const projectedPath = stage ? p.join(stage, "runner", "runner-state.json") : null;
  function sourcePath() {
    if (owned && ["published", "committed"].includes(prior.phase)) return originalPath;
    return canonicalPath;
  }
  function noProcess(marker) {
    const lines = marker.toString("utf8").trim().split("\n"), [nonce, pid, startedAt, runner, fingerprint] = lines;
    if (lines.length !== 5 || !/^[a-zA-Z0-9_-]+$/.test(nonce) || !/^[1-9][0-9]*$/.test(pid)
      || !Number.isSafeInteger(Number(pid)) || !Number.isFinite(Date.parse(startedAt)) || runner !== identity.runnerInstanceId
      || !/^linux:[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}:[0-9]+$/.test(fingerprint)) refuse("marker_invalid");
    // Use the stock classifier exactly: reused PID/generation, missing marker and timeout are unknown, never dead.
    const result = childProcess.spawnSync("sh", ["-c", PROCESS_CHECK, "paperclip-pi-own-disk-process",
      p.join(directory, "runner-process.identity"), nonce, runner, pid, fingerprint], { timeout: 10000, stdio: "ignore" });
    if (result.error || result.signal || result.status !== 45) refuse(result.status === 0 ? "process_alive" : "process_unknown");
    // No same-boot claim that a vanished Runner proves every detached tool is gone.
    if (fingerprint.split(":")[1] === bootId) refuse("allocation_not_restarted");
    for (const name of fs.readdirSync("/proc")) {
      if (!/^[1-9][0-9]*$/.test(name) || Number(name) === process.pid) continue;
      try {
        const args = fs.readFileSync("/proc/" + name + "/cmdline", "utf8").split("\0"), flag = args.indexOf("--runner-id");
        const sessionPrefix = p.join(directory, "pi-sessions") + "/";
        if ((flag >= 0 && args[flag + 1] === identity.runnerInstanceId) || args.includes("--runner-id=" + identity.runnerInstanceId)
          || args.some(arg => arg.startsWith(sessionPrefix) || arg.includes("=" + sessionPrefix))) refuse("process_alive");
      } catch (error) { if (error.refusal) throw error; if (!["ENOENT", "ESRCH"].includes(error.code)) refuse("process_unknown"); }
    }
  }
  async function inspect() {
    const runnerBytes = readSmall(sourcePath(), 33554432), state = parse(runnerBytes, "runner_unsettled");
    if (state.settledOwnDiskProjection !== undefined) refuse("restore_interrupted");
    if (state.schema !== "paperclip.runner.durable.state.v1" || FIELDS.some(field => state[field] !== identity[field])
      || state.lifecycle !== "ready" || !Array.isArray(state.outbox) || state.outbox.length || state.backpressure !== false
      || !Number.isSafeInteger(state.nextSourceSeq) || state.nextSourceSeq <= 0 || state.ackedSourceSeq !== state.nextSourceSeq - 1
      || state.warmTransition !== undefined || (state.pendingTerminalDelivery ?? null) !== null
      || (state.pendingProviderCleanup ?? null) !== null || (state.recoverableFailure ?? null) !== null
      || !state.processedCommands || typeof state.processedCommands !== "object" || Array.isArray(state.processedCommands)
      || Object.values(state.processedCommands).some(value => record(value).status !== "completed")) refuse("runner_unsettled");
    const providerBytes = readSmall(p.join(directory, "codex-provider-state.json"), 33554432), provider = parse(providerBytes, "provider_unsettled");
    if (provider.schema !== "paperclip.runner.codex-provider-state.v1" || !["session_open", "provider_exited"].includes(provider.lifecycle)
      || record(provider.config).provider !== "pi_rpc" || record(provider.config).driver !== "pi_rpc"
      || provider.threadId !== settled.piSessionId || provider.activeProviderTurnId !== null
      || provider.ambiguousTurnStartPending !== false || provider.completedTurnAuthoritative !== true
      || provider.completedProviderTurnId !== settled.turnId || (provider.startupAttempt ?? null) !== null
      || provider.receiptLimitInterruptPending === true || provider.awaitingRunAttach === true
      || !Array.isArray(provider.pendingEvents) || provider.pendingEvents.length
      || !Array.isArray(provider.queuedEvents) || provider.queuedEvents.length
      || !provider.toolBridge || !record(provider.toolBridge).pending || Array.isArray(record(provider.toolBridge).pending)
      || typeof record(provider.toolBridge).pending !== "object" || Object.keys(record(provider.toolBridge).pending).length
      || record(provider.toolBridge).durableRunReceiptLimitReached === true
      || (provider.goal != null && (record(provider.goal).status === "active" || record(provider.goal).workingNow !== false))) refuse("provider_unsettled");
    const markerBytes = readSmall(p.join(directory, "runner-process.identity")); noProcess(markerBytes);
    const pi = await inspectPiSettled(directory, settled);
    const ancillary = {};
    for (const name of ["entered-input-ids", "run-context.sha256", "task-identifier", "paperclip-trailers"]) {
      const path = p.join(directory, "pi-sessions", sessionHash, name);
      let bytes; try { bytes = readSmall(path, 8388608); } catch (error) { if (error.code === "ENOENT") { ancillary[name] = "absent"; continue; } throw error; }
      let text; try { text = new TextDecoder("utf-8", { fatal: true }).decode(bytes); } catch { refuse("ancillary_invalid"); }
      if (name === "entered-input-ids" && (!text.endsWith("\n") || text.split("\n").filter(Boolean).some(value => !id(value)))) refuse("ancillary_invalid");
      if (name === "run-context.sha256" && (!text.startsWith(settled.piSessionId + ":") || !/^[a-f0-9]{64}$/.test(text.slice(settled.piSessionId.length + 1)))) refuse("ancillary_invalid");
      ancillary[name] = sha(bytes);
    }
    if (!readSmall(sourcePath(), 33554432).equals(runnerBytes)
      || !readSmall(p.join(directory, "codex-provider-state.json"), 33554432).equals(providerBytes)
      || !readSmall(p.join(directory, "runner-process.identity")).equals(markerBytes)) refuse("evidence_changed");
    noProcess(markerBytes);
    return { proof: { bootId, runnerStateSha256: sha(runnerBytes), runnerStateValueSha256: sha(canonical(state)),
      providerStateSha256: sha(providerBytes), processMarkerSha256: sha(markerBytes), ancillaryStateSha256: sha(canonical(ancillary)), settled: pi }, state };
  }
  function matches(proof) {
    if (!b || b.bootId !== proof.bootId || b.runnerStateSha256 !== proof.runnerStateSha256
      || b.runnerStateValueSha256 !== proof.runnerStateValueSha256 || b.providerStateSha256 !== proof.providerStateSha256
      || b.processMarkerSha256 !== proof.processMarkerSha256 || b.ancillaryStateSha256 !== proof.ancillaryStateSha256
      || b.receiptSha256 !== proof.settled.receiptSha256 || b.identitySha256 !== proof.settled.identitySha256
      || b.sessionBytes !== proof.settled.receipt.sessionBytes || b.sessionSha256 !== proof.settled.sessionSha256) refuse("evidence_changed");
  }
  function saveIntent(state, phase) {
    const temp = p.join(root, ".pi-own-disk-intent-" + crypto.randomUUID());
    writeNew(temp, JSON.stringify({ schema: "paperclip.pi-own-disk-relaunch.v1", state, phase, proof: b }));
    fs.renameSync(temp, intentPath); flush(root);
  }
  if (input.action === "inspect") {
    if (prior?.state === "pending") refuse("restore_interrupted");
    const found = await inspect();
    return process.stdout.write(JSON.stringify({ state: "verified", proof: found.proof }));
  }
  if (!b) refuse("projection_mismatch");
  if (input.action === "stage") {
    if (prior?.state === "pending") refuse("restore_interrupted");
    const found = await inspect(); matches(found.proof);
    if (prior) {
      const history = p.join(root, ".pi-own-disk-receipts"); fs.mkdirSync(history, { recursive: true, mode: 448 }); safeDirectory(history);
      writeNew(p.join(history, crypto.randomUUID() + ".json"), JSON.stringify(prior));
    }
    // Intent precedes any staged/control write; an interrupted tree is never ordinary unavailable state.
    saveIntent("pending", "staged");
    fs.mkdirSync(stage, { mode: 448 }); fs.mkdirSync(p.join(stage, "runner"), { mode: 448 }); flush(directory); flush(stage);
    writeNew(projectedPath, JSON.stringify({ ...found.state, lifecycle: "suspended", settledOwnDiskProjection: b }));
    return process.stdout.write(JSON.stringify({ state: "staged" }));
  }
  if (!owned) refuse("restore_interrupted");
  if (input.action === "publish") {
    if (prior.state !== "pending" || prior.phase !== "staged") refuse("restore_interrupted");
    const found = await inspect(); matches(found.proof);
    const projected = readSmall(projectedPath, 33554432);
    if (!projected.equals(Buffer.from(JSON.stringify({ ...found.state, lifecycle: "suspended", settledOwnDiskProjection: b })))) refuse("projection_mismatch");
    // Raw original retained by rename, not edited. Pending intent protects the two-rename gap.
    fs.renameSync(canonicalPath, originalPath); flush(stage); flush(directory);
    fs.renameSync(projectedPath, canonicalPath); flush(directory); flush(p.dirname(projectedPath));
    saveIntent("pending", "published");
    return process.stdout.write(JSON.stringify({ state: "published" }));
  }
  if (input.action === "verify" || input.action === "commit") {
    if (!["published", "committed"].includes(prior.phase)) refuse("restore_interrupted");
    const found = await inspect(); matches(found.proof);
    // PRP rotation may already have archived the projection. Its exact source-value/proof is checked there.
    try {
      const current = parse(readSmall(canonicalPath, 33554432), "projection_mismatch");
      if (canonical(current) !== canonical({ ...found.state, lifecycle: "suspended", settledOwnDiskProjection: b })) refuse("projection_mismatch");
    } catch (error) { if (error.code !== "ENOENT" || input.action !== "verify") throw error; }
    if (input.action === "commit") {
      if (prior.state !== "pending" || prior.phase !== "published") refuse("restore_interrupted");
      saveIntent("committed", "committed");
    } else if (prior.state !== "committed") refuse("restore_interrupted");
    return process.stdout.write(JSON.stringify({ state: input.action === "commit" ? "committed" : "verified" }));
  }
  refuse("operation_invalid");
})().catch(error => { process.stdout.write(JSON.stringify({ state: "refused", reason: error.refusal || "settled_state_unavailable", diskTailBytes: error.diskTailBytes })); });
`;

const PUBLICATION_GUARD_SCRIPT = NATIVE_PI_SETTLED_HELPERS + String.raw`
try {
  const input = JSON.parse(fs.readFileSync(0, "utf8")), root = p.dirname(input.runnerDirectory);
  if (!p.isAbsolute(root) || p.normalize(root) !== root) refuse("unsafe_file");
  const intentPath = p.join(root, ".pi-own-disk-relaunch.json");
  let intent;
  try { intent = record(JSON.parse(readSmall(intentPath, 32768))); }
  catch (error) {
    if (error.code !== "ENOENT") throw error;
    // Losing the intent cannot turn an already-derived projection into ordinary suspended authority.
    let bytes;
    try { bytes = readSmall(p.join(input.runnerDirectory, "runner-state.json"), 33554432); }
    catch (readError) { if (readError.code !== "ENOENT") throw readError; }
    let state;
    if (bytes) { try { state = record(JSON.parse(bytes)); } catch { /* Stock inspection still refuses malformed ordinary state. */ } }
    if (state && Object.hasOwn(state, "settledOwnDiskProjection")) refuse("projection_mismatch");
    process.stdout.write('{"state":"absent"}'); process.exit(0);
  }
  if (intent.schema !== "paperclip.pi-own-disk-relaunch.v1" || intent.state !== "committed" || intent.phase !== "committed") refuse("restore_interrupted");
  let current;
  try { current = record(JSON.parse(readSmall(p.join(input.runnerDirectory, "runner-state.json"), 33554432))); }
  catch (error) { if (error.code !== "ENOENT" || !input.allowedProjection) throw error; }
  if (current?.settledOwnDiskProjection !== undefined || !current) {
    const equal = (left, right) => JSON.stringify(left) === JSON.stringify(right);
    if (!input.allowedProjection || !equal(intent.proof, input.allowedProjection)
      || (current && !equal(current.settledOwnDiskProjection, input.allowedProjection))) refuse("projection_mismatch");
  }
  process.stdout.write('{"state":"verified"}');
} catch (error) { process.stdout.write(JSON.stringify({ state: "refused", reason: error.refusal || "restore_interrupted" })); }
`;

/** All ordinary preparation/fallback readers must honor an interrupted publication before reading missing control.
 * A completed projection is admitted only for its exact checked capability, never a generic not-suspended bypass. */
export async function assertNativePiOwnDiskPublication(input: {
  runner: CommandManagedRuntimeRunner; runnerDirectory: string; allowedProjection?: SettledOwnDiskProjection;
}): Promise<void> {
  let result;
  try { result = await input.runner.execute({ command: "node", args: ["-e", PUBLICATION_GUARD_SCRIPT],
    stdin: JSON.stringify({ runnerDirectory: input.runnerDirectory, allowedProjection: input.allowedProjection }),
    bypassSession: true, timeoutMs: 30_000, commandTimeoutMs: 30_000 }); }
  catch { throw new NativePiOwnDiskRefused("process_unknown"); }
  if (result.exitCode !== 0 || result.timedOut) throw new NativePiOwnDiskRefused("process_unknown");
  let value: { state?: string; reason?: string };
  try { value = JSON.parse(result.stdout); } catch { throw new NativePiOwnDiskRefused("restore_interrupted"); }
  if (value.state !== "absent" && value.state !== "verified") throw new NativePiOwnDiskRefused(REASONS.has(value.reason!) ? value.reason! : "restore_interrupted");
}

async function operation(input: { runner: CommandManagedRuntimeRunner; runnerDirectory: string; expected: NativePiOwnDiskExpected;
  action: "inspect" | "stage" | "publish" | "commit" | "verify"; projection?: SettledOwnDiskProjection }): Promise<{ state: string; proof?: NativePiOwnDiskSource }> {
  let output;
  try {
    output = await input.runner.execute({ command: "node", args: ["-e", NATIVE_PI_OWN_DISK_SCRIPT],
      stdin: JSON.stringify({ runnerDirectory: input.runnerDirectory, expected: input.expected, action: input.action, projection: input.projection }),
      bypassSession: true, timeoutMs: 90_000, commandTimeoutMs: 90_000 });
  } catch { throw new NativePiOwnDiskRefused("process_unknown"); }
  if (output.exitCode !== 0 || output.timedOut) throw new NativePiOwnDiskRefused("process_unknown");
  let result: { state: string; proof?: NativePiOwnDiskSource; reason?: string; diskTailBytes?: number };
  try { result = JSON.parse(output.stdout); } catch { throw new NativePiOwnDiskRefused("settled_state_unavailable"); }
  if (result.state === "refused") throw new NativePiOwnDiskRefused(REASONS.has(result.reason!) ? result.reason! : "settled_state_unavailable",
    Number.isSafeInteger(result.diskTailBytes) && result.diskTailBytes! > 0 ? result.diskTailBytes : undefined);
  return result;
}
export async function inspectNativePiOwnDisk(input: {
  runner: CommandManagedRuntimeRunner; runnerDirectory: string; expected: NativePiOwnDiskExpected;
}): Promise<NativePiOwnDiskSource> {
  const result = await operation({ ...input, action: "inspect" });
  if (result.state !== "verified" || !result.proof) throw new NativePiOwnDiskRefused("settled_state_unavailable");
  return result.proof;
}

/** Preclaim inspection stays read-only. The ordinary DB claim is still needed before publication/rotation. */
export async function inspectNativePiOwnDiskAdmission(input: {
  runner: CommandManagedRuntimeRunner; runnerDirectory: string; allocationRestartKey: string;
  inspectAuthority: () => Promise<RemoteSettledOwnDiskAuthority>;
  readControlState: () => Record<string, unknown>;
}): Promise<NativePiOwnDiskAdmission> {
  await assertNativePiOwnDiskPublication(input);
  const authority = await input.inspectAuthority();
  const field = (key: keyof DurableRecoveryIdentity): string => {
    const value = authority.identity[key];
    if (typeof value !== "string" || !value) throw new NativePiOwnDiskRefused("projection_mismatch");
    return value;
  };
  if (typeof authority.checkpoint.providerSessionId !== "string" || !authority.checkpoint.providerSessionId) throw new NativePiOwnDiskRefused("receipt_identity_mismatch");
  const expected: NativePiOwnDiskExpected = { allocationRestartKey: input.allocationRestartKey,
    identity: { runnerInstanceId: field("runnerInstanceId"), environmentLeaseId: field("environmentLeaseId"), runId: field("runId"),
      normalizedSessionId: field("normalizedSessionId"), turnId: field("turnId"), itemId: field("itemId") },
    settled: { piSessionId: authority.checkpoint.providerSessionId, runnerInstanceId: field("runnerInstanceId"), runId: field("runId"),
      turnId: authority.acceptedTurnId, normalizedSessionId: field("normalizedSessionId"), remoteCwd: authority.remote.remoteCwd } };
  const controllerStateValueSha256 = `sha256:${nativeSha256(input.readControlState())}`;
  const inspect = () => inspectNativePiOwnDisk({ runner: input.runner, runnerDirectory: input.runnerDirectory, expected });
  const source = await inspect();
  const verifyPredecessor = async () => {
    const latest = await input.inspectAuthority();
    if (latest.acceptedResultId !== authority.acceptedResultId || latest.acceptedTurnId !== authority.acceptedTurnId
      || nativeSha256(latest.checkpoint) !== nativeSha256(authority.checkpoint)
      || nativeSha256(latest.previousExecution) !== nativeSha256(authority.previousExecution)
      || `sha256:${nativeSha256(input.readControlState())}` !== controllerStateValueSha256
      || nativeSha256(await inspect()) !== nativeSha256(source)) throw new NativePiOwnDiskRefused("evidence_changed");
  };
  return { authority, expected, source, runnerDirectory: input.runnerDirectory, controllerStateValueSha256, verifyPredecessor };
}

/** Only after the ordinary current-run claim; every await revalidates that claim before the next mutation.
 * No rollback deletes a file, trims a session, or selects an older backup. The caller can try an independently safe
 * saved-copy road for an ineligible candidate; an interrupted publication itself remains fail-closed. */
export async function prepareNativePiOwnDiskProjection(input: {
  runner: CommandManagedRuntimeRunner; runnerDirectory: string; expected: NativePiOwnDiskExpected; source: NativePiOwnDiskSource;
  target: { runId: string; leaseId: string; providerLeaseId: string; claimSha256: string; controllerStateValueSha256: string };
  revalidateAuthority: () => Promise<void>; signal?: AbortSignal;
}): Promise<SettledOwnDiskCut> {
  const proof: SettledOwnDiskProjection = { schema: "paperclip.pi-own-disk-projection.v1", attemptId: randomUUID(),
    source: structuredClone(input.expected.identity), targetRunId: input.target.runId, targetLeaseId: input.target.leaseId,
    providerLeaseId: input.target.providerLeaseId, claimSha256: input.target.claimSha256, bootId: input.source.bootId,
    runnerStateSha256: input.source.runnerStateSha256, runnerStateValueSha256: input.source.runnerStateValueSha256,
    controllerStateValueSha256: input.target.controllerStateValueSha256,
    providerStateSha256: input.source.providerStateSha256, processMarkerSha256: input.source.processMarkerSha256,
    receiptSha256: input.source.settled.receiptSha256, identitySha256: input.source.settled.identitySha256,
    ancillaryStateSha256: input.source.ancillaryStateSha256, sessionSha256: input.source.settled.sessionSha256,
    sessionBytes: input.source.settled.receipt.sessionBytes };
  const check = async () => { input.signal?.throwIfAborted(); await input.revalidateAuthority(); input.signal?.throwIfAborted(); };
  const remote = { runner: input.runner, runnerDirectory: input.runnerDirectory, expected: input.expected, projection: proof };
  await check();
  if ((await operation({ ...remote, action: "stage" })).state !== "staged") throw new NativePiOwnDiskRefused("restore_interrupted");
  await check();
  if ((await operation({ ...remote, action: "publish" })).state !== "published") throw new NativePiOwnDiskRefused("restore_interrupted");
  await check();
  if ((await operation({ ...remote, action: "commit" })).state !== "committed") throw new NativePiOwnDiskRefused("restore_interrupted");
  await check();
  return { proof, revalidate: async () => {
    await check();
    if ((await operation({ ...remote, action: "verify" })).state !== "verified") throw new NativePiOwnDiskRefused("restore_interrupted");
    await check();
  } };
}
