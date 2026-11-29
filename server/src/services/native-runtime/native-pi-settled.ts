import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";

/** Driver-owned, idle-bound receipt. It contains no environment, credentials or conversation content. */
export interface NativePiSettledReceipt {
  schema: "paperclip.pi-settled.v1";
  piSessionId: string;
  runnerInstanceId: string;
  runId: string;
  turnId: string;
  sessionBytes: number;
  sessionSha256: string;
  lastEntryId?: string;
  lastEntryType: string;
  at: string;
}
export interface NativePiSettledExpected {
  piSessionId: string;
  runnerInstanceId: string;
  runId: string;
  turnId: string;
  normalizedSessionId: string;
  remoteCwd: string;
}
export interface NativePiSettledProof {
  receipt: NativePiSettledReceipt;
  receiptSha256: string;
  identitySha256: string;
  sessionSha256: string;
}
export type NativePiSettledRefusal = "receipt_invalid" | "receipt_identity_mismatch" | "session_size_mismatch"
  | "session_hash_mismatch" | "session_entry_mismatch" | "session_identity_mismatch" | "unsafe_file"
  | "evidence_changed" | "settled_state_unavailable" | "process_unknown";
export class NativePiSettledRefused extends Error {
  constructor(readonly reason: NativePiSettledRefusal, readonly diskTailBytes?: number) { super(`native_pi_settled_refused:${reason}`); }
}
const REASONS = new Set<NativePiSettledRefusal>(["receipt_invalid", "receipt_identity_mismatch", "session_size_mismatch",
  "session_hash_mismatch", "session_entry_mismatch", "session_identity_mismatch", "unsafe_file", "evidence_changed",
  "settled_state_unavailable", "process_unknown"]);

/** Shared sandbox-only implementation. Publication reuses this exact verifier rather than a weaker size check.
 * File contents, process arguments and filesystem errors never leave the sandbox. Files are never repaired.
 * Reads use opened no-follow descriptors and verify metadata again, not a second path-based stream. */
export const NATIVE_PI_SETTLED_HELPERS = String.raw`
const fs = require("node:fs"), p = require("node:path"), crypto = require("node:crypto");
function refuse(reason, diskTailBytes) { const error = new Error(reason); error.refusal = reason;
  if (Number.isSafeInteger(diskTailBytes) && diskTailBytes > 0) error.diskTailBytes = diskTailBytes;
  throw error; }
const record = value => value !== null && typeof value === "object" && !Array.isArray(value) ? value : {};
const id = value => typeof value === "string" && value.length > 0 && value.length <= 512 && !value.includes("\0");
const sha = bytes => "sha256:" + crypto.createHash("sha256").update(bytes).digest("hex");
function safeDirectory(path, privateMode = true) {
  if (!p.isAbsolute(path) || p.normalize(path) !== path) refuse("unsafe_file");
  let current = p.parse(path).root;
  for (const part of path.slice(current.length).split(p.sep).filter(Boolean)) {
    current = p.join(current, part);
    const stat = fs.lstatSync(current);
    if (!stat.isDirectory() || stat.isSymbolicLink()) refuse("unsafe_file");
  }
  if (privateMode && (fs.lstatSync(path).mode & 63)) refuse("unsafe_file");
}
function fileStat(fd) {
  const stat = fs.fstatSync(fd);
  if (!stat.isFile() || stat.nlink !== 1 || (stat.mode & 63)) refuse("unsafe_file");
  return stat;
}
function unchanged(before, after) {
  if (before.dev !== after.dev || before.ino !== after.ino || before.size !== after.size
    || before.mtimeMs !== after.mtimeMs || before.ctimeMs !== after.ctimeMs) refuse("evidence_changed");
}
function readSmall(path, max = 8192) {
  safeDirectory(p.dirname(path));
  const fd = fs.openSync(path, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
  try {
    const before = fileStat(fd);
    if (before.size <= 0 || before.size > max) refuse("unsafe_file");
    const bytes = fs.readFileSync(fd);
    unchanged(before, fileStat(fd));
    if (bytes.length !== before.size) refuse("evidence_changed");
    return bytes;
  } finally { fs.closeSync(fd); }
}
// Native quiescence is independent of trace equality. A copied trace cannot clear unknown tools,
// an unacknowledged command or an in-flight provider turn on either the carried tree or saved tree.
function assertPiNativeSettled(state, provider, expected, lifecycles) {
  if (state.schema !== "paperclip.runner.durable.state.v1" || state.runId !== expected.runId
    || state.runnerInstanceId !== expected.runnerInstanceId || state.normalizedSessionId !== expected.normalizedSessionId
    || !lifecycles.includes(state.lifecycle) || !Array.isArray(state.outbox) || state.outbox.length || state.backpressure !== false
    || !Number.isSafeInteger(state.nextSourceSeq) || state.nextSourceSeq <= 0 || state.ackedSourceSeq !== state.nextSourceSeq - 1
    || state.warmTransition !== undefined || (state.pendingTerminalDelivery ?? null) !== null
    || (state.pendingProviderCleanup ?? null) !== null || (state.recoverableFailure ?? null) !== null
    || !state.processedCommands || typeof state.processedCommands !== "object" || Array.isArray(state.processedCommands)
    || Object.values(state.processedCommands).some(value => record(value).status !== "completed")) refuse("runner_unsettled");
  if (provider.schema !== "paperclip.runner.codex-provider-state.v1" || !["session_open", "provider_exited"].includes(provider.lifecycle)
    || record(provider.config).provider !== "pi_rpc" || record(provider.config).driver !== "pi_rpc"
    || provider.threadId !== expected.piSessionId || provider.activeProviderTurnId !== null
    || provider.ambiguousTurnStartPending !== false || provider.completedTurnAuthoritative !== true
    || provider.completedProviderTurnId !== expected.turnId || (provider.startupAttempt ?? null) !== null
    || provider.receiptLimitInterruptPending === true || provider.awaitingRunAttach === true
    || !Array.isArray(provider.pendingEvents) || provider.pendingEvents.length
    || !Array.isArray(provider.queuedEvents) || provider.queuedEvents.length
    || !provider.toolBridge || !record(provider.toolBridge).pending || Array.isArray(record(provider.toolBridge).pending)
    || typeof record(provider.toolBridge).pending !== "object" || Object.keys(record(provider.toolBridge).pending).length
    || record(provider.toolBridge).durableRunReceiptLimitReached === true
    || (provider.goal != null && (record(provider.goal).status === "active" || record(provider.goal).workingNow !== false))) refuse("provider_unsettled");
}
function parseReceipt(bytes, expected) {
  let value; try { value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)); } catch { refuse("receipt_invalid"); }
  const keys = ["schema", "piSessionId", "runnerInstanceId", "runId", "turnId", "sessionBytes", "sessionSha256", "lastEntryId", "lastEntryType", "at"];
  if (!value || typeof value !== "object" || Array.isArray(value) || Object.keys(value).some(key => !keys.includes(key))
    || !keys.filter(key => key !== "lastEntryId").every(key => Object.hasOwn(value, key)) || value.schema !== "paperclip.pi-settled.v1"
    || !["piSessionId", "runnerInstanceId", "runId", "turnId", "lastEntryType"].every(key => id(value[key]))
    || (Object.hasOwn(value, "lastEntryId") && !id(value.lastEntryId))
    || !Number.isSafeInteger(value.sessionBytes) || value.sessionBytes <= 0 || typeof value.sessionSha256 !== "string" || !/^[a-f0-9]{64}$/.test(value.sessionSha256)
    || typeof value.at !== "string" || value.at.length > 128 || !Number.isFinite(Date.parse(value.at))) refuse("receipt_invalid");
  if (["piSessionId", "runnerInstanceId", "runId", "turnId"].some(key => !id(expected[key]))
    || ["piSessionId", "runnerInstanceId"].some(key => value[key] !== expected[key])) refuse("receipt_identity_mismatch");
  return value;
}
// Shared byte verifier: the receipt path supplies its exact entry binding; the legacy-copy path
// supplies only a pre-proven whole-disk hash. The latter NEVER grants own-disk relaunch authority.
async function inspectPiTraceAtHash(runnerDirectory, expected, receipt, matchReceiptEntry = false) {
  if (!Number.isSafeInteger(receipt.sessionBytes) || receipt.sessionBytes <= 0
    || typeof receipt.sessionSha256 !== "string" || !/^(sha256:)?[a-f0-9]{64}$/.test(receipt.sessionSha256)) refuse("receipt_invalid");
  if (!id(expected.normalizedSessionId) || typeof expected.remoteCwd !== "string" || !p.isAbsolute(expected.remoteCwd)) refuse("receipt_identity_mismatch");
  safeDirectory(runnerDirectory);
  const sessionRoot = p.join(runnerDirectory, "pi-sessions", crypto.createHash("sha256").update(expected.normalizedSessionId).digest("hex"));
  safeDirectory(sessionRoot);
  const identityBytes = readSmall(p.join(sessionRoot, "identity.json"));
  let identity; try { identity = record(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(identityBytes))); } catch { refuse("session_identity_mismatch"); }
  if (identity.sessionId !== receipt.piSessionId || identity.cwd !== expected.remoteCwd || !id(identity.model)) refuse("session_identity_mismatch");
  const session = p.join(sessionRoot, "session.jsonl");
  const fd = fs.openSync(session, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
  let hash;
  try {
    const before = fileStat(fd);
    // Exact equality: a longer file with the same prefix is a newer turn, never a recoverable prefix.
    if (before.size !== receipt.sessionBytes) refuse("session_size_mismatch", before.size - receipt.sessionBytes);
    if (receipt.runId !== expected.runId || receipt.turnId !== expected.turnId) refuse("receipt_identity_mismatch");
    // The producer permits an absent ID. Road (a) does not: latest safety steer requires this binding.
    if (matchReceiptEntry && !id(receipt.lastEntryId)) refuse("session_entry_mismatch");
    const hasher = crypto.createHash("sha256"), decoder = new TextDecoder("utf-8", { fatal: true });
    let pending = "", count = 0, total = 0, last;
    function line(text) {
      if (!text || Buffer.byteLength(text, "utf8") > 67108864) refuse("session_entry_mismatch");
      let entry; try { entry = record(JSON.parse(text)); } catch { refuse("session_entry_mismatch"); }
      if (!id(entry.type) || (Object.hasOwn(entry, "id") && !id(entry.id))) refuse("session_entry_mismatch");
      if (!count) {
        if (entry.type !== "session" || entry.id !== receipt.piSessionId || entry.cwd !== expected.remoteCwd) refuse("session_identity_mismatch");
      } else if (entry.type === "session") refuse("session_identity_mismatch");
      count++; last = entry;
    }
    try {
      for await (const chunk of fs.createReadStream("", { fd, autoClose: false })) {
        total += chunk.length; hasher.update(chunk); pending += decoder.decode(chunk, { stream: true });
        let newline; while ((newline = pending.indexOf("\n")) >= 0) { line(pending.slice(0, newline)); pending = pending.slice(newline + 1); }
        if (pending.length > 67108864) refuse("session_entry_mismatch");
      }
      pending += decoder.decode();
    } catch (error) { if (error.refusal) throw error; refuse("session_entry_mismatch"); }
    unchanged(before, fileStat(fd));
    if (total !== receipt.sessionBytes) refuse("evidence_changed");
    hash = "sha256:" + hasher.digest("hex");
    if (hash.slice(7) !== receipt.sessionSha256.replace(/^sha256:/, "")) refuse("session_hash_mismatch");
    if (pending !== "" || count < 2
      || (matchReceiptEntry && (!id(last.id) || last.id !== receipt.lastEntryId || last.type !== receipt.lastEntryType))) refuse("session_entry_mismatch");
  } finally { fs.closeSync(fd); }
  if (!readSmall(p.join(sessionRoot, "identity.json")).equals(identityBytes)) refuse("evidence_changed");
  return { identitySha256: sha(identityBytes), sessionSha256: hash };
}
async function inspectPiSettled(runnerDirectory, expected) {
  if (!id(expected.normalizedSessionId)) refuse("receipt_identity_mismatch");
  const sessionRoot = p.join(runnerDirectory, "pi-sessions", crypto.createHash("sha256").update(expected.normalizedSessionId).digest("hex"));
  const receiptBytes = readSmall(p.join(sessionRoot, "settled.json")), receipt = parseReceipt(receiptBytes, expected);
  const proof = await inspectPiTraceAtHash(runnerDirectory, expected, receipt, true);
  if (!readSmall(p.join(sessionRoot, "settled.json")).equals(receiptBytes)) refuse("evidence_changed");
  return { receipt, receiptSha256: sha(receiptBytes), identitySha256: proof.identitySha256, sessionSha256: proof.sessionSha256 };
}
`;

export const NATIVE_PI_SETTLED_INSPECT_SCRIPT = NATIVE_PI_SETTLED_HELPERS + String.raw`
(async () => {
  const input = JSON.parse(fs.readFileSync(0, "utf8"));
  const proof = await inspectPiSettled(input.runnerDirectory, input.expected);
  process.stdout.write(JSON.stringify({ state: "verified", proof }));
})().catch(error => { process.stdout.write(JSON.stringify({ state: "refused", reason: error.refusal || "settled_state_unavailable", diskTailBytes: error.diskTailBytes })); });
`;

export async function inspectNativePiSettled(input: {
  runner: CommandManagedRuntimeRunner;
  runnerDirectory: string;
  expected: NativePiSettledExpected;
}): Promise<NativePiSettledProof> {
  let output;
  try {
    output = await input.runner.execute({ command: "node", args: ["-e", NATIVE_PI_SETTLED_INSPECT_SCRIPT],
      stdin: JSON.stringify({ runnerDirectory: input.runnerDirectory, expected: input.expected }),
      bypassSession: true, timeoutMs: 60_000, commandTimeoutMs: 60_000 });
  } catch { throw new NativePiSettledRefused("process_unknown"); }
  if (output.exitCode !== 0 || output.timedOut) throw new NativePiSettledRefused("process_unknown");
  let result: { state?: string; proof?: NativePiSettledProof; reason?: NativePiSettledRefusal; diskTailBytes?: number };
  try { result = JSON.parse(output.stdout); } catch { throw new NativePiSettledRefused("settled_state_unavailable"); }
  if (result.state !== "verified" || !result.proof || !/^sha256:[a-f0-9]{64}$/.test(result.proof.receiptSha256)
    || !/^sha256:[a-f0-9]{64}$/.test(result.proof.identitySha256) || !/^sha256:[a-f0-9]{64}$/.test(result.proof.sessionSha256)) {
    throw new NativePiSettledRefused(REASONS.has(result.reason!) ? result.reason! : "settled_state_unavailable",
      Number.isSafeInteger(result.diskTailBytes) && result.diskTailBytes! > 0 ? result.diskTailBytes : undefined);
  }
  return result.proof;
}
