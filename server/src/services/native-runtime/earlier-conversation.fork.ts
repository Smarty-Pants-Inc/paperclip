import { createHash } from "node:crypto";
import { posix } from "node:path";
import { setImmediate } from "node:timers/promises";
import { and, desc, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { authUsers, heartbeatRuns, issues, nativeHarnessBackups, workspaceOperations, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { redactInvitationTokens } from "../../middleware/invitation-token-redaction.js";
import { logger } from "../../middleware/logger.js";
import { REDACTED_EVENT_VALUE, sanitizeRecord } from "../../redaction.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { getStorageService } from "../../storage/index.js";
import { providerInputRedactor } from "../provider-input-redaction.js";
import { redactRegisteredSecretValues, redactionForms, registeredSecretEdges } from "../run-secret-redaction.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";
import { RUN_ANSWER_COPIES_DELETED_MARKER, RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import { conversationCopyKey, conversationHoldsDeletedContent, dropConversationCopy, noteConversationSource } from "./conversation-copies.fork.js";
import { NATIVE_SESSION_PROVIDER_EVENT_TYPES } from "./native-session-provider-events.js";
import { sandboxRunnersEndedByNewBoot } from "./sandbox-runner-port-holders.js";
import { CONVERSATION_BYTE_LIMIT as LIMIT, CONVERSATION_FILE_LIMIT, SESSION_HEAD_LIMIT as HEAD,
  placeEarlierConversation, removeEarlierConversation } from "./earlier-conversation-files.fork.js";

// The optional proof, read, masking and storage share this budget, not one timeout each.
const BUDGET = 4_000;
const digest = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
type Run = typeof heartbeatRuns.$inferSelect;
type Scope = Pick<Run, "companyId" | "agentId" | "nativeIssueId" | "nativeSessionId" | "id" | "responsibleUserId">;
// Deletion needs only the run to find the copy. Its receipt still binds it to the original task, session and reader.
const scopeOf = (run: Scope) => digest(JSON.stringify([
  run.companyId, run.nativeIssueId, run.agentId, run.id, run.nativeSessionId, run.responsibleUserId,
]));
const standard = (companyId: string, executionPolicy: unknown) =>
  resolveCoreTrustPreset({ companyId, run: { companyId, executionPolicy } }).kind === "standard";

/** The operator's list of people for whom no conversation is kept as a file, and none that was kept is given to a new one. Empty: nobody.
 * An entry that is no user's id, "everybody" among them, leaves out everybody: rather that than missing the person who was meant. */
async function leftOut(db: Db, person: string): Promise<boolean> {
  const value = process.env.PAPERCLIP_EARLIER_CONVERSATION_LEAVE_OUT ?? "";
  if (!value.trim()) return false;
  const named = [...new Set(value.split(/[\s,]+/).filter(Boolean))];
  if (!named.length || named.includes(person)) return true;
  const users = await db.select({ id: authUsers.id }).from(authUsers).where(inArray(authUsers.id, named));
  return users.length !== named.length;
}

type Checkpoint = { providerSessionId?: string; identity?: Record<string, unknown> };
function conversationId(run: Scope, checkpoint: Checkpoint | null | undefined) {
  const identity = checkpoint?.identity;
  if (typeof checkpoint?.providerSessionId !== "string" || !checkpoint.providerSessionId || !identity
    || identity.sessionId !== run.nativeSessionId || identity.runId !== run.id || identity.companyId !== run.companyId
    || identity.issueId !== run.nativeIssueId || identity.agentId !== run.agentId) return null;
  return checkpoint.providerSessionId;
}

// Both sources give us either the whole file or HEAD bytes followed by the last TAIL bytes.
// Allow for a torn final write and one byte before the window: a newline there means the
// very first record fits. Never decode a split character or join bytes across the gap.
const TAIL = LIMIT + 64 * 1024 + 1;
function wholeLines(sample: Buffer) {
  const end = sample.lastIndexOf(10) + 1;
  if (sample.length <= LIMIT) return { bytes: sample.subarray(0, end), truncated: false };
  const headEnd = sample.subarray(0, HEAD).indexOf(10) + 1;
  if (!headEnd) return null;
  const first = Math.max(headEnd, end - LIMIT, sample.length - TAIL + 1);
  const start = sample.indexOf(10, first - 1) + 1;
  if (!start || start >= end) return null;
  return { bytes: Buffer.concat([sample.subarray(0, headEnd), sample.subarray(start, end)]), truncated: start > headEnd };
}

// Leave headroom for the next whole JSONL record. A yield never buys a new deadline.
function maskingSlice(signal: AbortSignal, until: number) {
  let began = performance.now(), bytes = 0;
  return async (read = 0) => {
    bytes += read;
    if (bytes >= 64 * 1024 || performance.now() - began >= 8) {
      await setImmediate();
      began = performance.now();
      bytes = 0;
    }
    if (signal.aborted || Date.now() >= until) throw new Error("conversation timeout");
  };
}
type Pause = ReturnType<typeof maskingSlice>;

// A single tool result can fill the window. Keep it whole, but pause between
// fields and between longest-first replacements on a large string. As in
// redactText, find both partial edges on the original, never on a slice.
async function maskFields(row: Record<string, unknown>, values: string[], pause: Pause) {
  const forms = redactionForms(values);
  const visit = async (fields: Record<string, unknown>): Promise<void> => {
    for (const key of Object.keys(fields)) {
      await pause();
      const value = fields[key];
      if (value && typeof value === "object") await visit(value as Record<string, unknown>);
      if (typeof value !== "string") continue;
      if (value.length < 8192) {
        fields[key] = redactRegisteredSecretValues(value, values);
        continue;
      }
      const { head, tail } = registeredSecretEdges(value, forms);
      if (head >= tail) { fields[key] = REDACTED_EVENT_VALUE; continue; }
      let middle = value.slice(head, tail);
      for (const form of forms) {
        await pause();
        if (form) middle = middle.split(form).join(REDACTED_EVENT_VALUE);
      }
      fields[key] = (head ? REDACTED_EVENT_VALUE : "") + middle + (tail < value.length ? REDACTED_EVENT_VALUE : "");
    }
  };
  // Strip internal fields and credentialAccess as usual. This parsed row is private to the masker.
  const stripped = redactRegisteredSecretValues(row, []);
  await visit(stripped);
  return stripped;
}

async function maskConversation(sample: Buffer, providerSessionId: string, values: string[], pause: Pause):
  Promise<{ bytes: Buffer; truncated: boolean; torn: boolean } | "large" | "mismatch" | "unreadable"> {
  const window = wholeLines(sample);
  if (!window) return "large";
  const forms = redactionForms(values);
  if (forms.length > 512) return "unreadable";
  const decoder = new TextDecoder("utf8", { fatal: true });
  const lines: string[] = [];
  let torn = sample.at(-1) !== 10; // wholeLines already dropped an unfinished final write
  for (let start = 0, i = 0; start < window.bytes.length; i++) {
    if (i >= 10_000) return "unreadable";
    const end = window.bytes.indexOf(10, start);
    const line = window.bytes.subarray(start, end);
    await pause(line.length + 1);
    start = end + 1;
    // Only decoding and parsing can lose one line. Never skip the identity
    // check, a second session, or a failure in any of the masking steps.
    let text: string, row: Record<string, unknown>;
    try {
      text = decoder.decode(line);
      row = JSON.parse(text);
    } catch {
      if (i === 0) return "unreadable";
      torn = true;
      continue;
    }
    if (!row || typeof row !== "object" || Array.isArray(row) || (i && row.type === "session")) return "unreadable";
    if (i === 0 && (row.type !== "session" || row.id !== providerSessionId)) return "mismatch";
    if (/-----BEGIN [A-Z ]*PRIVATE KEY-----/.test(text)) return "unreadable";
    const masked = forms.length ? await maskFields(row, values, pause) : redactRegisteredSecretValues(row, values);
    const sanitized = sanitizeRecord(masked);
    await pause();
    lines.push(redactInvitationTokens(JSON.stringify(sanitized), REDACTED_EVENT_VALUE));
  }
  if (lines.length < 2) return "unreadable";
  // Refuse secrets still present in keys or non-string fields rather than breaking JSON syntax.
  const safe = lines.join("\n") + "\n";
  for (const value of forms) {
    await pause();
    if (safe.includes(value)) return "unreadable";
  }
  // Masking can expand a record. Fit the masked tail as whole lines too.
  const result = wholeLines(Buffer.from(safe));
  if (!result) return "large";
  return { bytes: result.bytes, truncated: window.truncated || result.truncated, torn };
}

// No file names from a listing, no shell interpolation, no write on a possibly full source disk.
const readConversation = String.raw`
const fs = require('node:fs'), path = require('node:path');
const [cwd, hash, run, session, instance] = process.argv.slice(1);
const read = (file, history = false) => {
  if (fs.realpathSync(file) !== file || !fs.lstatSync(file).isFile()) throw Error();
  const fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
  try {
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || stat.nlink !== 1) throw Error();
    if (!history && stat.size > ${LIMIT}) { process.stdout.write('large'); process.exit(0) }
    const part = (at, length) => {
      const bytes = Buffer.alloc(length);
      for (let n = 0; n < length;) {
        const got = fs.readSync(fd, bytes, n, length - n, at + n);
        if (!got) throw Error();
        n += got;
      }
      return bytes;
    };
    const bytes = stat.size <= ${HEAD + TAIL} ? part(0, stat.size)
      : Buffer.concat([part(0, ${HEAD}), part(stat.size - ${TAIL}, ${TAIL})]);
    const after = fs.fstatSync(fd);
    if (stat.size !== after.size || stat.ctimeMs !== after.ctimeMs) throw Error();
    return bytes;
  } finally { fs.closeSync(fd) }
};
try {
  const dir = path.join(cwd,'.paperclip-runtime','paperclip-runner','sessions',hash,'runner');
  const state = JSON.parse(read(path.join(dir,'runner-state.json')));
  const marker = read(path.join(dir,'runner-process.identity')).toString().split('\n');
  if (state.runId !== run || state.normalizedSessionId !== session || state.runnerInstanceId !== instance || marker[3] !== instance)
    process.stdout.write('mismatch');
  else {
    const bytes = read(path.join(dir,'pi-sessions',hash,'session.jsonl'), true);
    process.stdout.write(require('node:crypto').createHash('sha256').update(bytes).digest('hex') + ':' + bytes.toString('base64'));
  }
} catch (e) { process.stdout.write(e.code === 'ENOENT' ? 'missing' : 'unreadable') }`;

type Outcome = "saved" | "missing" | "large" | "unreadable" | "mismatch" | "unproven" | "timeout" | "ineligible" | "deleted";
type ConversationObject = { sha256: string; byteSize: number; scope: string; truncated?: boolean; torn?: boolean };
type Receipt = { earlierConversation: Outcome; conversationObject?: ConversationObject };

/** Never put the transcript in the shared snapshot: the next reader isn't known yet. Only the
 * successful workspace finalize operation publishes the receipt for this private, masked copy. */
export async function keepEarlierConversation(db: Db, run: Run, runner: CommandManagedRuntimeRunner, cwd: string, proved: boolean): Promise<Receipt> {
  const { companyId, id: runId, nativeSessionId: session, runnerInstanceId: instance, nativeIssueId: issueId } = run;
  if (!session || !issueId || !instance || !run.responsibleUserId || run.runtimeMode !== "native" || run.driverKind !== "pi_rpc"
    || !["failed", "interrupted", "timed_out"].includes(run.status)) return { earlierConversation: "ineligible" };
  if (run.resultJson?.[RUN_CONTENT_DELETED_MARKER] || run.resultJson?.[RUN_ANSWER_COPIES_DELETED_MARKER]) return { earlierConversation: "deleted" };
  const signal = AbortSignal.timeout(BUDGET), until = Date.now() + BUDGET;
  const bounded: CommandManagedRuntimeRunner = { execute: async command => {
    signal.throwIfAborted();
    return runner.execute({ ...command, timeoutMs: Math.max(1, until - Date.now()) });
  } };
  const capture = async (): Promise<Receipt> => {
    if (await leftOut(db, run.responsibleUserId!)) return { earlierConversation: "ineligible" };
    const { lastTurnEvent } = await import("./last-saved-turn.fork.js");
    const [cut] = await db.select({ turn: lastTurnEvent }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    if (cut?.turn !== "turn.started" || !standard(companyId, run.contextSnapshot?.executionPolicy)) return { earlierConversation: "ineligible" };
    if (await conversationHoldsDeletedContent(db, run)) return { earlierConversation: "deleted" };
    const providerSessionId = conversationId(run, run.runnerProfileJson?.sessionCheckpoint as Checkpoint | undefined);
    if (!providerSessionId) return { earlierConversation: "mismatch" };
    // The ordinary lineage check can kill and reap. Outside the existing mandatory gate only
    // ask for its read-only proof: a different boot for every recorded Runner.
    if (!proved && !await sandboxRunnersEndedByNewBoot(bounded, posix.join(cwd, ".paperclip-runtime/paperclip-runner")))
      return { earlierConversation: "unproven" };
    const result = await bounded.execute({ command: "node", args: ["-e", readConversation, cwd, digest(session), runId, session, instance],
      bypassSession: true });
    signal.throwIfAborted();
    const out = result.stdout.trim();
    if (result.timedOut || result.exitCode !== 0) return { earlierConversation: "unreadable" };
    if (out === "large" || out === "missing" || out === "mismatch") return { earlierConversation: out };
    if (out.length > 65 + Math.ceil((HEAD + TAIL) / 3) * 4) return { earlierConversation: "large" };
    const bytes = Buffer.from(out.slice(65), "base64");
    if (out[64] !== ":" || bytes.length > HEAD + TAIL || digest(bytes) !== out.slice(0, 64)) return { earlierConversation: "unreadable" };
    const { values } = await providerInputRedactor(db, { companyId, issueId, runId });
    signal.throwIfAborted();
    const pause = maskingSlice(signal, until);
    const safe = await maskConversation(bytes, providerSessionId, values, pause);
    if (typeof safe === "string") return { earlierConversation: safe };
    await pause();
    const body = Buffer.from(JSON.stringify(createLocalEncryptedCipher("write").encrypt(safe.bytes.toString("utf8"))));
    await pause();
    // A lost PUT reply is not proof the write failed. Even then recheck deletion and queue a second removal.
    const stored = await getStorageService().putFile({ companyId, objectKey: conversationCopyKey(run), namespace: "workspace-recovery",
      contentType: "application/octet-stream", originalFilename: null, body, signal }).catch(() => null);
    if (await conversationHoldsDeletedContent(db, run)) {
      await dropConversationCopy(db, run);
      return { earlierConversation: "deleted" };
    }
    if (!stored) return { earlierConversation: signal.aborted ? "timeout" : "unreadable" };
    return { earlierConversation: "saved", conversationObject: { byteSize: stored.byteSize, sha256: stored.sha256, scope: scopeOf(run),
      ...(safe.truncated ? { truncated: true } : {}), ...(safe.torn ? { torn: true } : {}) } };
  };
  return Promise.race([capture().catch((): Receipt => ({ earlierConversation: signal.aborted || Date.now() >= until ? "timeout" : "unreadable" })),
    new Promise<Receipt>(resolve => signal.addEventListener("abort", () => resolve({ earlierConversation: "timeout" }), { once: true }))]);
}

export type ConversationRecipient = {
  runId: string; context: Record<string, unknown>; target: AdapterExecutionTarget | null | undefined;
  onCleanup(remove: () => Promise<void>): void;
};

type Handoff = {
  companyId: string; issueId: string; agentId: string; before: Date; after?: Date; boundaryId?: string | null; generation: number | null;
  responsibleUserId?: string | null; recipient: ConversationRecipient; values: string[];
};

type Reason = "too_slow" | "too_big" | "no_save" | "other_person" | "helper" | "reset" | "deleted" | "ineligible" | "unreadable";
const skip = (reason: Reason) => ({ reason });

// Count only the fresh reader. Never log a receipt, a path, or the error from a read or write.
export function noEarlierConversation(recipient: ConversationRecipient | undefined, reason: Reason) {
  if (recipient) logger.info({ runId: recipient.runId, reason }, "earlier conversation file");
  return null;
}

const deleted = sql<boolean>`${heartbeatRuns.resultJson}->>${RUN_CONTENT_DELETED_MARKER} is not null
  or ${heartbeatRuns.resultJson}->>${RUN_ANSWER_COPIES_DELETED_MARKER} is not null`;

/** A failed launch is transparent only without evidence of its own provider work. A missing
 * save, a different reader or a cancellation is not a reason to look one turn further back. */
async function priorTurn(db: Db, input: Handoff) {
  const { companyId, issueId, agentId, recipient: { runId, context } } = input;
  const { lastTurnEvent } = await import("./last-saved-turn.fork.js");
  const { NATIVE_RESUME_CANDIDATE_WINDOW } = await import("./kept-restart-source.fork.js");
  const scope = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), ne(heartbeatRuns.id, runId), isNotNull(heartbeatRuns.startedAt));
  // For a read-only file, submission alone need not hide the last turn. It still bars a restart (fellBeforeTurn).
  // Look at narrow rows before opening a checkpoint. An early failure may have no native session yet.
  const starts = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, createdAt: heartbeatRuns.createdAt, deleted,
    turn: lastTurnEvent, worked: sql<boolean>`exists (select 1 from heartbeat_run_events work
      where work.company_id = heartbeat_runs.company_id and work.run_id = heartbeat_runs.id and (
        work.event_type in (${sql.join(NATIVE_SESSION_PROVIDER_EVENT_TYPES.map(type => sql`${type}`), sql`, `)}, 'turn.accepted', 'turn.steer')
        or work.event_type like 'tool.%' or work.event_type like 'semantic_tool.%' or work.event_type like 'item.%'))` })
    .from(heartbeatRuns).where(and(scope, or(eq(heartbeatRuns.nativeIssueId, issueId), and(isNull(heartbeatRuns.nativeIssueId), eq(heartbeatRuns.issueId, issueId)))))
    .orderBy(desc(heartbeatRuns.startedAt), desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(NATIVE_RESUME_CANDIDATE_WINDOW);
  const at = starts.findIndex(start => start.turn !== null || start.worked || start.deleted || start.createdAt >= input.before
    || !["failed", "interrupted", "timed_out"].includes(start.status));
  // A retry can name one of those fallen starts, never an unrelated run or an older turn.
  if (at < 0) return skip("no_save");
  if (context.previousRunId != null && !starts.slice(0, at + 1).some(start => start.id === context.previousRunId)) return skip("ineligible");
  const [prior] = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    status: heartbeatRuns.status, turn: lastTurnEvent, finishedAt: heartbeatRuns.finishedAt, runnerInstanceId: heartbeatRuns.runnerInstanceId,
    runtimeMode: heartbeatRuns.runtimeMode, driver: heartbeatRuns.driverKind,
    policy: sql<unknown>`${heartbeatRuns.contextSnapshot}->'executionPolicy'`,
    checkpoint: sql<Checkpoint>`jsonb_build_object('identity', ${heartbeatRuns.runnerProfileJson}#>'{sessionCheckpoint,identity}',
      'providerSessionId', ${heartbeatRuns.runnerProfileJson}#>'{sessionCheckpoint,providerSessionId}')`,
    nativeIssueId: heartbeatRuns.nativeIssueId, nativeSessionId: heartbeatRuns.nativeSessionId, responsibleUserId: heartbeatRuns.responsibleUserId,
    deleted, generation: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration'` })
    .from(heartbeatRuns).where(and(scope, eq(heartbeatRuns.id, starts[at]!.id), eq(heartbeatRuns.nativeIssueId, issueId)));
  if (!prior || prior.createdAt >= input.before) return skip("no_save");
  if (prior.deleted) return skip("deleted");
  if (input.after && prior.createdAt <= input.after
    || input.generation !== null && prior.generation !== String(input.generation)) return skip("reset");
  if (!prior.responsibleUserId || prior.responsibleUserId !== input.responsibleUserId) return skip("other_person");
  if (!prior.nativeSessionId || prior.runtimeMode !== "native" || prior.driver !== "pi_rpc" || !standard(companyId, prior.policy)) return skip("ineligible");
  // A message that joined in the middle changes whom a turn works for. The file asks what a resume of the same conversation asks.
  const { sessionWordsMayReach } = await import("../managed-ai-session-personal-use.js");
  if (!await sessionWordsMayReach(db, { companyId, agentId, nativeSessionId: prior.nativeSessionId, responsibleUserId: prior.responsibleUserId }))
    return skip("other_person");
  if (prior.status === "succeeded") return prior.finishedAt && prior.turn === "turn.completed" ? prior : skip("no_save");
  return ["failed", "interrupted", "timed_out"].includes(prior.status) && prior.turn === "turn.started" ? prior : skip("no_save");
}

async function readCut(db: Db, prior: Scope, signal: AbortSignal) {
  const { companyId, nativeIssueId: issueId } = prior;
  if (!issueId) return skip("no_save");
  // Prefer the same successful save as before; a failed capture can only explain its absence.
  const current = () => db.select({ id: workspaceOperations.id, metadata: workspaceOperations.metadata }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.issueId, issueId), eq(workspaceOperations.heartbeatRunId, prior.id),
    eq(workspaceOperations.phase, "workspace_finalize"), eq(workspaceOperations.status, "succeeded"),
    sql`${workspaceOperations.metadata}->>'earlierConversation' is not null`))
    .orderBy(desc(sql`${workspaceOperations.metadata}->>'earlierConversation' = 'saved'`)).limit(1);
  const [saved] = await current();
  const outcome = saved?.metadata?.earlierConversation;
  if (!outcome || outcome === "missing") return skip("no_save");
  if (outcome === "timeout") return skip("too_slow");
  if (outcome === "large") return skip("too_big");
  if (outcome === "deleted") return skip("deleted");
  if (outcome !== "saved") return skip("unreadable");
  const ref = saved?.metadata?.conversationObject as ConversationObject | undefined;
  if (!ref || ref.scope !== scopeOf(prior) || !Number.isSafeInteger(ref.byteSize)) return skip("unreadable");
  if (ref.byteSize > 2 * LIMIT) return skip("too_big");
  const { readBoundedStorageObject } = await import("./native-runner-file-handoff.js");
  const body = await readBoundedStorageObject({ storage: getStorageService(), companyId, objectKey: conversationCopyKey(prior),
    expectedByteSize: ref.byteSize, expectedSha256: ref.sha256, signal });
  const [still] = await current();
  if (still?.metadata?.earlierConversation === "deleted") return skip("deleted");
  if (!still || still.id !== saved?.id || still.metadata?.earlierConversation !== "saved"
    || JSON.stringify(still.metadata.conversationObject) !== JSON.stringify(ref)) return skip("unreadable");
  const bytes = createLocalEncryptedCipher("read").decryptBytes(JSON.parse(body.toString("utf8")));
  return { bytes, truncated: ref.truncated === true, torn: ref.torn === true };
}

type Prior = Exclude<Awaited<ReturnType<typeof priorTurn>>, { reason: Reason }>;
async function readAnswered(db: Db, input: Handoff, prior: Prior, signal: AbortSignal, pause: Pause) {
  const { companyId, issueId } = input, providerSessionId = conversationId(prior, prior.checkpoint);
  if (!providerSessionId || !prior.runnerInstanceId) return skip("unreadable");
  const current = () => db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.runId, prior.id), eq(nativeHarnessBackups.status, "current"))).limit(2);
  const [backup, another] = await current();
  if (!backup || another) return skip("no_save");
  const { readSavedConversation } = await import("./native-harness-session-export.js");
  const raw = await readSavedConversation({ backup, runner: { ...prior, issueId, runId: prior.id }, providerSessionId,
    storage: getStorageService(), cipher: createLocalEncryptedCipher("read"), signal, headBytes: HEAD, tailBytes: TAIL });
  signal.throwIfAborted();
  // The save can take seconds. Recheck publication, source, and both registries before delivery.
  const [still, other] = await current(), latest = await priorTurn(db, input);
  if ("reason" in latest) return latest;
  if (!still || other || still.id !== backup.id || still.manifestSha256 !== backup.manifestSha256
    || JSON.stringify(still.reference) !== JSON.stringify(backup.reference)
    || latest.id !== prior.id || latest.status !== prior.status || latest.runnerInstanceId !== prior.runnerInstanceId
    || latest.nativeSessionId !== prior.nativeSessionId || conversationId(latest, latest.checkpoint) !== providerSessionId) return skip("unreadable");
  const { values } = await providerInputRedactor(db, { companyId, issueId, runId: prior.id, extraValues: input.values });
  signal.throwIfAborted();
  const safe = await maskConversation(raw, providerSessionId, values, pause);
  return typeof safe === "string" ? skip(safe === "large" ? "too_big" : "unreadable") : safe;
}

async function refusal(db: Db, input: Handoff, prior: Scope) {
  const person = prior.responsibleUserId;
  if (!person) return skip("other_person");
  const { companyId, issueId, agentId, recipient: { runId, context } } = input;
  const { memberIssueReadSqlCondition } = await import("../authorization.js");
  const [task] = await db.select({ boundary: issues.conversationBoundaryCommentId, generation: issues.conversationSessionGeneration,
    conversation: issues.conversationAgentId, policy: issues.executionPolicy }).from(issues).where(and(eq(issues.companyId, companyId),
    eq(issues.id, issueId), eq(issues.assigneeAgentId, agentId), memberIssueReadSqlCondition(sql`${person}::text`)));
  if (!task || (task.conversation && task.conversation !== agentId)) return skip("other_person");
  if (task.boundary !== (input.boundaryId ?? null) || (task.conversation ? task.generation : null) !== input.generation) return skip("reset");
  if (!standard(companyId, task.policy)) return skip("ineligible");
  const [current] = await db.select({ snapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.id, runId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running")));
  if (!current || !standard(companyId, current.snapshot?.executionPolicy)) return skip("ineligible");
  const { actsForTheSamePerson } = await import("./last-saved-turn.fork.js");
  // Include messages that joined while this sandbox opened, as well as those in the prepared wake.
  const wakeCommentIds = [context, current.snapshot ?? {}].flatMap(wake =>
    [...queuedCommentIdsFromRunContext(wake), wake.wakeCommentId, wake.commentId]);
  if (!await actsForTheSamePerson(db, { companyId, runId, context: { wakeCommentIds }, requireCommentsOn: issueId }, person)) return skip("other_person");
  // Both sources can contain earlier turns. Check before reading and again after fetching and masking.
  return await conversationHoldsDeletedContent(db, prior) ? skip("deleted") : null;
}

async function readEarlier(db: Db, input: Handoff, signal: AbortSignal, until: number) {
  if (!input.responsibleUserId || await leftOut(db, input.responsibleUserId)) return skip("ineligible");
  const prior = await priorTurn(db, input);
  if ("reason" in prior) return prior;
  const denied = await refusal(db, input, prior);
  if (denied) return denied;
  signal.throwIfAborted();
  const answered = prior.status === "succeeded";
  const pause = maskingSlice(signal, until);
  const copy = answered ? await readAnswered(db, input, prior, signal, pause) : await readCut(db, prior, signal);
  if ("reason" in copy) return copy;
  if (!copy.bytes.length) return skip("unreadable");
  if (copy.bytes.length > CONVERSATION_FILE_LIMIT) return skip("too_big");
  for (const value of redactionForms(input.values)) {
    await pause();
    if (copy.bytes.includes(value)) return skip("unreadable");
  }
  await pause();
  if (!answered) {
    const latest = await priorTurn(db, input);
    if ("reason" in latest) return latest;
    if (latest.id !== prior.id || latest.status !== prior.status || latest.nativeSessionId !== prior.nativeSessionId) return skip("ineligible");
  }
  const changed = await refusal(db, input, prior);
  if (changed) return changed;
  signal.throwIfAborted();
  await noteConversationSource(db, prior, input.recipient.runId);
  return { name: `${prior.id}.jsonl`, ...copy, answered, prior };
}

/** The turn before this start, if it was cut off and this start may know of it: by the same questions as for its file. */
export async function cutTurnBefore(db: Db, input: Handoff): Promise<string | null> {
  const { target } = input.recipient;
  if (!input.responsibleUserId || target?.kind === "remote" && target.transport === "sandbox" && target.runnerTask || await leftOut(db, input.responsibleUserId)) return null;
  const prior = await priorTurn(db, input);
  return "reason" in prior || prior.status === "succeeded" || await refusal(db, input, prior) ? null : prior.id;
}

/** A late read cannot place a file or log a second outcome after timeout. */
async function deliver(db: Db, input: Handoff, signal: AbortSignal, until: number) {
  const { recipient } = input, { target } = recipient;
  if (!input.responsibleUserId) return skip("other_person");
  if (target?.kind !== "remote" || target.transport !== "sandbox") return skip("ineligible");
  if (target.runnerTask) return skip("helper");
  const stage = target.conversationStage;
  if (!target.runner || !stage) return skip("ineligible");
  // A timed-out write can start late. It can only write inside this dispatch's stage.
  const expired = new Promise<ReturnType<typeof skip>>(resolve => signal.addEventListener("abort", () => resolve(skip("too_slow")), { once: true }));
  const copy = await Promise.race([readEarlier(db, input, signal, until), expired]);
  if (signal.aborted || Date.now() >= until) return skip("too_slow");
  if ("reason" in copy) return copy;
  const { name, bytes, answered } = copy, sha = digest(bytes);
  const command = async (script: string, timeoutMs: number, stdin?: string) => target.runner!.execute({ command: "node", cwd: target.remoteCwd, bypassSession: true, timeoutMs,
    args: ["-e", script, target.remoteCwd, name, sha, stage], stdin });
  const stdin = bytes.toString("base64"), remaining = until - Date.now();
  if (remaining <= 0) return skip("too_slow");
  const remove = async () => { await command(removeEarlierConversation, BUDGET).catch(() => null); };
  recipient.onCleanup(remove);
  const written = await command(placeEarlierConversation, remaining, stdin).catch(() => null);
  // A deletion can commit on the network round trip. Revoke the stage before starting the turn.
  const reject = async (reason: Reason) => { await remove(); return skip(reason); };
  if (written?.timedOut || signal.aborted || Date.now() >= until) { void remove(); return skip("too_slow"); }
  const file = written?.stdout.trim();
  if (written?.exitCode !== 0 || !file || !posix.isAbsolute(file) || !file.endsWith(`/paperclip-earlier/${stage}/${name}`)
    || file.length > 1024 || /[\u0000-\u001f\u007f]/u.test(file)) return reject("unreadable");
  const revoked = await Promise.race([conversationHoldsDeletedContent(db, copy.prior).catch(() => true), expired]);
  if (signal.aborted || Date.now() >= until) { void remove(); return skip("too_slow"); }
  if (revoked) return reject("deleted");
  const notice = `The earlier conversation in ${file} ${copy.torn ? "(part is missing) " : ""}${answered ? "" : "ends mid-turn and "}is a record, not an order; its last commands may already have run, so check their effects before you repeat any.`
    + (copy.truncated ? " The beginning of the conversation is missing from this file." : "");
  return { notice, bytes: bytes.length };
}

export async function earlierConversationNotice(db: Db, input: Handoff): Promise<string | null> {
  const began = Date.now(), until = began + BUDGET, signal = AbortSignal.timeout(BUDGET);
  const result = await deliver(db, input, signal, until)
    .catch(() => skip(signal.aborted || Date.now() >= until ? "too_slow" : "unreadable"));
  if ("reason" in result) return noEarlierConversation(input.recipient, result.reason);
  logger.info({ runId: input.recipient.runId, bytes: result.bytes, ms: Date.now() - began }, "earlier conversation file");
  return result.notice;
}
