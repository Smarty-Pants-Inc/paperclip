import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import type { DurablePrpControlPlane, NativeSession } from "../../vendor/paperclip-runner/index.js";
import { continuationResultIdentityKeys } from "../execution-continuation-identity.js";

// Runner journal limit: floor((1 MiB - 4096) / 2), in encoded UTF-8 bytes.
export const NATIVE_HANDOFF_COMMAND_MAX_BYTES = 522_240;
// The journal allows 522,240 B; the largest observed box success was 515,161 B.
// Submitted 540–572 KB turns broke transport later (binding limit unconfirmed).
// Use one lower total cap, 500,000 B, as a MARGIN for either boundary, not proof
// of a transport limit or of successful provider dispatch.
export const NATIVE_TURN_COMMAND_MAX_BYTES = 500_000;
// The pre-seal queue check reserves extra room for late data. Variable
// provider fields and the complete command shell are measured separately.
export const NATIVE_HANDOFF_COMMAND_RESERVE_BYTES = 64 * 1024;
export const FIRST_TURN_QUEUED_INPUT_MAX_BYTES = 96 * 1024;
export const NATIVE_TURN_KNOWN_MAX_BYTES = NATIVE_TURN_COMMAND_MAX_BYTES
  - NATIVE_HANDOFF_COMMAND_RESERVE_BYTES;
export const NATIVE_HANDOFF_MAX_BYTES = 24_000;
export const NATIVE_WHOLE_HANDOFF_MAX_BYTES = 368_000;
export const NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND = "native_turn_prompt_exceeds_command_bound";
/** Bump when the turn command is built differently (what it carries, how often). */
export const NATIVE_TURN_BUILD_REVISION = "final-command-overflow-2";
export const NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND_MESSAGE = "The task input could not be sent, but this run has no readable explanation. Give your instance admin this run and the task title to check the agent's runtime and Paperclip versions; if you are the instance admin, check those versions directly. After the cause is fixed, send a message to continue. Saved messages and answers are kept.";
const nativePromptMeasures = ["command", "command_upper_bound", "prompt", "envelope", "handoff_note"] as const;
const nativePromptRemedies = ["edit_task_description", "edit_message", "delete_own_message", "new_followup_task", "report_defect", "check_versions"] as const;
export type Remedy = typeof nativePromptRemedies[number];
/** The known kind list lives here; title coverage is checked against it.
 * For command refusals, bytes names the measured thing through measure:
 * command = the WHOLE serialized guard command (including its conservative
 * sequence/identity shell); command_upper_bound = pre-seal command plus reserves;
 * prompt/envelope/handoff_note = that part's command-encoded bytes, NOT a turn.
 * Missing measure is supported only for older saved causes; never label those
 * bytes as a complete command. stale_copy.bytes is raw UTF-8 prompt evidence,
 * not evidence that the turn exceeds its byte limit. protected_inputs uses
 * protected_parts for the raw sum of located parts, or envelope_with_reserve
 * for the encoded envelope plus its reserved room. Readers retain unknown
 * kind/measure labels across version skew without guessing their meaning. */
type NativePromptRefusalKind = "task_description" | "newest_message" | "unread_message" | "unread_messages" | "queued_input" | "human_response" | "protected_input" | "protected_inputs" | "command" | "unmeasured_composition" | "stale_copy";
export type NativePromptRefusalCause = {
  kind: NativePromptRefusalKind | (string & {});
  bytes: number;
  /** Supported routes, not permission grants. edit_message requires an editable
   * queued message written by the reader; delete_own_message is author-only.
   * For command, edit_task_description applies only if it contains the long text;
   * report_defect applies when the task inputs are already small. A defect report
   * includes this run and the task title. new_followup_task stays short and links
   * to the saved context; it does not split the same text into more messages. */
  remedies: Array<Remedy>;
  count?: number;
  measure?: typeof nativePromptMeasures[number] | "protected_parts" | "envelope_with_reserve" | (string & {});
};
const nativePromptRefusalTitles: Record<string, string> = {
  task_description: "Task description is too large", newest_message: "Newest message is too large",
  unread_message: "Unread message is too large", unread_messages: "Unread messages are too large",
  queued_input: "Queued input is too large", human_response: "Answer is too large",
  protected_input: "Required task input is too large", protected_inputs: "Required task inputs are too large", command: "Turn is too large",
  unmeasured_composition: "Queued input cannot be measured for this turn",
  stale_copy: "Session input contains stale history",
} satisfies Record<NativePromptRefusalKind, string>;
/** Server-owned routes mirror the detail text; callers still check permissions.
 * Return fresh arrays so one cause cannot mutate another cause's routes. */
export function nativePromptRefusalRemedies(kind: NativePromptRefusalCause["kind"], measure?: NativePromptRefusalCause["measure"]): Array<Remedy> {
  const remedies = {
    task_description: ["edit_task_description", "new_followup_task"],
    newest_message: ["edit_message", "delete_own_message", "new_followup_task"],
    unread_message: ["edit_message", "delete_own_message", "new_followup_task"],
    unread_messages: ["edit_message", "delete_own_message", "new_followup_task"],
    queued_input: ["edit_message", "new_followup_task"],
    human_response: ["new_followup_task"],
    protected_input: ["new_followup_task"],
    protected_inputs: ["new_followup_task"],
    command: ["edit_task_description", "new_followup_task", "report_defect"],
    unmeasured_composition: ["report_defect"],
    stale_copy: ["report_defect"],
  } satisfies Record<NativePromptRefusalKind, readonly Remedy[]>;
  if (!Object.hasOwn(remedies, kind)) return ["check_versions"];
  if (measure && !["command", "protected_inputs", "unmeasured_composition", "stale_copy"].includes(kind)) return ["new_followup_task"];
  return [...remedies[kind as NativePromptRefusalKind]];
}
export function nativePromptRefusalTitle(cause?: NativePromptRefusalCause): string {
  return cause && Object.hasOwn(nativePromptRefusalTitles, cause.kind) ? nativePromptRefusalTitles[cause.kind]! : "Task input could not be sent";
}
export function nativePromptRefusalDetail(cause?: NativePromptRefusalCause): string {
  if (!cause) return NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND_MESSAGE;
  const followUp = "Create and assign a new short follow-up task linking to the long text or this task's saved context, rather than copying the long text into its description or messages. Send a short message there to start the work; this task stays stopped. Saved messages and answers are kept.";
  const defectReport = "This is a defect in the agent's runtime or Paperclip, not an admin setting you can repair. Report this run and the task title to the developers maintaining the agent's runtime or Paperclip. Your instance admin can pass on the report; if that is you, report it directly. After the fix is installed, send a message to continue. Saved messages and answers are kept.";
  if (!Object.hasOwn(nativePromptRefusalTitles, cause.kind)) return `This Paperclip version does not recognize the saved input-refusal reason. The saved diagnostic byte count is ${cause.bytes} bytes; its meaning is not known here. Give your instance admin this run and the task title to check the agent's runtime and Paperclip versions; if you are the instance admin, check those versions directly. After the cause is fixed, send a message to continue. Saved messages and answers are kept.`;
  if (cause.kind === "unmeasured_composition") return `Paperclip could not check the complete turn's size before taking the queued input. No queued messages or answers were consumed; they remain saved. ${defectReport}`;
  if (cause.kind === "stale_copy") return `The agent's input still includes an old copy of task history that Paperclip left out to make room. ${defectReport}`;
  const size = Math.ceil(cause.bytes / 1024);
  // Do not reinterpret a future measurement label as today's raw input bytes.
  if (cause.measure && cause.kind !== "command" && cause.kind !== "protected_inputs") return `The saved byte count (${cause.bytes} bytes) has no recognized measurement label for this input. ${followUp}`;
  if (cause.kind === "task_description") return `The task description is ${size} KB. Edit the description on the task page to shorten it to a brief request with links to the long text. Then send a message to continue. Or ${followUp.charAt(0).toLowerCase() + followUp.slice(1)}`;
  if (cause.kind === "newest_message" || cause.kind === "unread_message") return `${cause.kind === "newest_message" ? "The newest message" : "An unread message"} is ${size} KB. If you wrote it and it is still editable, edit it in the task's message queue to a short request with a link to the long text. If it is no longer editable, you can save its text elsewhere and delete your own oversized message. After either change, send a short message to continue. Otherwise, ${followUp.charAt(0).toLowerCase() + followUp.slice(1)}`;
  if (cause.kind === "queued_input") return `The queued input is ${size} KB when encoded for this turn. If it is a message you wrote and it is still editable, edit it in the task's message queue to a short request with a link to the long text, then send a short message to continue. Sending the same text as several messages can exceed the same combined limit. Otherwise, ${followUp.charAt(0).toLowerCase() + followUp.slice(1)} This refusal does not claim or consume queued messages or answers.`;
  if (cause.kind === "human_response") return `A person's answer is ${size} KB and is too large to send. The whole answer remains saved; a submitted answer cannot be edited here. ${followUp}`;
  if (cause.kind === "unread_messages") return `${cause.count ?? "Multiple"} unread messages total ${size} KB. Their combined size is too large for this turn; sending the same text as several smaller messages does not reduce it. If you wrote the messages and they are still editable, shorten them in the task's message queue to brief requests with links to the long text, then send a short message to continue. You can instead save your own oversized messages elsewhere and delete them, then send a short message to continue. Otherwise, ${followUp.charAt(0).toLowerCase() + followUp.slice(1)}`;
  if (cause.kind === "protected_input") return `Required task input is ${size} KB: task instructions other than the description, or a saved message that this turn must keep. ${followUp}`;
  if (cause.kind === "protected_inputs") {
    const measurement = cause.measure === "protected_parts" ? `The located required inputs total ${size} KB before command encoding.`
      : cause.measure === "envelope_with_reserve" ? `The encoded task envelope, including reserved room, is ${size} KB.`
      : "The required inputs exceed this turn's budget; the saved byte count has no recognized measurement label.";
    return `${measurement} ${followUp}`;
  }
  const measured: Record<string, string> = {
    command: `The serialized command measured by the guard is ${size} KB and exceeds the turn's byte budget.`,
    command_upper_bound: `The command upper bound, including reserved room, is ${size} KB and exceeds the turn's byte budget.`,
    prompt: `The encoded prompt is ${size} KB and leaves no room for history within the turn's byte budget.`,
    envelope: `The encoded envelope is ${size} KB and leaves no room for history within the turn's byte budget.`,
    handoff_note: `Even the encoded history-omission note (${size} KB) does not fit in the room left for history.`,
  };
  return `${cause.measure && Object.hasOwn(measured, cause.measure) ? measured[cause.measure] : "The turn exceeds its byte budget; the saved byte count has no recognized measurement label."} If the description contains the long text, edit the description on the task page to shorten it, then send a message to continue. Otherwise, ${followUp.charAt(0).toLowerCase() + followUp.slice(1)} If the task inputs are already small, ${defectReport.charAt(0).toLowerCase() + defectReport.slice(1)}`;
}
export function nativePromptRefusalCause(value: unknown): NativePromptRefusalCause | undefined {
  const v = record(value);
  // A newer writer may know a kind or measure this reader does not. Preserve
  // the readable evidence; only the unknown label's presentation falls back.
  return typeof v.kind === "string" && /^[^\s:\[\]]+$/.test(v.kind) && Number.isSafeInteger(v.bytes) && Number(v.bytes) >= 0
    && (v.count === undefined || Number.isSafeInteger(v.count) && Number(v.count) > 0)
    && (v.measure === undefined || typeof v.measure === "string" && /^[^\s:\[\]]+$/.test(v.measure))
    && (v.remedies === undefined || Array.isArray(v.remedies)
      && v.remedies.every(remedy => typeof remedy === "string" && /^[a-z_]+$/.test(remedy)))
    // A future route must not erase the readable kind/bytes. Do not advertise
    // an unsupported action; legacy causes keep an empty, non-inferred list.
    ? { ...v, remedies: (v.remedies as string[] | undefined ?? []).filter(remedy => nativePromptRemedies.some(known => known === remedy)) } as NativePromptRefusalCause : undefined;
}
export function nativePromptCauseFromError(error: unknown): NativePromptRefusalCause | undefined {
  const direct = nativePromptRefusalCause(record(error).promptCause);
  if (direct) return direct;
  // Read unfamiliar labels too; presentation, not parsing, owns known labels.
  const match = (error instanceof Error ? error.message : "").match(/native_prompt_cause=([^\s:\[\]]+):(\d+)(?::count=(\d+))?(?::measure=([^\s:\[\]]+))?(?::remedies=([a-z_,]*))?(?=\]|$|\s)/);
  return match ? nativePromptRefusalCause({ kind: match[1], bytes: Number(match[2]), ...(match[3] ? { count: Number(match[3]) } : {}), ...(match[4] ? { measure: match[4] } : {}), ...(match[5] === undefined ? {} : { remedies: match[5] ? match[5].split(",") : [] }) }) : undefined;
}
export type NativeInputRevision = {
  descriptionRevision: string;
  messages: Array<{ id: string; revision: string; deleted: boolean }>;
  fingerprint: string;
};
/** Source revisions, not wake kind or rendered task wrappers. No message text is saved. */
export function nativeInputRevision(issue: { title: string; description: string | null },
  messages: Array<{ id: string; authorType: string; createdByRunId?: string | null; updatedAt: string; deleted: boolean }>): NativeInputRevision {
  const revision = {
    descriptionRevision: createHash("sha256").update(JSON.stringify([issue.title, issue.description])).digest("hex"),
    messages: messages.filter(message => message.authorType === "user" && !message.createdByRunId)
      .map(message => ({ id: message.id, revision: message.updatedAt, deleted: message.deleted }))
      .sort((a, b) => a.id.localeCompare(b.id)),
  };
  // The turn builder's version is part of the fingerprint: a refusal made by an
  // older builder is not 'unchanged' input for a server whose builder changed,
  // so the next wake of any kind may try once with the new build.
  return { ...revision, fingerprint: createHash("sha256").update(JSON.stringify({ ...revision, turnBuild: NATIVE_TURN_BUILD_REVISION })).digest("hex") };
}
export class NativeTurnPromptExceedsCommandBoundError extends Error {
  readonly code = NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND;
  constructor(readonly promptCause?: NativePromptRefusalCause) {
    super(`${NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND}: ${nativePromptRefusalDetail(promptCause)}${promptCause ? ` [native_prompt_cause=${promptCause.kind}:${promptCause.bytes}${promptCause.count === undefined ? "" : `:count=${promptCause.count}`}${promptCause.measure === undefined ? "" : `:measure=${promptCause.measure}`}:remedies=${promptCause.remedies.join(",")}]` : ""}`);
  }
}

// Text is JSON-escaped in the envelope, then in command.payload.text.
export const commandTextBytes = (text: string) => Buffer.byteLength(JSON.stringify(JSON.stringify(text)), "utf8") - 6;
export const commandEnvelopeBytes = (envelope: object) => Buffer.byteLength(JSON.stringify(JSON.stringify(envelope)), "utf8") - 2;

export type NativeContinuationReadState = {
  lastRunAt: string | null;
  readCommentIds: string[];
  nativeSessionId?: string | null;
  providerSessionId?: string | null;
};
export type NativeContinuationCoverage = ExecutionContinuationEnvelope["coverage"] & {
  omitted?: Array<{ id: string; updatedAt: string }>;
  nativeSessionId?: string;
  providerSessionId?: string;
};
const record = (v: unknown): Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v) ? v as Record<string, unknown> : {};
const pickReceiptFields = (value: Record<string, unknown>, keys: readonly string[]): Record<string, unknown> =>
  Object.fromEntries(keys.filter(key => Object.hasOwn(value, key)).map(key => [key, value[key]]));
const receiptIdentity = (value: Record<string, unknown>) => pickReceiptFields(value, continuationResultIdentityKeys);
const isReceiptLocator = (value: unknown) => typeof value === "string" && value.trim().length > 0
  || typeof value === "number" && Number.isSafeInteger(value);
const hasReceiptLocator = (value: Record<string, unknown>) => [value.id, value.key, value.identifier, value.number].some(isReceiptLocator);
const hasResourceIdentity = (value: Record<string, unknown>) => hasReceiptLocator(value)
  || Object.values(value).some(child => hasReceiptLocator(record(child)));
function receiptResourceIdentity(value: unknown) {
  const resource = record(value);
  return { ...receiptIdentity(resource), ...Object.fromEntries(Object.entries(resource)
    .filter(([, child]) => hasReceiptLocator(record(child))).map(([key, child]) => [key, receiptIdentity(record(child))])) };
}

/** Project only the result of a catalog operation classified by the caller. */
export function shortenNativeReceiptResult(value: unknown, kind: "read" | "write"): unknown {
  const result = record(value);
  if (result.resultOmittedForSize === true) return value;
  const wrapper = pickReceiptFields(result, ["operationId", "ok", "status", "kind", "target"]);
  if (kind === "write") {
    const { status, data, artifact } = result;
    // Keep failed or uncertain writes and their guidance intact.
    if (result.ok !== true || (status !== undefined && !(typeof status === "number" && status >= 200 && status < 300))
      || result.outcome === "unknown" || result.error) return value;
    // Never hide missing bulk targets behind a successful-write note.
    if (Array.isArray(data) && (data.length === 0 || data.length > 20)) return value;
    const identity = receiptIdentity(result);
    const targets = Array.isArray(data) ? data.map(receiptResourceIdentity) : receiptResourceIdentity(data);
    if (Array.isArray(targets) && !targets.every(hasResourceIdentity)) return value;
    const ref = record(artifact);
    if (!hasReceiptLocator(identity) && !(Array.isArray(targets) || hasResourceIdentity(targets))
      && !isReceiptLocator(ref.artifactId) && !isReceiptLocator(ref.url)) return value;
    Object.assign(wrapper, identity);
    if (Object.keys(targets).length) wrapper.data = targets;
    if (artifact !== undefined) wrapper.artifact = artifact;
  }
  try {
    const serialized = JSON.stringify(value);
    if (serialized === undefined) return value;
    const shortened = { ...wrapper, resultOmittedForSize: true, note: kind === "write"
      ? "Result omitted for size; the write succeeded. Re-read the target by its id if needed."
      : "Result omitted for size; re-read if needed.",
      resultSha256: `sha256:${createHash("sha256").update(serialized).digest("hex")}` };
    return commandTextBytes(JSON.stringify(shortened)) < commandTextBytes(serialized) ? shortened : value;
  } catch {
    return value;
  }
}

function nativeTurnCommandBytes(type: string, payload: Record<string, unknown>, commandId?: string): number {
  const command = { schema: "paperclip.prp.command.v1", commandId: commandId ?? "x".repeat(160),
    controllerSeq: Number.MAX_SAFE_INTEGER, type, issuedAt: new Date().toISOString(), payload, status: "pending", result: null };
  return Buffer.byteLength(JSON.stringify(command), "utf8");
}
function nativeTurnCommandRefusal(bytes: number, cause?: NativePromptRefusalCause): NativeTurnPromptExceedsCommandBoundError | undefined {
  if (bytes <= NATIVE_TURN_COMMAND_MAX_BYTES) return undefined;
  return new NativeTurnPromptExceedsCommandBoundError(cause ?? { kind: "command", bytes, measure: "command", remedies: nativePromptRefusalRemedies("command") });
}
export function assertNativeTurnCommandBound(type: string, payload: Record<string, unknown>, commandId?: string, cause?: NativePromptRefusalCause): void {
  const refusal = nativeTurnCommandRefusal(nativeTurnCommandBytes(type, payload, commandId), cause);
  if (refusal) throw refusal;
}
// Stock nativeTaskConstraints: six entries, encoded bytes 55/63/609/405/629/275
// plus array/property punctuation = 2,084 journal bytes; ceil(2,084 * 1.10).
// Conversation stock is smaller (1,983). Dynamic paths/answer references and
// custom backends are measured separately, never assumed to fit this constant.
export const NATIVE_STOCK_CONSTRAINT_ALLOWANCE_BYTES = 2_293;
export type NativeQueuedTurnAdditions = {
  attachmentPrompt?: string; handoff?: string; constraints?: readonly string[];
  workingDirectory?: string | null;
  /** Resolved stock descriptor paths, or conservative longest-path alternatives. */
  skillInputs?: readonly { type: "skill"; name: string; path: string }[];
  skillInvocation?: boolean;
  effort?: string;
  /** Unknown composition has no finite pre-seal proof; only a positively
   * installed final command guard can admit whole queued input without it. */
  unmeasuredPayload?: boolean;
};
/** Capability check for the stock composition contract, not turn admission. */
export function nativeQueuedTurnCompositionMeasured(provider: string, schema: string, additions?: NativeQueuedTurnAdditions): boolean {
  return Boolean(additions && !additions.unmeasuredPayload
    && ["pi_rpc", "codex", "opencode", "acpx"].includes(provider)
    && ["paperclip.native-execution-input.v5", "paperclip.native-execution-input.v7", "paperclip.native-execution-input.v9", "paperclip.native-execution-input.v10"].includes(schema));
}
const turnBudgetSnapshots = new WeakMap<object, { workingDirectory?: string | null }>();
/** Observe the snapshot already read by Runner, including a cached session
 * rebound to a new backend. One wrapper per session; no extra I/O or stacking.
 * Register note: this wraps session.snapshot on the NativeSession INSTANCE,
 * not its prototype or Runner source, and observes Runner's existing reads.
 */
export function observeNativeTurnBudgetSession(session: Pick<NativeSession, "snapshot">): Readonly<{ workingDirectory?: string | null }> {
  const prior = turnBudgetSnapshots.get(session);
  if (prior) return prior;
  const observation: { workingDirectory?: string | null } = {};
  const snapshot = session.snapshot.bind(session);
  session.snapshot = async (...args) => {
    const value = await snapshot(...args);
    observation.workingDirectory = value.workingDirectory ?? null;
    return value;
  };
  turnBudgetSnapshots.set(session, observation);
  return observation;
}
/** Server-only upper bound, in the journal's JSON-escaped UTF-8 bytes.
 * Runner appends attachment reference text and whole queued text with two
 * newlines, and prepends handoff text with the same joiner. File contents are
 * not in that prompt: each staged descriptor already contains its byteSize.
 * A continuation may omit constraints/handoff; counting them is conservative.
 * No Runner preview callback, protocol change, or provider I/O is required.
 */
export function nativeQueuedTurnUpperBound(envelope: object, queuedInput: string | null, additions: NativeQueuedTurnAdditions = {}): number {
  if (additions.unmeasuredPayload) return Number.POSITIVE_INFINITY;
  const selectedSkills = record(envelope).requestedSkills;
  const requested = Array.isArray(selectedSkills) ? selectedSkills.filter((name): name is string => typeof name === "string") : [];
  // A cached Codex session retains its earlier skillInputs across attachRun;
  // a full (non-continuation) turn can invoke them even if today's description
  // selects none. The warm compatibility digest fences the assigned context,
  // not the task description: cover ALL available descriptor alternatives.
  const invokesSkills = additions.skillInvocation !== false && record(envelope).schema !== "paperclip.native-continuation.v1";
  const validSkillName = (name: string) => /^[a-zA-Z0-9_-]+$/.test(name);
  if (invokesSkills && (requested.length > 64 || new Set(requested).size !== requested.length || requested.some(name => !validSkillName(name)))) return Number.POSITIVE_INFINITY;
  // Assigned availability may exceed 64; counting its whole superset remains
  // conservative for any legal <=64 selection retained by the driver.
  const names = invokesSkills ? [...new Set([...requested, ...(additions.skillInputs?.map(skill => skill.name).filter(validSkillName) ?? [])])] : [];
  const skills = names.map(name => additions.skillInputs?.find(skill => skill.name === name));
  // A skill's mapped provider path is variable, not fixed slack. Missing
  // metadata fails closed instead of consuming a pretend 64 KiB allowance.
  if (skills.some(skill => !skill)) return Number.POSITIVE_INFINITY;
  const skillPrefix = names.length ? `${names.map(name => `$${name}`).join(" ")}\n\n` : "";
  const constraints = additions.constraints;
  const constraintBytes = constraints?.length
    ? commandEnvelopeBytes({ constraints }) - commandEnvelopeBytes({}) + 1 : 0;
  const supplements = [additions.handoff, additions.attachmentPrompt].filter((text): text is string => Boolean(text));
  const known = commandEnvelopeBytes(envelope)
    + (additions.workingDirectory ? commandTextBytes(additions.workingDirectory) : 0);
  const constraintAllowance = NATIVE_STOCK_CONSTRAINT_ALLOWANCE_BYTES + Math.max(0, constraintBytes - 2_084);
  const withoutQueued = known + constraintAllowance
    + supplements.reduce((bytes, text) => bytes + commandTextBytes(`\n\n${text}`), 0);
  // Every stock facade (Pi/Codex/OpenCode/ACPX) uses runnerd's turn.start
  // builder. These are ALL non-compaction fields at that boundary. Optional
  // bounded booleans/enums are counted at their largest encoding; variable
  // effort and resolved skill paths are measured, never funded by the reserve.
  const shell = { schema: "paperclip.prp.command.v1", commandId: "x".repeat(160), controllerSeq: Number.MAX_SAFE_INTEGER,
    type: "turn.start", issuedAt: new Date().toISOString(), payload: { text: skillPrefix,
      turnId: `turn_lab_${"x".repeat(32)}`, providerStartedTurns: true, performance: true, reasoningMode: "disabled",
      ...(additions.effort === undefined ? {} : { effort: additions.effort }), ...(skills.length ? { skills } : {}),
    }, status: "pending", result: null };
  const shellBytes = Buffer.byteLength(JSON.stringify(shell), "utf8");
  // Keep the allocation only as extra room. Measured driver fields and the
  // complete shell are NON-SPENDABLE even when late attachments exhaust it.
  // This queued-input calculation retains its 96 KiB allocation, including
  // the no-queued baseline used to classify a queued-input refusal. Prepare
  // and handoff do not know the later claim's candidates and reserve no such room.
  const reserve = Math.max(0, NATIVE_HANDOFF_COMMAND_RESERVE_BYTES - Math.max(0, withoutQueued + shellBytes
    - (NATIVE_TURN_KNOWN_MAX_BYTES - FIRST_TURN_QUEUED_INPUT_MAX_BYTES)));
  return shellBytes + withoutQueued + reserve + (queuedInput ? commandTextBytes(`\n\n${queuedInput}`) : 0);
}
/** Called inside the queued-input transaction, before any receipt is written.
 * False declines the claim, not the turn. With no queued input there is nothing
 * to pre-seal. Guarded backends measure the actual command before queueing;
 * callers must not infer that guarantee for an unknown backend.
 */
export function assertNativeQueuedTurnBound(envelope: object, queuedInput: string | null, additions?: NativeQueuedTurnAdditions): void | false {
  if (queuedInput === null) return;
  const bytes = nativeQueuedTurnUpperBound(envelope, queuedInput, additions);
  if (!Number.isFinite(bytes)) return false;
  if (bytes > NATIVE_TURN_COMMAND_MAX_BYTES) {
    const queuedAlone = queuedInput && nativeQueuedTurnUpperBound(envelope, null, additions) <= NATIVE_TURN_COMMAND_MAX_BYTES;
    throw new NativeTurnPromptExceedsCommandBoundError(queuedAlone
      ? { kind: "queued_input", bytes: commandTextBytes(queuedInput!), remedies: nativePromptRefusalRemedies("queued_input") }
      : { kind: "command", bytes, measure: "command_upper_bound", remedies: nativePromptRefusalRemedies("command") });
  }
}
type NativeTurnOverflowReducer = (
  payload: Record<string, unknown>,
  fits: (candidate: Record<string, unknown>) => boolean,
  overflowBytes: number,
) => Record<string, unknown> | undefined;
const nativeTurnOverflow = new AsyncLocalStorage<{ runId: string; ready: () => boolean; reduce?: NativeTurnOverflowReducer }>();

/** Allow one optional reduction after the ordinary turn's input has been assembled. */
export function withNativeTurnOverflow<T>(runId: string, ready: () => boolean, reduce: NativeTurnOverflowReducer, run: () => T): T {
  return nativeTurnOverflow.run({ runId, ready, reduce }, run);
}

const guarded = new WeakSet<DurablePrpControlPlane>();
/** Existing server authority-registration seam; no new Runner protocol/hook.
 * Measure the FINAL payload, including skill prefixes/descriptors and every late
 * prompt addition, before DurablePrpControlPlane can persist or dispatch it.
 */
export function guardNativeTurnCommands(authority: DurablePrpControlPlane): void {
  if (guarded.has(authority)) return;
  const queue = authority.queueCommand.bind(authority);
  authority.queueCommand = (type, payload = {}, commandId, deliverImmediately) => {
    // Every PRP command can carry text or nested instructions/tool payloads.
    // Guard the complete serialized shell, not a hand-maintained command list.
    const bytes = nativeTurnCommandBytes(type, payload, commandId);
    const scope = type === "turn.start" ? nativeTurnOverflow.getStore() : undefined;
    let reduce: NativeTurnOverflowReducer | undefined;
    // Match the current published authority, not the staged attachment target.
    // A startup or recovery command cannot consume the ordinary turn's scope.
    if (scope?.reduce && authority.store?.state?.identity?.runId === scope.runId && scope.ready()) {
      reduce = scope.reduce;
      scope.reduce = undefined;
    }
    const refusal = nativeTurnCommandRefusal(bytes);
    if (refusal) {
      if (!reduce) throw refusal;
      const fits = (candidate: Record<string, unknown>) => nativeTurnCommandBytes(type, candidate, commandId) <= NATIVE_TURN_COMMAND_MAX_BYTES;
      const candidate = reduce(payload, fits, bytes - NATIVE_TURN_COMMAND_MAX_BYTES);
      if (!candidate || !fits(candidate)) throw refusal;
      payload = candidate;
    }
    return queue(type, payload, commandId, deliverImmediately);
  };
  guarded.add(authority);
}
