export const NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND = "native_turn_prompt_exceeds_command_bound";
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
export class NativeTurnPromptExceedsCommandBoundError extends Error {
  readonly code = NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND;
  constructor(readonly promptCause?: NativePromptRefusalCause) {
    super(`${NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND}: ${nativePromptRefusalDetail(promptCause)}${promptCause ? ` [native_prompt_cause=${promptCause.kind}:${promptCause.bytes}${promptCause.count === undefined ? "" : `:count=${promptCause.count}`}${promptCause.measure === undefined ? "" : `:measure=${promptCause.measure}`}:remedies=${promptCause.remedies.join(",")}]` : ""}`);
  }
}

export type NativeContinuationReadState = {
  lastRunAt: string | null;
  readCommentIds: string[];
  nativeSessionId?: string | null;
  providerSessionId?: string | null;
};
const record = (v: unknown): Record<string, unknown> => v !== null && typeof v === "object" && !Array.isArray(v) ? v as Record<string, unknown> : {};
export function nativeContinuationReadState(value: unknown, target?: {
  nativeSessionId: string | null; providerSessionId: string | null;
} | null): NativeContinuationReadState {
  const state = record(value);
  const nativeSessionId = typeof state.nativeSessionId === "string" ? state.nativeSessionId : null;
  const providerSessionId = typeof state.providerSessionId === "string" ? state.providerSessionId : null;
  // null is an explicitly fresh generation. Missing/legacy provenance never
  // authorizes cuts in a selected session; parsing alone preserves old state.
  const sameGeneration = target === undefined || !!(target && nativeSessionId && providerSessionId
    && nativeSessionId === target.nativeSessionId && providerSessionId === target.providerSessionId);
  return { lastRunAt: typeof state.lastRunAt === "string" ? state.lastRunAt : null,
    nativeSessionId, providerSessionId,
    readCommentIds: sameGeneration && Array.isArray(state.readCommentIds)
      ? state.readCommentIds.filter((id): id is string => typeof id === "string") : [] };
}
