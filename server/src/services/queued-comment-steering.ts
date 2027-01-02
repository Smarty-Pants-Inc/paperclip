import { and, asc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { providerInputRedactor } from "./provider-input-redaction.js";
import { queuedFileLines, queuedMessageFiles, readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { queuedCommentIdsFromRunContext } from "./issue-queued-comment-queue.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { chatMessagesForSteer, rememberChatMessages } from "./chat-messages-between-turns.fork.js";
import { sentBeforeAndForgotten } from "./open-steering-acceptance.fork.js";
import { placedByCaller, reconcileSteeredIdentity, storedSteeringAcknowledgement, type RunIdentityContext } from "./run-identity.js";
import {
  getNativeSessionSteeringState,
  NativeSessionSteeringError,
  steeringUnderWay,
  steerNativeSession,
} from "./native-runtime/native-session-executor.js";
import { peerIpcConfigured, sendToPeer, type PeerIpcService } from "./peer-ipc.js";

const PEER_RUN_CONTROL_TOPIC = "run-control";
const PEER_STEER_PROBE_TIMEOUT_MS = 500;

type PeerSteerDeliveryResult = {
  delivered?: boolean;
  steeredTurnId?: string;
  steeringDisposition?: "available" | "unsupported" | "temporarily_unavailable";
  ignoredReason?: string;
};

export function steeringDeliveryIsUncertain(error: unknown, attempted: boolean): boolean {
  return attempted && (!(error instanceof NativeSessionSteeringError) || error.code === "steering_timeout");
}

function readNonEmptyBootId(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

async function resolveRemoteSteeringOwnerBootId(
  executor: Pick<Db, "select">,
  companyId: string,
  runId: string,
  localBootId: string,
): Promise<{ status: string; ownerBootId: string } | null> {
  const [run] = await executor
    .select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      status: heartbeatRuns.status,
      runtimeMode: heartbeatRuns.runtimeMode,
      controllerBootId: heartbeatRuns.controllerBootId,
      controllerProcess: heartbeatRuns.controllerProcess,
    })
    .from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)))
    .limit(1);

  if (!run) return null;

  let ownerBootId = readNonEmptyBootId(run.controllerBootId);
  if (!ownerBootId && run.controllerProcess && typeof run.controllerProcess === "object") {
    ownerBootId = readNonEmptyBootId((run.controllerProcess as Record<string, unknown>).bootId);
  }
  if (!ownerBootId && run.runtimeMode === "native") {
    const [coordinator] = await executor
      .select({ controllerBootId: nativeRunFinalizations.controllerBootId })
      .from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)))
      .limit(1);
    ownerBootId = readNonEmptyBootId(coordinator?.controllerBootId);
  }

  if (!ownerBootId || ownerBootId === localBootId) return null;
  return { status: run.status, ownerBootId };
}

/**
 * Maps peer steering failures to `NativeSessionSteeringError` while preserving
 * delivery uncertainty: only definite pre-delivery / local-unattached outcomes
 * map to `steering_temporarily_unavailable`. Transport failures after a request
 * may have reached the peer (`network_error`, `http_error`, `timeout`) remain
 * uncertain (`steering_timeout`) so callers preserve the pending identity until
 * the saved acknowledgement settles it.
 */
function toPeerSteeringError(
  reason: string | undefined,
  httpMeta?: { status?: number; errorCode?: string },
): NativeSessionSteeringError {
  if (reason === "http_error") {
    const status = httpMeta?.status;
    // Definite pre-handler rejections (4xx such as 401/404/413/429 nonce_cache_full,
    // or 503 peer_ipc_unconfigured) never invoked the steering handler, so callers
    // can safely release the reserved identity instead of stranding steering.
    const definitePreHandlerRejection =
      (typeof status === "number" && status >= 400 && status < 500) ||
      (status === 503 && httpMeta?.errorCode === "peer_ipc_unconfigured");
    if (definitePreHandlerRejection) {
      return new NativeSessionSteeringError("steering_temporarily_unavailable", "The owning peer rejected the steering request before delivery.");
    }
    return new NativeSessionSteeringError("steering_timeout", "Steering delivery to the owning peer had an uncertain outcome.");
  }
  switch (reason) {
    case "steering_unsupported":
      return new NativeSessionSteeringError("steering_unsupported", "This provider does not support same-turn steering.");
    case "steering_stale_turn":
    case "run_not_running":
      return new NativeSessionSteeringError("steering_stale_turn", "The target turn is no longer active.");
    case "steering_rejected":
      return new NativeSessionSteeringError("steering_rejected", "The provider rejected the steering message.");
    case "peer_not_found":
    case "missing_secret":
    case "invalid_internal_url":
    case "self":
    case "payload_too_large":
    case "invalid_topic":
    case "steering_temporarily_unavailable":
      return new NativeSessionSteeringError("steering_temporarily_unavailable", "The active native session is not attached.");
    case "steering_timeout":
    case "timeout":
    case "network_error":
    default:
      return new NativeSessionSteeringError("steering_timeout", "Steering delivery to the owning peer had an uncertain outcome.");
  }
}

export async function getSteerableSessionDisposition(
  db: Db,
  input: {
    executor?: Pick<Db, "select">;
    companyId: string;
    runId: string;
    peerIpc?: PeerIpcService;
    localBootId?: string;
  },
): Promise<"available" | "unsupported" | "temporarily_unavailable"> {
  const local = await getNativeSessionSteeringState(input.runId)
    .then((state) => state.disposition)
    .catch(() => "temporarily_unavailable" as const);
  if (local !== "temporarily_unavailable") return local;

  const peerEnabled = input.peerIpc ? input.peerIpc.isConfigured() : peerIpcConfigured();
  if (!peerEnabled) return local;

  const localBootId = input.localBootId ?? input.peerIpc?.localBootId ?? currentControllerBootId();
  const remoteOwner = await resolveRemoteSteeringOwnerBootId(
    input.executor ?? db,
    input.companyId,
    input.runId,
    localBootId,
  ).catch(() => null);
  if (!remoteOwner || remoteOwner.status !== "running") return local;

  const send = input.peerIpc
    ? input.peerIpc.sendToPeer.bind(input.peerIpc)
    : sendToPeer;
  const probe = await send<PeerSteerDeliveryResult>(
    db,
    remoteOwner.ownerBootId,
    PEER_RUN_CONTROL_TOPIC,
    { action: "steer-probe", runId: input.runId, companyId: input.companyId },
    { timeoutMs: PEER_STEER_PROBE_TIMEOUT_MS },
  );
  if (!probe.ok) return local;
  const disposition = probe.result?.steeringDisposition;
  if (disposition === "available" || disposition === "unsupported" || disposition === "temporarily_unavailable") {
    return disposition;
  }
  return local;
}

/**
 * A chat message steered into a run's first turn joins a turn that was opened by earlier message(s) the run has not
 * replied to yet. The run's one reply is credited to what it received, and the chat then looks only at the newest
 * message, so a reply that answered only the steered one would leave the opening unanswered.
 * This note, appended to the steered text at the last hop, says that the opening is unanswered and asks for both
 * answers. It never copies the opening's text: the model already holds it, and a stored comment is not masked the
 * way the wake's own copy is. It is null for a task, for a run that already replied (its reply answered the
 * opening), and when nothing opened the turn.
 */
export async function steeredOpeningNote(executor: Pick<Db, "select">, input: {
  companyId: string; runId: string; messageId: string;
}): Promise<string | null> {
  return (await steeredOpeningInstruction(executor, input))?.text ?? null;
}

export async function steeredOpeningInstruction(executor: Pick<Db, "select">, input: {
  companyId: string; runId: string; messageId: string;
}) {
  const [run] = await executor.select({ context: heartbeatRuns.contextSnapshot, driverKind: heartbeatRuns.driverKind }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).catch(keepQueued);
  const context = (run?.context ?? {}) as Record<string, unknown>;
  const issueId = typeof context.issueId === "string" ? context.issueId : typeof context.taskId === "string" ? context.taskId : null;
  if (!issueId) return null;
  const opening = [...new Set([
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []), context.wakeCommentId,
    ...(readFirstTurnQueuedInputReceipt({ id: input.runId, contextSnapshot: context })?.commentIds ?? []),
  ].filter((id): id is string => typeof id === "string" && id.length > 0 && id !== input.messageId))];
  // A report's turn: until it has replied, the finished task is as unanswered as an opening message.
  const report = context.wakeReason === "chat_task_completed" &&
    Array.isArray(context.chatCompletionDeliveryIds) && context.chatCompletionDeliveryIds.length > 0;
  if (!opening.length && !report) return null;
  // A failed read means no note for an opening of one message. Behind several, the message stays queued.
  const unread = (error: unknown): never => {
    if (opening.length > 1) keepQueued();
    throw error;
  };
  const [issue] = await executor.select({ conversationAgentId: issues.conversationAgentId })
    .from(issues).where(and(eq(issues.id, issueId), eq(issues.companyId, input.companyId))).catch(unread);
  if (!issue?.conversationAgentId) return null;
  const [replied] = await executor.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issueId), isNull(issueComments.deletedAt),
    eq(issueComments.authorAgentId, issue.conversationAgentId),
    or(eq(issueComments.createdByRunId, input.runId), eq(issueComments.derivedCreatedByRunId, input.runId)),
    sql`btrim(${issueComments.body}) <> ''`,
    // A progress note (the report_progress receipt names it) is a status line, not a reply to the opening.
    sql`not exists (select 1 from ${heartbeatRuns} progress_run
      cross join lateral jsonb_each(case when jsonb_typeof(progress_run.result_json->'semanticToolReceipts') = 'object'
        then progress_run.result_json->'semanticToolReceipts' else '{}'::jsonb end) receipt
      where progress_run.id = ${input.runId} and progress_run.company_id = ${input.companyId}
        and receipt.value->>'operationId' = 'report_progress' and receipt.value#>>'{result,commentId}' = ${issueComments.id}::text)`)).limit(1).catch(unread);
  if (replied) return null;
  const earlier = opening.length ? await executor.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, opening),
    isNull(issueComments.deletedAt), isNull(issueComments.authorAgentId))).catch(unread) : [];
  if (!earlier.length && !report) return null;
  const many = earlier.length > 1;
  return {
    // The agent can have written its answer in this very turn, before anything of it is saved. Whether it has, only the agent knows.
    text: (earlier.length ? `\n\n[Paperclip note, not from the person: ${many ? `${earlier.length} earlier messages that opened this turn` : "an earlier message that opened this turn"} had no saved reply when this one was handed over. If you have already answered ${many ? "them" : "it"} in this turn, don't repeat that; if you haven't, answer ${many ? "them" : "it"} too.]` : "") +
      (report ? "\n\n[Paperclip note, not from the person: this turn reports finished delegated work, and the person hasn't got that report yet. Give them both: the report with its task link, and your answer to the message above. If you already wrote the report in this turn, don't write it again.]" : ""),
    // Names the opening this message is answered with: a sole opening by its own id, several by severalMessageOpening.
    combinedOpeningId: opening.length === 1 ? earlier[0]?.id : !opening.length ? undefined : (await severalMessageOpening(executor, {
      id: input.runId, companyId: input.companyId, driverKind: run!.driverKind, contextSnapshot: context }).catch(unread))?.name ?? undefined,
  };
}

/**
 * The one rule for a later message and a turn that several messages opened; null for an opening of at most one. One reply
 * can be shown to cover them all only when the run's wake message is one of them (its name stands for them all), every
 * carried message is one of them, every one that still stands is the person's and none was saved after the wake message
 * (the chat would count it as still waiting), and the session's replies list what they answer (only the Pi driver writes
 * that list). Otherwise the name is null and the later message waits for the next turn.
 */
export async function severalMessageOpening(executor: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "driverKind" | "contextSnapshot">): Promise<{ name: string | null } | null> {
  const context = run.contextSnapshot ?? {};
  const opening = [...new Set([...queuedCommentIdsFromRunContext(context),
    ...(readFirstTurnQueuedInputReceipt({ id: run.id, contextSnapshot: context })?.commentIds ?? [])])];
  if (opening.length < 2) return null;
  const name = context.wakeCommentId;
  if (run.driverKind !== "pi_rpc" || typeof name !== "string" || !opening.includes(name) ||
      queuedCommentIdsFromRunContext({ wakeCommentIds: context.carriedQuestionCommentIds }).some(id => !opening.includes(id))) {
    return { name: null };
  }
  // In saved order, as settleConversationTurn compares them.
  const saved = await executor.select({ id: issueComments.id, authorAgentId: issueComments.authorAgentId,
    authorType: issueComments.authorType, deletedAt: issueComments.deletedAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, run.companyId), inArray(issueComments.id, opening)))
    .orderBy(asc(issueComments.createdAt), asc(issueComments.id));
  const wake = saved.findIndex(comment => comment.id === name);
  return { name: wake >= 0 && saved.every((comment, at) => comment.deletedAt ||
    at <= wake && !comment.authorAgentId && (comment.authorType ?? "user") === "user") ? name : null };
}

function keepQueued(): never {
  throw new NativeSessionSteeringError("steering_temporarily_unavailable",
    "Your message stays queued for this turn's next chance or the next turn.");
}

/** For the callers of steeredOpeningInstruction: a failed read means no note, unless the message must stay queued. */
export function noOpeningNote(error: unknown) {
  if (error instanceof NativeSessionSteeringError) throw error;
  return null;
}

/** Steering is text only: one line per file says how the agent copies it. Keep the wake for the normal file handoff when it can't, or if either registry cannot be read. */
async function steerableCopy(executor: Pick<Db, "select">, input: {
  companyId: string; runId: string; messageId: string; message: string;
}): Promise<string> {
  try {
    const files = (await queuedMessageFiles(executor, { ...input, commentIds: [input.messageId] })).get(input.messageId);
    if (files === null) {
      throw new NativeSessionSteeringError("steering_unsupported", "This message's files are sent with the next turn, not into this one.");
    }
    // Use the caller's transaction for every read, including the issue and live run registries.
    const mask = await providerInputRedactor(executor as Db, { companyId: input.companyId, runId: input.runId });
    const copy = mask({ body: input.message, files });
    return [copy.body, ...queuedFileLines(copy.files)].join("\n\n");
  } catch (error) {
    if (error instanceof NativeSessionSteeringError) throw error;
    keepQueued();
  }
}

export async function deliverSteeredMessage(db: Db, input: {
  executor?: Pick<Db, "select">;
  companyId: string;
  runId: string;
  messageId: string;
  message: string;
  identity: RunIdentityContext | null;
  expectedTurnId?: string;
  onAcknowledged?: () => Promise<void>;
  peerIpc?: PeerIpcService;
  localBootId?: string;
  openingInstruction?: Awaited<ReturnType<typeof steeredOpeningInstruction>>;
}): Promise<{ turnId: string; combinedOpeningId?: string; afterEventSeq?: number }> {
  const existing = await storedSteeringAcknowledgement(input.executor ?? db, input.identity ?? {
    companyId: input.companyId, runId: input.runId, messageId: input.messageId,
  }, input.expectedTurnId);
  if (existing) return existing;
  // Fork: nobody can say what became of an earlier send, so this one's outcome is as open. Asking again changes nothing.
  if (input.identity && !placedByCaller(input.identity) && !steeringUnderWay(input.runId, input.messageId) && await sentBeforeAndForgotten(db, input.identity)) {
    throw Object.assign(new NativeSessionSteeringError("steering_timeout", "Your message can be in this turn already. It stays queued for the next one."), { final: true });
  }

  // Only the delivered copy changes. The stored comment, digests and receipts keep the person's words.
  const copy = await steerableCopy(input.executor ?? db, input);
  const note = input.openingInstruction === undefined
    ? await steeredOpeningInstruction(input.executor ?? db, input).catch(noOpeningNote) : input.openingInstruction;
  // Ours: what others wrote in the chat since the turn was opened. The person's message may answer it.
  const others = await chatMessagesForSteer(input.executor ?? db, input).catch(() => null);
  const message = copy + (note?.text ?? "") + (others?.text ?? "");
  const attribution = note?.combinedOpeningId ? { combinedOpeningId: note.combinedOpeningId } : {};
  // Not awaited: the caller can hold this run's row until it has our answer. Without the record the next turn is told once more.
  const delivered = () => { if (others) void rememberChatMessages(db, { companyId: input.companyId, runId: input.runId, ids: others.ids }).catch(() => undefined); };

  const onAcknowledged = input.onAcknowledged ?? (input.identity ? () => reconcileSteeredIdentity(db, input.identity!) : undefined);
  try {
    const result = await steerNativeSession({
      runId: input.runId,
      correlationId: input.messageId,
      message,
      expectedTurnId: input.expectedTurnId,
      onAcknowledged,
    });
    delivered();
    return { ...result, ...attribution };
  } catch (error) {
    const peerEnabled = input.peerIpc ? input.peerIpc.isConfigured() : peerIpcConfigured();
    if (
      !(error instanceof NativeSessionSteeringError) ||
      error.code !== "steering_temporarily_unavailable" ||
      !peerEnabled
    ) {
      throw error;
    }

    const localBootId = input.localBootId ?? input.peerIpc?.localBootId ?? currentControllerBootId();
    const remoteOwner = await resolveRemoteSteeringOwnerBootId(
      input.executor ?? db,
      input.companyId,
      input.runId,
      localBootId,
    );
    if (!remoteOwner) {
      throw error;
    }
    if (remoteOwner.status !== "running") {
      throw toPeerSteeringError("run_not_running");
    }

    const send = input.peerIpc
      ? input.peerIpc.sendToPeer.bind(input.peerIpc)
      : sendToPeer;
    const sent = await send<PeerSteerDeliveryResult>(
      db,
      remoteOwner.ownerBootId,
      PEER_RUN_CONTROL_TOPIC,
      {
        action: "steer",
        runId: input.runId,
        companyId: input.companyId,
        messageId: input.messageId,
        message,
      },
    );
    if (!sent.ok) {
      throw toPeerSteeringError(sent.reason, { status: sent.status, errorCode: sent.errorCode });
    }
    if (sent.result?.delivered && sent.result.steeredTurnId) {
      if (onAcknowledged) void Promise.resolve().then(onAcknowledged).catch(() => undefined);
      delivered();
      return { turnId: sent.result.steeredTurnId, ...attribution };
    }
    throw toPeerSteeringError(sent.result?.ignoredReason);
  }
}
