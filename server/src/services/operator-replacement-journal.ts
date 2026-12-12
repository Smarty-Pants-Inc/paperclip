import type { DurablePrpCheckpoint } from "../vendor/paperclip-runner/index.js";
import type { OperatorReplacement } from "./operator-replacement.js";

/**
 * Pure proof that a replacement run's durable controller record (R1) holds
 * only recovery traffic, for live precommit and for failed-run settlement
 * alike.
 *
 * A cold launch rotates the controller authority epoch, so R1's journal starts
 * fresh: the source run's (R0's) records are not a prefix of it, and its
 * command and event sequences restart. R1 is therefore validated on its own,
 * never compared sequence-to-sequence with R0.
 *
 * - R1: its own run (the move's run), the move's session, runner and logical
 *   environment lease; no compaction; cursor counts equal the records present;
 *   every record's sequence equals its key; EVERY command and EVERY event is
 *   recovery-only (prepare/attach, the session open that resumes this session,
 *   read-only snapshot and goal reads, stop/drain; harness and runner process
 *   events and `session.resumed`, never `session.started`).
 * - R0 is a reference only: its own run, the move's session and runner, and
 *   its own DB cursor equal to the move's pinned source cursor.
 *
 * The controller writes every command to this record before sending it, so a
 * turn that could have reached a runner always appears here as a command.
 * Commands (`command:<controllerSeq>`) and events (`event:<sourceSeq>`) are
 * separate sequence spaces and are never compared with each other.
 */

export type ReplacementJournalVerdict = { ok: true } | { ok: false; reason: string };

const RECOVERY_COMMAND_TYPES: ReadonlySet<string> = new Set([
  "run.prepare", "run.attach", "session.open", "session.snapshot", "session.goal.get",
  "runner.drain", "runner.suspend", "runner.shutdown", "session.close",
]);

const RECOVERY_EVENT_TYPES: ReadonlySet<string> = new Set([
  "harness.starting", "harness.ready", "harness.diagnostic",
  "session.resumed", "session.updated", "session.capabilities.updated", "session.goal.snapshot",
  "runner.connected", "runner.disconnected", "runner.reconnected", "runner.diagnostic", "runner.backpressure",
]);

const CHECKPOINT_SCHEMA = "paperclip.runner.controller-checkpoint.v2";

type Entry = { key: string; seq: number; raw: string; value: Record<string, unknown> };
type Journal = {
  runId: string;
  identityRunId: unknown;
  environmentLeaseId: unknown;
  sessionId: string;
  runnerInstanceId: string;
  compactedThrough: unknown;
  ack: number;
  commands: Entry[];
  events: Entry[];
};

function object(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
}

function parse(raw: string | undefined): Record<string, unknown> | null {
  if (raw === undefined) return null;
  try { return object(JSON.parse(raw)); } catch { return null; }
}

/** Decode once; null for any record this proof cannot read exactly. */
export function readReplacementJournal(checkpoint: DurablePrpCheckpoint): Journal | string {
  const header = parse(checkpoint.records.get("header"));
  const cursor = parse(checkpoint.records.get("cursor"));
  const state = object(header?.state);
  const identity = object(state?.identity);
  if (header?.schema !== CHECKPOINT_SCHEMA || !state || !cursor || !identity) return "checkpoint_unreadable";
  const ack = cursor.ackedSourceSeq;
  if (typeof ack !== "number" || !Number.isSafeInteger(ack) || ack < 0) return "cursor_invalid";
  const entries = (prefix: "command:" | "event:") => {
    const list: Entry[] = [];
    for (const [key, raw] of checkpoint.records) {
      if (!key.startsWith(prefix)) continue;
      const seq = Number(key.slice(prefix.length));
      const value = parse(raw);
      if (!/^\d+$/.test(key.slice(prefix.length)) || !Number.isSafeInteger(seq) || !value) return null;
      list.push({ key, seq, raw, value });
    }
    return list.sort((a, b) => a.seq - b.seq);
  };
  const commands = entries("command:"), events = entries("event:");
  if (!commands || !events) return "record_unreadable";
  if (cursor.commandCount !== commands.length || cursor.eventCount !== events.length) return "cursor_count_mismatch";
  for (const command of commands) if (command.value.controllerSeq !== command.seq) return "command_sequence_mismatch";
  for (const event of events) if (event.value.sourceSeq !== event.seq) return "event_sequence_mismatch";
  return {
    runId: checkpoint.runId,
    identityRunId: identity.runId,
    environmentLeaseId: identity.environmentLeaseId,
    sessionId: checkpoint.recoveryEvidence.normalizedSessionId,
    runnerInstanceId: checkpoint.recoveryEvidence.runnerInstanceId,
    compactedThrough: state.compactedThroughControllerSeq ?? null,
    ack, commands, events,
  };
}

function resumedOtherSession(event: Record<string, unknown>, providerSessionId: string) {
  const payload = object(event.payload) ?? {};
  const named = payload.providerSessionId ?? object(payload.session)?.providerSessionId;
  return named !== undefined && named !== providerSessionId;
}

export function validateReplacementJournal(move: OperatorReplacement, checkpoint: DurablePrpCheckpoint,
  source: DurablePrpCheckpoint): ReplacementJournalVerdict {
  const refuse = (reason: string): ReplacementJournalVerdict => ({ ok: false, reason });
  if (!move.runId || move.sourceAck === undefined) return refuse("move_unclaimed");
  const r1 = readReplacementJournal(checkpoint);
  const r0 = readReplacementJournal(source);
  if (typeof r1 === "string") return refuse(`replacement_${r1}`);
  if (typeof r0 === "string") return refuse(`source_${r0}`);
  // R0, a reference only: the source the move pinned, at the cursor it pinned.
  if (r0.runId !== move.sourceRunId) return refuse("source_run_mismatch");
  if (r0.sessionId !== move.sessionId || r0.runnerInstanceId !== move.runnerInstanceId) return refuse("source_identity_mismatch");
  if (r0.ack !== move.sourceAck) return refuse("source_cursor_changed");
  // R1, on its own: a fresh journal of exactly this move's run.
  if (r1.runId !== move.runId || r1.identityRunId !== move.runId) return refuse("run_mismatch");
  if (r1.sessionId !== move.sessionId || r1.runnerInstanceId !== move.runnerInstanceId) return refuse("identity_mismatch");
  if (move.binding && r1.environmentLeaseId !== move.binding.environmentLeaseId) return refuse("environment_lease_mismatch");
  if (r1.compactedThrough !== null) return refuse("compacted");
  for (const command of r1.commands) {
    if (!RECOVERY_COMMAND_TYPES.has(String(command.value.type))) return refuse("work_command");
  }
  for (const event of r1.events) {
    if (!RECOVERY_EVENT_TYPES.has(String(event.value.eventType))) return refuse("work_event");
    if (event.value.eventType === "session.resumed" && resumedOtherSession(event.value, move.providerSessionId)) {
      return refuse("resumed_other_session");
    }
  }
  return { ok: true };
}
