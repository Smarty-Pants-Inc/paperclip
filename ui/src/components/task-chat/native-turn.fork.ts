import type { ExecutionProjection, HeartbeatRunEvent } from "@paperclipai/shared";
import { nativeRunActivityLabel } from "../transcript/native-run-events";

/** Written when a Runner comes back without its turn. It then starts the next turn in the same run. */
const LOST_TURN = "provider_turn_lost_on_restore";

const TURN_ENDS: ReadonlySet<string> = new Set(["turn.completed", "turn.failed", "turn.interrupted", "turn.cancelled"]);

const object = (value: unknown) => value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
const envelopeOf = (event: HeartbeatRunEvent) => object(event.payload?.prpEvent);

export interface NativeTurn {
  /** A receipt of this attempt names a turn. Then `began` is the whole answer, and the words "Turn started" in a log are not. */
  known: boolean;
  /** The newest turn has started, and nothing says it is over: the agent is at work, however little it has written so far. */
  began: boolean;
  /** Receipts up to here, and what was written until then, belong to turns that are over. They show no work of today. */
  overSeq: number;
  overAtMs: number;
  /** What the receipts after that say the run is doing. */
  activityLabel: string | undefined;
}

/**
 * Which turn of a running reply is on, by the reply's own receipts. A reply that breaks off keeps its run and its receipts, so an
 * earlier turn's start and steps are still there when the next one is being prepared.
 */
export function nativeTurn(events: readonly HeartbeatRunEvent[], attempt: ExecutionProjection["attemptStart"]): NativeTurn {
  const claimedAtMs = attempt?.at ? Date.parse(attempt.at) : Number.NaN;
  const beforeAttempt = (event: HeartbeatRunEvent) => attempt?.seq !== undefined ? event.seq <= attempt.seq
    : new Date(event.createdAt).getTime() <= claimedAtMs;
  const ordered = [...events].sort((a, b) => a.seq - b.seq);
  let overSeq = attempt?.seq ?? 0, overAtMs = attempt && Number.isFinite(claimedAtMs) ? claimedAtMs : -Infinity;
  let newest: { turnId: unknown } | null = null, on = false;
  for (const event of ordered) {
    const envelope = envelopeOf(event);
    if (attempt && beforeAttempt(event)) { overSeq = Math.max(overSeq, event.seq); continue; }
    // The server adds a row of its own to each start and each end. Only the Runner's receipt names the turn.
    if (!envelope) continue;
    if (event.eventType === "turn.started") {
      if (newest && !(on && newest.turnId === envelope.turnId)) {
        overSeq = event.seq - 1;
        overAtMs = new Date(event.createdAt).getTime();
      }
      newest = { turnId: envelope.turnId };
      on = true;
    // A late word about an earlier turn changes nothing for the newest one.
    } else if (TURN_ENDS.has(event.eventType) && (!newest || newest.turnId === envelope.turnId)) {
      on = false;
      // After any other end the run usually ends as well, and the last words stay true until then. After a loss it goes on without them.
      if (event.eventType === "turn.failed" && object(object(envelope.payload)?.error)?.code === LOST_TURN) {
        overSeq = event.seq;
        overAtMs = new Date(event.createdAt).getTime();
      }
    }
  }
  // "Working" alone only repeats the start. Once that turn has ended it says nothing any more.
  const says = (receipts: readonly HeartbeatRunEvent[]) => {
    const label = nativeRunActivityLabel(receipts);
    return label === "Working" && newest && !on ? undefined : label;
  };
  const known = newest !== null;
  if (!overSeq) return { known, began: on, overSeq, overAtMs, activityLabel: says(ordered) };
  // A wait for the connection or for a save can have begun before the newest claim. Only a later Runner receipt ends it.
  let waits: HeartbeatRunEvent[] = [];
  for (const event of ordered) {
    if (event.seq > overSeq) break;
    if (event.eventType === "native.runner_connection") waits.push(event);
    else if (envelopeOf(event)) waits = [];
  }
  return { known, began: on, overSeq, overAtMs, activityLabel: says([...waits, ...ordered.filter(event => event.seq > overSeq)]) };
}
