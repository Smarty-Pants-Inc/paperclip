import { createHash } from "node:crypto";

export type Attempt = { companyId: string; turnId: string; attemptId: string; state: "pending" | "acknowledged" | "no_turn" | "unconfirmed";
  dispatchedAt?: string; ownerBootId?: string; ownerGeneration?: number; settledAt?: string; fallback?: "cancel_run" | "cancel_requested";
  /** The one request identity the owed run cancellation is made under, chosen when the debt is recorded. */
  cancel?: { requestId: string; userId: string | null; admittedBy?: { bootId: string; generation: number } } };
/** One person's press, with its own id, user, time and request id. A turn press is answered by its own attempt only. */
export type Press = { pressId: string; userId: string | null; pressedAt: string; requestId: string | null;
  target: "turn" | "hold" | "no_op" | "startup" | "finalization"; attemptId: string | null };
/** The run-level mark every reader of a Stop checks; `interrupt` shows the newest attempt. */
export type Stop = Record<string, unknown> & { requestedAt?: string; userId?: string | null; interrupt?: Attempt; returned?: unknown };
export type Records = { mark: Stop | null; attempts: Attempt[]; presses: Press[] };
export const object = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The id a record written without one is read under: the same in every scan and every process. */
function derivedId(...parts: string[]) {
  const hash = createHash("sha256").update(parts.join(":")).digest("hex");
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-5${hash.slice(13, 16)}-${(8 | (parseInt(hash[16], 16) & 3)).toString(16)}${hash.slice(17, 20)}-${hash.slice(20, 32)}`;
}

/** Each record once, by its id; the first form that holds it wins. */
function byId<T>(key: "attemptId" | "pressId", ...forms: unknown[]): T[] {
  const seen = new Set<string>();
  return forms.flatMap(form => Array.isArray(form) ? form : []).filter(entry => {
    const id = object(entry)[key];
    if (typeof id !== "string" || seen.has(id)) return false;
    seen.add(id);
    return true;
  }) as T[];
}

/** The run's Stop records live in two arrays beside the mark and are never removed. Each earlier form
 * is read as more records: the arrays #468 kept inside the mark, and before them the mark's interrupt
 * as an attempt and the mark as the press that made it, a hold when kept as personStopHeld with no
 * interrupt. #361 wrote the interrupt without an id; it is read under one derived from the run and its
 * turn, and the next write keeps it. A press whose outcome that form does not say keeps its mark. */
export function readRecords(result: unknown, runId: string): Records {
  const run = object(result), held = run.personStopHeld && !(run.personStop as Stop | undefined)?.interrupt ? object(run.personStopHeld) : null;
  const mark = run.personStop && typeof run.personStop === "object" && !Array.isArray(run.personStop) ? run.personStop as Stop : null;
  const interrupt = mark?.interrupt && typeof mark.interrupt.attemptId !== "string" && typeof mark.interrupt.turnId === "string"
    ? { ...mark.interrupt, attemptId: derivedId("person-stop-attempt", runId, mark.interrupt.turnId) } : mark?.interrupt;
  const attempts = byId<Attempt>("attemptId", run.personStopAttempts, mark?.attempts, interrupt ? [interrupt] : []);
  const presses = Array.isArray(run.personStopPresses) || Array.isArray(mark?.presses) ? byId<Press>("pressId", run.personStopPresses, mark?.presses)
    : mark?.requestedAt !== undefined ? [{ pressId: derivedId("person-stop-press", runId, String(mark.requestedAt)), requestId: null,
      userId: typeof held?.userId === "string" ? held.userId : typeof mark.userId === "string" ? mark.userId : null,
      pressedAt: typeof held?.pressedAt === "string" ? held.pressedAt : mark.requestedAt,
      target: held ? "hold" as const : "turn" as const, attemptId: interrupt?.attemptId ?? null }] : [];
  return { mark, attempts, presses };
}

export function holdsStop(press: Press, attempts: Attempt[]) {
  if (press.target === "finalization") return true;
  if (press.target !== "turn" && press.target !== "hold") return false;
  return attempts.find(attempt => attempt.attemptId === press.attemptId)?.state !== "no_turn";
}

/** The run mark names only the first person. Read all effective presses on the locked run,
 * including those that joined the same interrupt. A missed press takes no input. */
export function effectivePersonStopPresses(run: Pick<{ id: string; resultJson: unknown }, "id" | "resultJson">) {
  const { mark, presses, attempts } = readRecords(run.resultJson, run.id);
  const effective = presses.filter(press => press.target === "startup" || holdsStop(press, attempts));
  // Empty or unreadable arrays must not hide the original user's cutoff. A recorded
  // miss still stands. Never apply the first user's clock to another user's press.
  if (mark?.userId && mark.requestedAt && mark.interrupt?.state !== "no_turn" &&
      !presses.some(press => press.userId === mark.userId && (press.target === "turn" || press.target === "hold" ||
        press.target === "startup" || press.target === "finalization"))) {
    return [...effective, { userId: mark.userId, pressedAt: mark.requestedAt }];
  }
  return effective.map(press => press.userId === mark?.userId && mark?.requestedAt && !Number.isFinite(Date.parse(press.pressedAt))
    ? { userId: press.userId, pressedAt: mark.requestedAt } : press);
}
