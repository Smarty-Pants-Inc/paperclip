import { and, eq, sql } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";

/** What a server says of a warm session that a run on another server waits for, when it could not hand the session over at once:
 * it closes the session at this moment; its last tries to close it failed; a run still uses the session here, or that run is
 * still ending here; it gave the session up but cannot prove that its Runner stopped; or it holds nothing and knows of no close. */
export type WarmOwnerState = "closing" | "close_failed" | "in_use" | "run_ending" | "stop_unproven" | "not_held";
export type WarmOwnerAnswer = { controllerBootId: string; state: WarmOwnerState; at: string; since?: string; failedCloses?: number };

const KEY = "warmOwnerAnswer";
const record = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The answer stands on the named run's own row, beside the record of a close (recordWarmSessionOwnerClosed), and decides nothing. */
export async function recordWarmOwnerAnswer(db: Db, owner: { companyId: string; runId: string }, answer: WarmOwnerAnswer): Promise<void> {
  await db.update(nativeRunFinalizations)
    .set({ failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || ${JSON.stringify({ [KEY]: answer })}::jsonb` })
    .where(and(eq(nativeRunFinalizations.companyId, owner.companyId), eq(nativeRunFinalizations.runId, owner.runId),
      eq(nativeRunFinalizations.controllerBootId, answer.controllerBootId),
      sql`${nativeRunFinalizations.failureDetail}#>>'{warmSessionClosed,controllerBootId}' is distinct from ${answer.controllerBootId}`));
}

export function describeWarmOwnerAnswer(answer: WarmOwnerAnswer | null): string {
  if (!answer) return "it has not answered";
  const failed = answer.failedCloses ? `; closing it failed ${answer.failedCloses} time${answer.failedCloses === 1 ? "" : "s"}` : "";
  switch (answer.state) {
    case "closing": return `it holds the session and has been closing it since ${answer.since ?? answer.at}${failed}`;
    case "close_failed": return `it still holds the session${failed}`;
    case "in_use": return `it holds the session and uses it${failed}`;
    case "run_ending": return "the run that held the session is still ending there";
    case "stop_unproven": return "it gave the session up, but its Runner is not proven stopped";
    case "not_held": return "it does not hold the session and knows of no close";
    default: return "it has not answered";
  }
}

/** The holder's last word to the run that waits for it, in the words of the run's log. An answer of an earlier process does not count,
 * nor does one from before the wait began. */
export async function readWarmOwnerAnswer(db: Pick<Db, "select">, input: { companyId: string; waitingForOwner: unknown }): Promise<{ text: string; answer: WarmOwnerAnswer | null }> {
  const wait = record(input.waitingForOwner), since = Date.parse(String(wait.since ?? ""));
  let answer: WarmOwnerAnswer | null = null;
  if (typeof wait.runId === "string") {
    const [row] = await db.select({ answer: sql<WarmOwnerAnswer | null>`${nativeRunFinalizations.failureDetail}->${sql.raw(`'${KEY}'`)}` }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, input.companyId), sql`${nativeRunFinalizations.runId}::text = ${wait.runId}`)).limit(1);
    const found = record(row?.answer);
    if (found.controllerBootId === wait.controllerBootId && !(Date.parse(String(found.at)) < since)) answer = row!.answer;
  }
  return { answer, text: describeWarmOwnerAnswer(answer) };
}
