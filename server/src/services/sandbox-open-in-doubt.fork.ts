// Fork: the server opens a stopped sandbox to save or copy its files, and the provider's answer doesn't come, or the sandbox can't
// be stopped again after a look at the files. When the stop fails, the lease gets its earlier stop receipt back, so that nobody's message waits for it (restoreSandboxStopAfterFailedRestart).
// This note keeps the other half: somebody still has to stop that sandbox (sandbox-open-in-doubt-stop.fork.ts).
import { and, sql } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";

export const SANDBOX_OPEN_IN_DOUBT_KEY = "sandboxOpenInDoubt";
/** The provider ends an idle sandbox by itself long before that. */
const ASKED_FOR_MS = 24 * 60 * 60_000, FIRST_PAUSE_MS = 60_000, LONGEST_PAUSE_MS = 30 * 60_000;

/** `since`: when the open was tried. `stops`: how often the stop has failed since. */
export type SandboxOpenInDoubt = { since: string; stops: number };

export function readSandboxOpenInDoubt(metadata: Record<string, unknown> | null | undefined): SandboxOpenInDoubt | null {
  const note = metadata?.[SANDBOX_OPEN_IN_DOUBT_KEY] as Partial<SandboxOpenInDoubt> | undefined;
  return note && typeof note.since === "string" && Number.isFinite(Date.parse(note.since)) && Number.isSafeInteger(note.stops) && note.stops! >= 0 ? note as SandboxOpenInDoubt : null;
}

/** What the lease says after one more stop that failed. Empty: the server has asked for long enough. */
export function sandboxStillInDoubt(metadata: Record<string, unknown> | null | undefined, now: Date): { [SANDBOX_OPEN_IN_DOUBT_KEY]?: SandboxOpenInDoubt } {
  const note = readSandboxOpenInDoubt(metadata);
  if (note && now.getTime() - Date.parse(note.since) > ASKED_FOR_MS) return {};
  return { [SANDBOX_OPEN_IN_DOUBT_KEY]: note ? { since: note.since, stops: note.stops + 1 } : { since: now.toISOString(), stops: 0 } };
}

const noted = () => and(sql`${environmentLeases.status} = 'released'`, sql`${environmentLeases.cleanupStatus} = 'success'`,
  // Every try writes the row, so an older one has no note. That keeps the look away from the many rows of the past.
  sql`${environmentLeases.updatedAt} > now() - interval '2 days'`,
  sql`jsonb_typeof(${environmentLeases.metadata}->${SANDBOX_OPEN_IN_DOUBT_KEY}->'stops') = 'number'`);
const dueAt = () => sql`${environmentLeases.updatedAt} + least(${LONGEST_PAUSE_MS}::float8,
  ${FIRST_PAUSE_MS}::float8 * power(2, least((${environmentLeases.metadata}->${SANDBOX_OPEN_IN_DOUBT_KEY}->>'stops')::numeric, 10))) * interval '1 millisecond'`;

export const sandboxStopOwedAfterDoubt = (now = new Date()) => and(noted(), sql`${dueAt()} <= ${now.toISOString()}::timestamptz`);

export async function nextStopAfterDoubtAt(db: Db): Promise<number | null> {
  const [row] = await db.select({ next: sql<string | null>`min(extract(epoch from ${dueAt()}) * 1000)` }).from(environmentLeases).where(noted());
  return row?.next == null ? null : Number(row.next);
}
