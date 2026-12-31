// Fork: the server opens a stopped sandbox to save or copy its files, and the provider's answer doesn't come, or the sandbox can't
// be stopped again after a look at the files. When the stop fails, the lease gets its earlier stop receipt back, so that nobody's message waits for it (restoreSandboxStopAfterFailedRestart).
// This note keeps the other half: somebody still has to stop that sandbox (sandbox-open-in-doubt-stop.fork.ts).
// A start writes the same note before it asks the provider for a stopped sandbox (noteSandboxWake). Whatever the answer is, and also when
// none comes or the server ends before it, the sandbox can be up from then on. The note goes with a confirmed stop, or with the run that takes the sandbox over.
import { and, sql } from "drizzle-orm";
import { companies, environmentLeases, type Db } from "@paperclipai/db";

export const SANDBOX_OPEN_IN_DOUBT_KEY = "sandboxOpenInDoubt";
const FIRST_PAUSE_MS = 60_000, LONGEST_PAUSE_MS = 30 * 60_000;
/** A start that failed leaves the sandbox up for its retry. This counts from the first start since the last stop: no later one moves it. */
const WAITS_FOR_RETRY_MS = 5 * 60_000;

/** `since`: when the open was first tried. `stops`: how often the stop has failed since. `notBefore`: a start asked for it, and until then (epoch ms) nobody stops it. */
export type SandboxOpenInDoubt = { since: string; stops: number; notBefore?: number };

export function readSandboxOpenInDoubt(metadata: Record<string, unknown> | null | undefined): SandboxOpenInDoubt | null {
  const note = metadata?.[SANDBOX_OPEN_IN_DOUBT_KEY] as Partial<SandboxOpenInDoubt> | undefined;
  return note && typeof note.since === "string" && Number.isFinite(Date.parse(note.since)) && Number.isSafeInteger(note.stops) && note.stops! >= 0 ? note as SandboxOpenInDoubt : null;
}

/** What the lease says after one more stop that failed. It is asked until the provider confirms one: an Emergency Stop counts this lease until then. */
export function sandboxStillInDoubt(metadata: Record<string, unknown> | null | undefined, now: Date): { [SANDBOX_OPEN_IN_DOUBT_KEY]: SandboxOpenInDoubt } {
  const note = readSandboxOpenInDoubt(metadata);
  return { [SANDBOX_OPEN_IN_DOUBT_KEY]: note ? { since: note.since, stops: note.stops + 1 } : { since: now.toISOString(), stops: 0 } };
}

/** What a "stopped" lease says from the moment a start asks for its sandbox. */
export const sandboxWokenSql = (now: Date, notBefore: number) => sql`jsonb_build_object(${SANDBOX_OPEN_IN_DOUBT_KEY}::text,
  ${JSON.stringify({ since: now.toISOString(), stops: 0 })}::jsonb || coalesce(${environmentLeases.metadata}->${SANDBOX_OPEN_IN_DOUBT_KEY}, '{}'::jsonb) || ${JSON.stringify({ notBefore })}::jsonb)`;

/** A long outage does not prove a stop. A replaced sandbox parked for its files still owes
 * its stop, too: the hold protects the disk, not the running machine. */
export const sandboxOpenInDoubtCondition = () => and(
  sql`(${environmentLeases.status} = 'released' or (${environmentLeases.status} = 'retained'
    and ${environmentLeases.metadata} ? 'abandonedWorkspaceFilesParked'
    and ${environmentLeases.metadata}#>>'{reusableSandboxKeptAfterReplacement,disposition}' = 'retire'))`,
  sql`jsonb_typeof(${environmentLeases.metadata}->${SANDBOX_OPEN_IN_DOUBT_KEY}->'stops') = 'number'`);
// A company that takes no work gets no retry either: there it only waits until the wake is over.
const dueAt = () => sql`case when jsonb_typeof(${environmentLeases.metadata}->${SANDBOX_OPEN_IN_DOUBT_KEY}->'notBefore') = 'number'
  then greatest(to_timestamp((${environmentLeases.metadata}->${SANDBOX_OPEN_IN_DOUBT_KEY}->>'notBefore')::float8 / 1000),
    case when exists (select 1 from ${companies} where ${companies.id} = ${environmentLeases.companyId} and ${companies.status} = 'active')
      then (${environmentLeases.metadata}->${SANDBOX_OPEN_IN_DOUBT_KEY}->>'since')::timestamptz + ${WAITS_FOR_RETRY_MS} * interval '1 millisecond' end)
  else ${environmentLeases.updatedAt} + least(${LONGEST_PAUSE_MS}::float8,
    ${FIRST_PAUSE_MS}::float8 * power(2, least((${environmentLeases.metadata}->${SANDBOX_OPEN_IN_DOUBT_KEY}->>'stops')::numeric, 10))) * interval '1 millisecond' end`;

export const sandboxStopOwedAfterDoubt = (now = new Date()) => and(sandboxOpenInDoubtCondition(), sql`${dueAt()} <= ${now.toISOString()}::timestamptz`);

export async function nextStopAfterDoubtAt(db: Db): Promise<number | null> {
  const [row] = await db.select({ next: sql<string | null>`min(extract(epoch from ${dueAt()}) * 1000)` }).from(environmentLeases).where(sandboxOpenInDoubtCondition());
  return row?.next == null ? null : Number(row.next);
}
