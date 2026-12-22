// Fork-only. Repairs the log of an ended run that was closed before it held every committed event of the run. Before the fix, one
// failure while a controller took the run over ended the export, and the end of the run then closed the short log. The missing events
// are still rows, and are added at the end of the log by the same recovery that completes an open log. Nothing in the log is changed.
import { createHash } from "node:crypto";
import { and, count, eq, gt, inArray, isNull, max, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { canonicalNativeRunLogRedactionForms } from "../heartbeat/run-log.js";
import { readArchivedRunLogExcerpts } from "../run-log-excerpts.js";
import type { RunLogReadResult, RunLogStore } from "../run-log-store.js";
import { createNativeRunLogCoverageVerifier, nativeRunLogSourceWhere } from "./native-run-log-export.js";
import { recoverSettledNativeRunLog, settledRunRedaction, usernameRedaction } from "./native-run-log-recovery.js";

const READ_BYTES = 1_000_000;
const REPAIR_MS = 15 * 60_000;

export interface NativeRunLogRepair {
  runId: string;
  /**
   * whole: closed at the size in the run's row, with every event in it. short: events are missing. open: no event is missing, but the
   * row has no size, so the log is not known to be closed. repaired: whole now, and the row has its size and digest.
   */
  state: "whole" | "short" | "open" | "repaired";
  /** The run's own event numbers. */
  lastLoggedEvent: number;
  newestEvent: number;
  missingEvents: number;
  bytes: number;
  sha256: string;
}

type EndedRun = Awaited<ReturnType<typeof endedRun>>;

function endedNativeObjectLog(companyId: string, runId: string) {
  return and(
    eq(heartbeatRuns.id, runId),
    eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.logStore, "s3_segments"),
    eq(heartbeatRuns.runtimeMode, "native"),
    inArray(heartbeatRuns.status, ["succeeded", "failed", "cancelled", "timed_out"]),
    sql`not exists (select 1 from ${nativeRunFinalizations} where ${and(
      eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
      gt(nativeRunFinalizations.leaseExpiresAt, new Date()),
    )})`,
  );
}

async function endedRun(db: Db, companyId: string, runId: string) {
  const [run] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, logStore: heartbeatRuns.logStore,
    logRef: heartbeatRuns.logRef, logBytes: heartbeatRuns.logBytes, logSha256: heartbeatRuns.logSha256,
    logExcerptRef: heartbeatRuns.logExcerptRef,
  }).from(heartbeatRuns).where(endedNativeObjectLog(companyId, runId));
  if (!run || run.logRef !== `${companyId}/${run.agentId}/${runId}`)
    throw new Error("run_log_repair_needs_an_ended_native_run_of_this_company_with_an_object_log");
  return { ...run, logRef: run.logRef };
}

/** Reads the log and rows only. Proves every logged event against its row, in order, and counts the rows after the last one. */
async function inspect(db: Db, store: RunLogStore, run: EndedRun, prefixBytes = 0) {
  const { redaction, identityRedactor } = await settledRunRedaction(db, run.companyId, run.agentId, run.id, usernameRedaction(db));
  const verifier = createNativeRunLogCoverageVerifier(db, run.companyId, run.id, {
    allowSourceSuffix: true,
    redactChunks: chunk => canonicalNativeRunLogRedactionForms(chunk, { redactIdentity: identityRedactor.redact, currentUser: redaction }),
  });
  const whole = createHash("sha256"), prefix = createHash("sha256");
  let bytes = 0;
  for (let offset: number | undefined = 0; offset !== undefined;) {
    // With a size in the run's row, only a closed log of exactly that size is read.
    const page: RunLogReadResult = await store.read({ store: "s3_segments", logRef: run.logRef },
      { offset, limitBytes: READ_BYTES, priority: "background", requireSealedBytes: run.logBytes ?? undefined })
      .catch(error => { throw error?.status === 404 ? new Error("run_log_repair_log_differs_from_its_row") : error; });
    const content = Buffer.from(page.content);
    await verifier.write(content);
    whole.update(content);
    prefix.update(content.subarray(0, Math.max(0, prefixBytes - bytes)));
    bytes += content.length;
    offset = page.nextOffset;
  }
  const lastLoggedEvent = await verifier.finish();
  const rows = nativeRunLogSourceWhere(run.companyId, run.id);
  const [[newest], [missing]] = await Promise.all([
    db.select({ seq: max(heartbeatRunEvents.seq) }).from(heartbeatRunEvents).where(rows),
    db.select({ events: count() }).from(heartbeatRunEvents).where(and(rows, gt(heartbeatRunEvents.seq, lastLoggedEvent))),
  ]);
  const result = { lastLoggedEvent, newestEvent: newest?.seq ?? 0, missingEvents: missing?.events ?? 0, bytes, sha256: whole.digest("hex") };
  if (run.logBytes !== null && (run.logBytes !== bytes || (run.logSha256 !== null && run.logSha256 !== result.sha256)))
    throw new Error("run_log_repair_log_differs_from_its_row");
  return { result, prefixSha256: prefix.digest("hex") };
}

/** Without `apply`, only says what is missing, and whether the log can be repaired: an unproven log is refused before any change. */
export async function repairClosedNativeRunLog(db: Db, store: RunLogStore, companyId: string, runId: string,
  { apply }: { apply: boolean }): Promise<NativeRunLogRepair> {
  const run = await endedRun(db, companyId, runId);
  const { result: before } = await inspect(db, store, run);
  if (run.logBytes !== null && !before.missingEvents && (run.logSha256 !== null || !apply)) return { runId, state: "whole", ...before };
  if (!apply) return { runId, state: before.missingEvents ? "short" : "open", ...before };

  if (run.logBytes !== null && before.missingEvents) {
    // The run's excerpts can be a reference to the end of the closed log. That end moves, so the row gets the text itself.
    const excerpts = await readArchivedRunLogExcerpts(run, { store });
    // From here the row says what an open log's row says. If this process stops, the next read of the log completes it, and so does
    // this command.
    const [opened] = await db.update(heartbeatRuns)
      .set({ logBytes: null, logSha256: null, ...(excerpts ? { ...excerpts, logExcerptRef: null } : {}) })
      .where(and(endedNativeObjectLog(companyId, runId), eq(heartbeatRuns.logRef, run.logRef), eq(heartbeatRuns.logBytes, run.logBytes),
        sql`${heartbeatRuns.logSha256} is not distinct from ${run.logSha256}`))
      .returning({ id: heartbeatRuns.id });
    if (!opened) throw new Error("run_log_repair_run_changed");
  }
  let failure: unknown;
  await recoverSettledNativeRunLog(db, store, run.logRef, undefined, undefined, { lifetimeMs: REPAIR_MS, computeDigest: true })
    .catch(error => { failure = error; });
  // A page that reads the log meanwhile can have completed it instead. So only the closed log and the row say whether it is whole.
  const repaired = await endedRun(db, companyId, runId);
  if (repaired.logBytes === null) throw failure ?? new Error("run_log_repair_incomplete");
  const { result: after, prefixSha256 } = await inspect(db, store, repaired, before.bytes);
  if (prefixSha256 !== before.sha256) throw new Error("run_log_repair_changed_stored_bytes");
  if (after.missingEvents) throw failure ?? new Error("run_log_repair_incomplete");
  if (repaired.logSha256 === null) {
    // A page's recovery records no digest. This one is of the closed log, read just now.
    const [digested] = await db.update(heartbeatRuns).set({ logSha256: after.sha256 })
      .where(and(endedNativeObjectLog(companyId, runId), eq(heartbeatRuns.logRef, run.logRef), eq(heartbeatRuns.logBytes, after.bytes),
        isNull(heartbeatRuns.logSha256)))
      .returning({ id: heartbeatRuns.id });
    if (!digested) throw new Error("run_log_repair_run_changed");
  }
  return { runId, state: "repaired", ...after };
}
