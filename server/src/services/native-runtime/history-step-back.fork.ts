// Fork: a history store holds every turn of a Pi conversation, sealed while it ran, and Pi begins the next one only where the store
// ends. A conversation that goes back to its last saved turn (last-saved-turn.fork.ts) needs the store to go back with it. The store's
// writer does that for one run and one place: it reads both from the run's row, never from a sandbox. The place is the stamp that Pi
// left beside the saved conversation. The writer deletes nothing: the lost turn stays in the store, beside the chain.
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq, inArray, isNotNull, sql, type SQL } from "drizzle-orm";
import { environmentLeases, environments, heartbeatRuns, type Db } from "@paperclipai/db";
import { conversationsGoBack, readLastSavedTurnPin, runsPassedOver, type LastSavedTurnPin } from "./last-saved-turn-pin.fork.js";
import type { RestoredHistory } from "./history-from-store.fork.js";

export const HISTORY_CONTINUE_AFTER_KEY = "historyContinueAfter";

/** The provider's add-on gets the store from the environment, and from nowhere else. */
async function historyStoreIsOn(db: Db, leases: SQL | undefined): Promise<boolean> {
  const [on] = await db.select({ id: environments.id }).from(environmentLeases).innerJoin(environments, eq(environments.id, environmentLeases.environmentId))
    .where(and(leases, sql`${environments.config}->>'piHistoryConfig' is not null`)).limit(1);
  return on !== undefined;
}

/**
 * A conversation that went back would be behind its store, and its next message would fail without an answer. Such a start does
 * what it did before, until the installed writer can go back too: then an operator sets PAPERCLIP_PI_HISTORY_STEPS_BACK=1.
 */
export async function historyStoreStaysAhead(db: Db, leases: SQL | undefined): Promise<boolean> {
  return process.env.PAPERCLIP_PI_HISTORY_STEPS_BACK !== "1" && await historyStoreIsOn(db, leases);
}

/** The place in the store that this save ends at, as Pi stamped it. */
async function stampOf(backupRoot: string, normalizedSessionId: string) {
  const path = join(backupRoot, "runner", "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"), "pi-history-settle.json");
  const stamp: unknown = await readFile(path, "utf8").then(JSON.parse).catch(() => null);
  if (!stamp || typeof stamp !== "object" || Array.isArray(stamp)) return null;
  const { sessionId, runId, part, receiptVersionId } = stamp as Record<string, unknown>;
  if (![sessionId, runId, receiptVersionId].every(value => typeof value === "string" && value.length > 0 && value.length <= 1024)
    || part !== undefined && !(Number.isSafeInteger(part) && Number(part) >= 2)) return null;
  return { sessionId, runId, ...(part === undefined ? {} : { part }), receiptVersionId };
}

/** What became of the sandbox with the turns that are left behind. The writer only writes it down. */
async function leftBox(db: Db, companyId: string, pin: LastSavedTurnPin) {
  const [lease] = await db.select({ boxId: environmentLeases.providerLeaseId }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    inArray(environmentLeases.heartbeatRunId, runsPassedOver(pin)), isNotNull(environmentLeases.providerLeaseId))).orderBy(desc(environmentLeases.createdAt)).limit(1);
  return { box: pin.sandbox === "destroyed" ? "gone" : "kept", ...(lease ? { boxId: lease.boxId } : {}) };
}

/**
 * Called when a run has opened a save and before its Runner starts. By then the sandbox that has the lost turn is gone, or its
 * Runner is closed and it is kept. A save without a stamp can't be gone back to: it counts as one that can't be opened. The writer
 * goes back only for a run that started after every run it leaves behind, and this server says so before that run's Runner asks.
 */
export async function continueHistoryAfterSave(db: Db, input: { companyId: string; runId: string; normalizedSessionId: string; backupRoot: string;
  restored?: RestoredHistory }): Promise<void> {
  const pin = await readLastSavedTurnPin(db, input);
  // Without the switch no writer goes back, and nothing is fetched back either.
  if (!pin || !conversationsGoBack() || !await historyStoreIsOn(db, and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, input.runId)))) return;
  const place = await stampOf(input.backupRoot, input.normalizedSessionId);
  if (!place) throw new Error("runner_harness_state_mismatch: the save does not say where it ends in the history store");
  // Bind the ordinary fallback first. Only an intact, still-owned save can be upgraded.
  const enabled = process.env.PAPERCLIP_PI_HISTORY_FROM_STORE === "1";
  const save = { ...place, ...await leftBox(db, input.companyId, pin) };
  const field = { [HISTORY_CONTINUE_AFTER_KEY]: save, ...(enabled ? { historyRecovery: "save" } : {}) };
  const [written] = await db.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify(field)}::jsonb` })
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.status, "running"),
      sql`${heartbeatRuns.runnerProfileJson}->>'historyRecovery' is distinct from 'store'`,
      sql`${heartbeatRuns.startedAt} > all (select left_behind.started_at from ${heartbeatRuns} left_behind where left_behind.company_id = ${input.companyId}
        and left_behind.id in (${sql.join(runsPassedOver(pin).map(id => sql`${id}::uuid`), sql`, `)}) and left_behind.started_at is not null)`)).returning({ id: heartbeatRuns.id });
  if (!written) throw new Error("runner_harness_state_mismatch: the run is over, or not known to have started after the turns that it leaves behind");
  if (enabled && input.restored) {
    const { continueFromStore } = await import("./history-from-store.fork.js");
    await continueFromStore(db, { ...input, ...input.restored, save, pin });
  }
}
