import { heartbeatRuns, type Db } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { conflict } from "../../errors.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { notifyNativeCommand, readActiveNativeTurn, waitForNativeCommandAck } from "./native-command-delivery.js";

type Interrupt = { companyId: string; turnId: string; state: "pending" | "acknowledged" | "no_turn" | "unconfirmed" };
const topic = DELIVERY_QUEUES.nativeCancellation;
const interrupt = () => sql<Interrupt | null>`${heartbeatRuns.resultJson} #> '{personStop,interrupt}'`;
const scope = (companyId: string, runId: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));

function outcome(command: Interrupt) {
  if (command.state === "acknowledged") return { turnId: command.turnId };
  if (command.state === "no_turn") return "no_turn" as const;
  if (command.state !== "pending") throw conflict("The controller could not confirm the turn interrupt.");
}

export async function requestPersonStopInterrupt(db: Db, companyId: string, runId: string) {
  const runScope = scope(companyId, runId);
  const command = await db.transaction(async tx => {
    const [run] = await tx.select({ status: heartbeatRuns.status, command: interrupt() }).from(heartbeatRuns)
      .where(and(runScope, sql`${heartbeatRuns.resultJson} #>> '{personStop,requestedAt}' is not null`)).for("no key update");
    if (run?.command) return run.command;
    if (run?.status !== "running") return null;
    const turnId = await readActiveNativeTurn(tx, companyId, runId);
    if (!turnId) return null;
    const intent: Interrupt = { companyId, turnId, state: "pending" };
    await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,interrupt}', ${JSON.stringify(intent)}::jsonb)` }).where(runScope);
    await notifyNativeCommand(tx, topic, runId);
    return intent;
  });
  if (!command) return "no_turn" as const;
  const settled = outcome(command);
  if (settled) return settled;
  const pending = new Error("person_stop_interrupt_pending");
  try {
    return await waitForNativeCommandAck(db, topic, runId, 20_000, () => pending, async () => {
      const [row] = await db.select({ command: interrupt() }).from(heartbeatRuns).where(runScope);
      if (row?.command?.turnId !== command.turnId) throw conflict("The recorded turn interrupt changed.");
      return outcome(row.command);
    });
  } catch (error) {
    if (error === pending) return "pending" as const;
    throw error;
  }
}

export async function deliverPersonStopInterrupt(db: Db, companyId: string, runId: string, turnId: string, ownerBootId: string) {
  const { interruptAttachedPersonTurn } = await import("./native-session-executor.js");
  const result = await interruptAttachedPersonTurn(runId, turnId).catch(() => null);
  if (result === undefined) return;
  const state: Interrupt["state"] = result === "no_turn" ? "no_turn" : result ? "acknowledged" : "unconfirmed";
  await db.transaction(async tx => {
    const updated = await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,interrupt}',
      ${interrupt()} || jsonb_build_object('state', ${state}::text, 'ownerBootId', ${ownerBootId}::text, 'settledAt', clock_timestamp()))` })
      .where(and(scope(companyId, runId), sql`${interrupt()}->>'turnId' = ${turnId} and ${interrupt()}->>'state' = 'pending'`)).returning({ id: heartbeatRuns.id });
    if (updated.length) await notifyNativeCommand(tx, topic, runId);
  });
}
