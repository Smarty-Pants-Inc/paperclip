import { and, eq } from "drizzle-orm";
import { agents, budgetReservations, heartbeatRuns, type Db } from "@paperclipai/db";
import { conflict, notFound } from "../errors.js";

/**
 * A run that keeps its predecessor's sandbox and starts on a fresh one adds a second sandbox to the bill. Before the
 * fresh one is created, the run passes the admission every run passes before provider work: `reserveRunBudget`'s own
 * check (company, project and agent state, hard stops, and capacity left after other unfinished runs' holds).
 *
 * It only checks. The hold itself is still written once, at dispatch: it is the run's duplicate-dispatch fence, and a
 * run that failed setup with a hold would no longer read as "no provider work started" to Retry. The run keeps the
 * running slot it was claimed with, so the replacement takes no second slot.
 */
const refusals = new WeakSet<object>();

/** The refusal below, so the lease road can hand it on unwrapped, as a fresh start reports it. */
export function isReplacementSandboxAdmissionRefusal(error: unknown): boolean {
  return typeof error === "object" && error !== null && refusals.has(error);
}

export async function assertReplacementSandboxAdmitted(db: Db, input: { companyId: string; runId: string }): Promise<void> {
  const { companyId, runId } = input;
  // Loaded on this rare road only: both reach back into the heartbeat's module graph.
  const [{ evaluateRunStartAdmissionInTransaction }, { withOperationAccountingTransaction }, { lockBudgetAdmissionControls },
    { resolveLedgerScopeForRun }] = await Promise.all([import("./budget-reservations.js"), import("./accounting-transaction.js"),
    import("./budget-admission-controls.js"), import("./heartbeat/run-state.js")]);
  const [run] = await db.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  if (!run) throw notFound("Run not found");
  // The project the dispatch reservation charges.
  const { projectId } = await resolveLedgerScopeForRun(db, companyId, run);
  const { admissionBlockReason } = await withOperationAccountingTransaction(db, companyId, async (tx, publications) => {
    await lockBudgetAdmissionControls(tx, companyId, projectId);
    const [lockedAgent] = await tx.select({ status: agents.status, lifecycleState: agents.lifecycleState }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, run.agentId))).for("share");
    const [hold] = await tx.select({ id: budgetReservations.id }).from(budgetReservations).where(and(
      eq(budgetReservations.companyId, companyId), eq(budgetReservations.runId, runId), eq(budgetReservations.state, "held")));
    return evaluateRunStartAdmissionInTransaction(tx, publications,
      { companyId, agentId: run.agentId, runId, projectId, lockedAgent, ownHold: Boolean(hold) });
  }, { isolationLevel: "read committed" });
  if (admissionBlockReason === null) return;
  const refusal = conflict(admissionBlockReason);
  refusals.add(refusal);
  throw refusal;
}
