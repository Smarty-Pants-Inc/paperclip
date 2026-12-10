import { randomUUID } from "node:crypto";
import { and, eq, gt, isNotNull, or, sql } from "drizzle-orm";
import { checkpointDb, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";

export const NATIVE_RUNNER_RETIREMENT_SCHEMA = "paperclip.native-runner-retirement.v1";

/** One Runner process: the launch marker's nonce, the Runner instance id and the
 * pid the marker names, with the process-start fingerprint when the sandbox has one. */
export type NativeRunnerIncarnation = {
  runnerInstanceId: string;
  nonce: string;
  pid: number;
  processStartFingerprint: string | null;
  markerPath: string;
};

/** The current owner of a run's coordinator row, as its journal writer holds it. */
export type NativeRunnerRetirementOwner = {
  companyId: string;
  issueId: string;
  authorityRunId: string;
  bootId: string;
  generation: number;
  leaseOwner: string;
};

// A sandbox Runner's incarnation is known where it was launched or verified for
// reattachment. Keyed by the execution target those steps and the transport share.
const incarnations = new WeakMap<AdapterExecutionTarget, NativeRunnerIncarnation>();

export function rememberNativeRunnerIncarnation(target: AdapterExecutionTarget, incarnation: NativeRunnerIncarnation) {
  if (target.kind === "remote") incarnations.set(target, { ...incarnation });
}

export function nativeRunnerIncarnation(target: AdapterExecutionTarget | null | undefined): NativeRunnerIncarnation | null {
  return target ? incarnations.get(target) ?? null : null;
}

/**
 * The owner commits that it stops this Runner incarnation. One statement on the
 * coordinator row and nothing else; its own WHERE names the owner's boot,
 * generation and lease owner, and the lease is judged by the database clock.
 * A run that already has its result, still at this owner's boot and
 * generation, needs no lease: no restart claim can take it over, and its warm
 * Runner is closed after the lease was released. False (zero rows) means this
 * controller no longer owns the run: it must not signal the Runner.
 */
export async function retireNativeRunnerIncarnation(db: Db, owner: NativeRunnerRetirementOwner,
  runnerInstanceId: string, incarnation: NativeRunnerIncarnation | null): Promise<boolean> {
  const decision = {
    schema: NATIVE_RUNNER_RETIREMENT_SCHEMA,
    disposition: "retire",
    commandId: randomUUID(),
    runnerInstanceId,
    incarnation: incarnation && { nonce: incarnation.nonce, pid: incarnation.pid,
      processStartFingerprint: incarnation.processStartFingerprint, markerPath: incarnation.markerPath },
    controllerBootId: owner.bootId,
    controllerGeneration: owner.generation,
    leaseOwner: owner.leaseOwner,
  };
  const retired = await checkpointDb(db).update(nativeRunFinalizations)
    .set({ runnerRetirement: sql`jsonb_build_object('retiredAt', clock_timestamp()) || ${JSON.stringify(decision)}::jsonb` })
    .where(and(
      eq(nativeRunFinalizations.companyId, owner.companyId),
      eq(nativeRunFinalizations.issueId, owner.issueId),
      eq(nativeRunFinalizations.runId, owner.authorityRunId),
      eq(nativeRunFinalizations.controllerBootId, owner.bootId),
      eq(nativeRunFinalizations.controllerGeneration, owner.generation),
      or(
        and(eq(nativeRunFinalizations.leaseOwner, owner.leaseOwner), gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`)),
        isNotNull(nativeRunFinalizations.resultId),
      ),
    ))
    .returning({ runId: nativeRunFinalizations.runId });
  return retired.length === 1;
}

