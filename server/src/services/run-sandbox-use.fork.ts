// Fork: a run that was stopped, or lost to another controller, leaves its sandbox alone from the moment somebody stops it.
//
// Its execution can wait for a silent or cut-off Runner for many minutes more, and everything that waits asks the sandbox: the
// Runner's monitor each second, the close for the Runner's state, the GitHub bridge at its end. Each order wakes the sandbox and undoes
// its stop, from the server that stops it or from another one.
//
// The stop is written on the lease before the provider hears of it, by whichever server. So an ended run reads its lease before each
// order, and sends none once that lease is no longer active. It needs no word from the other server, and nothing from this one if it dies.
// A living run reads nothing. An order that was already under way can still undo one stop; the cleanup's next one is through.
import { and, eq } from "drizzle-orm";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { environmentLeases, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";

/** One use of a sandbox: a run, and the runs after it that got its warm session, until one of them ends. */
type SandboxUse = { lease: { id: string; companyId: string }; runId: string | null; ended: boolean; left: boolean };
const uses = new Map<string, SandboxUse>();
/** Two companies, or two providers, can give a sandbox the same number. */
const useKey = (lease: Pick<EnvironmentLease, "companyId" | "provider" | "providerLeaseId">) => JSON.stringify([lease.companyId, lease.provider, lease.providerLeaseId]);

export class RunSandboxLeftError extends Error {
  constructor() { super("run_sandbox_left: the run has ended and its sandbox is being stopped"); }
}

/** The run was stopped or lost here. `false` takes it back: the Stop did not reach the session, and the run goes on. */
export function endRunSandboxUse(runId: string, ended = true): void {
  for (const use of uses.values()) if (use.runId === runId) use.ended = ended;
}

/** Whether the run that has this sandbox was stopped or lost here. */
export function runSandboxUseEnded(lease: Pick<EnvironmentLease, "companyId" | "provider" | "providerLeaseId">): boolean {
  return uses.get(useKey(lease))?.ended === true;
}

/** Whether an ended use must leave the sandbox alone. A sandbox kept running for its next run keeps its lease as `retained`. */
async function hasLeft(db: Db, use: SandboxUse): Promise<boolean> {
  if (!use.ended || use.left) return use.left;
  const [lease] = await db.select({ status: environmentLeases.status }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, use.lease.id), eq(environmentLeases.companyId, use.lease.companyId)));
  return use.left = lease?.status !== "active" && lease?.status !== "retained";
}

/** The execution target of a run. A warm session keeps the target it began with, so all targets of one use end together. */
export async function runSandboxTarget(db: Db, lease: EnvironmentLease, target: AdapterExecutionTarget | null): Promise<AdapterExecutionTarget | null> {
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner || !lease.providerLeaseId) return target;
  const key = useKey(lease);
  const known = uses.get(key);
  const now = { lease: { id: lease.id, companyId: lease.companyId }, runId: lease.heartbeatRunId, ended: false };
  const use = known && !await hasLeft(db, known) ? Object.assign(known, now) : { ...now, left: false };
  uses.set(key, use);
  const used = <A extends unknown[], R>(ask: (...args: A) => Promise<R>) => async (...args: A): Promise<R> => {
    if (await hasLeft(db, use)) throw new RunSandboxLeftError();
    return ask(...args);
  };
  const { runner, getRunnerIngressEndpoint } = target;
  return { ...target,
    ...(getRunnerIngressEndpoint ? { getRunnerIngressEndpoint: used(getRunnerIngressEndpoint) } : {}),
    runner: { ...runner, execute: used(runner.execute),
      ...(runner.syncIn ? { syncIn: used(runner.syncIn) } : {}),
      ...(runner.syncOut ? { syncOut: used(runner.syncOut) } : {}),
      ...(runner.openDuplexChannel ? { openDuplexChannel: used(runner.openDuplexChannel) } : {}),
    },
  };
}
