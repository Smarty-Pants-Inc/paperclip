import { companySecrets, routineRevisions, routineRuns, routines, type Db } from "@paperclipai/db";
import { envBindingSecretRefSchema, type RoutineRevisionSnapshotV1 } from "@paperclipai/shared";
import { and, eq, inArray, ne, sql } from "drizzle-orm";

/**
 * Fork: the runner's own settings come from the agent or its environment, never from a project or a routine,
 * whoever saved them there. PAPERCLIP_PI_PROVIDERS stays: it is documented for the older Pi adapter.
 */
export function isAgentScopeName(name: string): boolean {
  const upper = name.toUpperCase();
  return upper.startsWith("PAPERCLIP_PI_") && upper !== "PAPERCLIP_PI_PROVIDERS";
}

/** Fork: the names mergeExecutionEnv leaves out of these project and routine values. */
export function executionEnvNamesLeftOut(...scopes: Array<Record<string, unknown>>): string[] {
  return [...new Set(scopes.flatMap(scope => Object.keys(scope)))].filter(isAgentScopeName).sort();
}

export function mergeExecutionEnv<T>(scopes: {
  environment: Record<string, T>;
  agent: Record<string, T>;
  project: Record<string, T>;
  routine: Record<string, T>;
}): Record<string, T> {
  const work = Object.fromEntries(Object.entries({ ...scopes.project, ...scopes.routine })
    .filter(([name]) => !isAgentScopeName(name)));
  return { ...scopes.environment, ...scopes.agent, ...work };
}

type RoutineExecutionOrigin = { originKind: string | null; originId: string | null; originRunId: string | null };
type RoutineExecutionEnvironment = {
  routineId: string | null;
  env: RoutineRevisionSnapshotV1["routine"]["env"] | null;
  responsibleUserId: string | null;
};

type RoutineExecutionEnvironmentSelection = {
  environment: RoutineExecutionEnvironment;
  pinnedRevision: boolean;
  /** The routine row exists, so its live env is a consumed configuration source. */
  routineRowFound: boolean;
};

async function readRoutineExecutionEnvironmentsWithSource<T extends RoutineExecutionOrigin>(
  db: Pick<Db, "select">,
  companyId: string,
  origins: readonly T[],
) {
  const result = new Map<T, RoutineExecutionEnvironmentSelection>();
  const routineOrigins = origins.filter((origin): origin is T & { originId: string } =>
    origin.originKind === "routine_execution" && Boolean(origin.originId));
  if (!routineOrigins.length) return result;
  const runIds = [...new Set(routineOrigins.flatMap(({ originRunId }) => originRunId ? [originRunId] : []))];
  const rows = await db
    .select({
      routineId: routines.id,
      env: routines.env,
      responsibleUserId: routines.responsibleUserId,
      runId: routineRuns.id,
      runResponsibleUserId: routineRuns.responsibleUserId,
      revisionResponsibleUserId: routineRevisions.responsibleUserId,
      snapshot: routineRevisions.snapshot,
    })
    .from(routines)
    .leftJoin(routineRuns, and(
      eq(routineRuns.companyId, companyId),
      eq(routineRuns.routineId, routines.id),
      runIds.length ? inArray(routineRuns.id, runIds) : sql`false`,
    ))
    .leftJoin(routineRevisions, and(
      eq(routineRevisions.companyId, companyId),
      eq(routineRevisions.routineId, routines.id),
      eq(routineRevisions.id, routineRuns.routineRevisionId),
    ))
    .where(and(eq(routines.companyId, companyId), inArray(routines.id, [...new Set(routineOrigins.map(origin => origin.originId))])));
  const byRoutine = new Map(rows.map(row => [row.routineId, row]));
  const byRun = new Map(rows.flatMap(row => row.runId ? [[row.runId, row] as const] : []));
  const retiredCandidates = new Map<T, Array<{ key: string; secretId: string }>>();
  for (const origin of routineOrigins) {
    const routine = byRoutine.get(origin.originId);
    const run = origin.originRunId ? byRun.get(origin.originRunId) : undefined;
    const matchingRun = run?.routineId === origin.originId ? run : undefined;
    const snapshot = matchingRun?.snapshot as RoutineRevisionSnapshotV1 | undefined;
    if (snapshot?.version === 1 && routine) {
      const candidates = Object.entries(snapshot.routine.env ?? {}).flatMap(([key, binding]) => {
        const previous = envBindingSecretRefSchema.safeParse(binding);
        if (!previous.success) return [];
        const current = envBindingSecretRefSchema.safeParse(routine.env?.[key]);
        if (current.success && current.data.secretId === previous.data.secretId) return [];
        return [{ key, secretId: previous.data.secretId }];
      });
      if (candidates.length) retiredCandidates.set(origin, candidates);
    }
    result.set(origin, {
      environment: snapshot?.version === 1 ? {
        routineId: origin.originId,
        env: snapshot.routine.env ?? null,
        responsibleUserId: matchingRun?.runResponsibleUserId ?? matchingRun?.revisionResponsibleUserId
          ?? snapshot.routine.responsibleUserId ?? null,
      } : {
        routineId: origin.originId,
        env: routine?.env ?? null,
        responsibleUserId: matchingRun?.runResponsibleUserId ?? routine?.responsibleUserId ?? null,
      },
      pinnedRevision: snapshot?.version === 1 && Boolean(routine),
      routineRowFound: Boolean(routine),
    });
  }
  const candidateIds = [...new Set([...retiredCandidates.values()].flatMap((entries) => entries.map(({ secretId }) => secretId)))];
  if (candidateIds.length) {
    const retainedSecrets = await db.select({ id: companySecrets.id }).from(companySecrets)
      .where(and(eq(companySecrets.companyId, companyId), inArray(companySecrets.id, candidateIds), ne(companySecrets.status, "deleted")));
    const existing = new Set(retainedSecrets.map(({ id }) => id));
    for (const [origin, candidates] of retiredCandidates) {
      const runtime = result.get(origin)!.environment;
      const current = byRoutine.get(origin.originId!)?.env;
      const env = { ...runtime.env };
      for (const { key, secretId } of candidates) {
        if (existing.has(secretId)) continue;
        // A deleted company secret cannot be restored from a pinned revision.
        // Use an operator's repair for this key while preserving other pins.
        const replacement = current?.[key];
        if (replacement === undefined) delete env[key];
        else env[key] = replacement;
      }
      runtime.env = env;
    }
  }
  return result;
}

export async function readRoutineExecutionEnvironments<T extends RoutineExecutionOrigin>(
  db: Pick<Db, "select">,
  companyId: string,
  origins: readonly T[],
) {
  const selected = await readRoutineExecutionEnvironmentsWithSource(db, companyId, origins);
  return new Map([...selected].map(([origin, value]) => [origin, value.environment]));
}

export async function readRoutineExecutionEnvironmentsForLaunch<T extends RoutineExecutionOrigin>(
  db: Pick<Db, "select">,
  companyId: string,
  origins: readonly T[],
) {
  const selected = await readRoutineExecutionEnvironmentsWithSource(db, companyId, origins);
  return new Map([...selected].map(([origin, value]) => [origin, {
    ...value.environment,
    // Only a routine row that was read is a live source the dispatch fence can
    // re-check. An origin whose routine row is absent consumed no routine env;
    // naming it would make the fence report churn on every preparation.
    liveRoutineId: value.pinnedRevision || !value.routineRowFound ? null : value.environment.routineId,
  }]));
}

export async function readRoutineExecutionEnvironment(
  db: Pick<Db, "select">,
  companyId: string,
  issueContext: RoutineExecutionOrigin | null,
) {
  const origin = issueContext
    ? (await readRoutineExecutionEnvironments(db, companyId, [issueContext])).get(issueContext) : undefined;
  return origin ?? { routineId: null, env: null, responsibleUserId: null };
}

export async function readRoutineExecutionEnvironmentForLaunch(
  db: Pick<Db, "select">,
  companyId: string,
  issueContext: RoutineExecutionOrigin | null,
): Promise<RoutineExecutionEnvironment & { liveRoutineId?: string | null }> {
  const origin = issueContext
    ? (await readRoutineExecutionEnvironmentsForLaunch(db, companyId, [issueContext])).get(issueContext) : undefined;
  return origin ?? { routineId: null, env: null, responsibleUserId: null, liveRoutineId: null };
}
