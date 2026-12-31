import { isDeepStrictEqual } from "node:util";
import { and, asc, eq, inArray, is, isNotNull } from "drizzle-orm";
import { PgTransaction } from "drizzle-orm/pg-core";
import { agents, issues, type Db } from "@paperclipai/db";
import { forbidden, type HttpError } from "../errors.js";
import { logActivityAfterCommit } from "./activity-log.js";
import { authorizationService, primaryAgentProtectionOwners, type AuthorizationActor } from "./authorization.js";
import { PI_TASK_LEVEL_KEYS } from "./native-runtime/provider-profile.js";

type Task = typeof issues.$inferSelect;
type DbOrTx = Db | Parameters<Parameters<Db["transaction"]>[0]>[0];

/** What a task may always choose for its agent: the model and the reasoning level. `thinking` is the level of
 * pi_local and `variant` that of opencode_local. */
const MODEL_AND_LEVEL = new Set<string>(["model", ...PI_TASK_LEVEL_KEYS, "thinking", "variant"]);

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/**
 * Splits a task's settings into the model and level, and everything else: by the name of its field in `others`, and in
 * the shape it has on the task in `rest`.
 */
function splitSettings(settings: unknown) {
  const modelAndLevel: Record<string, unknown> = {}, rest: Record<string, unknown> = {}, config: Record<string, unknown> = {};
  const others = new Map<string, unknown>();
  const values = settings === null || settings === undefined ? {} : isRecord(settings) ? settings : { assigneeAdapterOverrides: settings };
  for (const [key, value] of Object.entries(values)) {
    if (key !== "adapterConfig" || !isRecord(value)) {
      if (value === undefined || (key === "adapterConfig" && value === null)) continue;
      others.set(key, value);
      rest[key] = value;
      continue;
    }
    for (const [name, setting] of Object.entries(value)) {
      if (setting === undefined) continue;
      if (MODEL_AND_LEVEL.has(name) && (setting === null || typeof setting === "string")) modelAndLevel[name] = setting;
      else {
        others.set(`adapterConfig.${name}`, setting);
        config[name] = setting;
      }
    }
  }
  if (Object.keys(config).length > 0) rest.adapterConfig = config;
  return { modelAndLevel, others, rest };
}

/**
 * A choice of a main agent holds the agent's row until it is saved. A write that leaves other settings on a task of the
 * agent takes the lock of the task's foreign key first, so that either this read sees the choice or the choice sees them.
 */
async function awaitChoiceOfMainAgent(db: DbOrTx, companyId: string, agentId: string) {
  if (!is(db, PgTransaction)) return;
  await db.select({ id: agents.id }).from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId))).for("key share");
}

/** Counts the owners that the protection counts: settings must not wait for a suspended or pending person to come back. */
async function isMainAgent(db: DbOrTx, companyId: string, agentId: string) {
  return (await primaryAgentProtectionOwners(db, companyId, agentId)).length > 0;
}

/** Whoever may change a main agent's own settings may also choose any setting of its tasks. */
async function mayChooseEverySetting(db: DbOrTx, actor: AuthorizationActor, companyId: string, agentId: string) {
  // A run without a person chooses every setting only for its own agent, or for one that is nobody's main agent.
  if (actor.type === "agent" && !actor.onBehalfOfUserId?.trim()) {
    return actor.agentId === agentId || !(await isMainAgent(db, companyId, agentId));
  }
  return !(await authorizationService(db).decidePrimaryAgentControl({ actor, action: "agent_config:update", companyId, agentId }));
}

/**
 * The refusal of a request that sets a task's settings, or null. On a task that a person's main agent holds once the
 * request is saved, others choose the model and the reasoning level; the rest stays as it is. Every road that saves
 * settings from a request asks this, under the task's lock when the task exists.
 */
export async function taskSettingsRefusal(db: DbOrTx, input: {
  actor: AuthorizationActor;
  companyId: string;
  /** The agent that holds the task after the request. */
  agentId: string | null | undefined;
  /** The settings that would be saved. Undefined when the request carries none. */
  settings: unknown;
  /** The task as it is now, unless it is new. */
  task?: Pick<Task, "assigneeAgentId" | "assigneeAdapterOverrides">;
}): Promise<HttpError | null> {
  if (!input.agentId || input.settings === undefined) return null;
  const next = splitSettings(input.settings).others;
  // Settings from the time of another holder are no choice for this one, so repeating them is not leaving them alone.
  const current = splitSettings(input.task?.assigneeAgentId === input.agentId ? input.task.assigneeAdapterOverrides : null).others;
  const fields = [...new Set([...next.keys(), ...current.keys()])]
    .filter((field) => !isDeepStrictEqual(next.get(field), current.get(field))).sort();
  if (fields.length === 0) return null;
  await awaitChoiceOfMainAgent(db, input.companyId, input.agentId);
  if (await mayChooseEverySetting(db, input.actor, input.companyId, input.agentId)) return null;
  return forbidden(`The owner of this main agent chooses these settings of its tasks: ${fields.join(", ")}. You can choose the model and the reasoning level.`,
    { code: "main_agent_task_settings", fields });
}

/**
 * What to save with a new holder when the request itself carries no settings: a person's main agent keeps only the
 * model and the reasoning level of an earlier holder, whoever moves the task. Every road that gives an existing task
 * to an agent asks this in its own transaction, with the task as it stands under its lock, and saves the result.
 */
export async function settingsForNewHolder(tx: DbOrTx, input: {
  task: Pick<Task, "id" | "companyId" | "assigneeAgentId" | "assigneeAdapterOverrides">;
  agentId: string | null | undefined;
  actor: { agentId?: string | null; userId?: string | null; runId?: string | null };
}): Promise<Partial<Pick<Task, "assigneeAdapterOverrides">>> {
  const { task, agentId } = input;
  if (!agentId || agentId === task.assigneeAgentId || splitSettings(task.assigneeAdapterOverrides).others.size === 0) return {};
  await awaitChoiceOfMainAgent(tx, task.companyId, agentId);
  return await isMainAgent(tx, task.companyId, agentId) ? takeOffOtherSettings(tx, { ...input, agentId }) : {};
}

/**
 * The tasks of an agent that carry more than a model and a reasoning level, under their locks. Every choice of a main
 * agent asks this before it locks the agent: a task is locked before its agent, as when an agent gets a task.
 */
export async function lockTasksWithOtherSettings(tx: DbOrTx, companyId: string, agentId: string) {
  const held = and(eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId), isNotNull(issues.assigneeAdapterOverrides));
  const ids = (await tx.select({ id: issues.id, settings: issues.assigneeAdapterOverrides }).from(issues).where(held))
    .filter((task) => splitSettings(task.settings).others.size > 0).map((task) => task.id);
  if (ids.length === 0) return [];
  return tx.select({ id: issues.id, companyId: issues.companyId, assigneeAdapterOverrides: issues.assigneeAdapterOverrides })
    .from(issues).where(and(held, inArray(issues.id, ids))).orderBy(asc(issues.id)).for("no key update");
}

/**
 * A person gets this agent as their main agent: its tasks, closed ones too, keep only the model and the reasoning level.
 * Every road that saves such a choice asks this in its transaction, while it holds the agent's row.
 */
export async function settingsForNewMainAgent(tx: DbOrTx, companyId: string, agentId: string) {
  for (const task of await lockTasksWithOtherSettings(tx, companyId, agentId)) {
    // Everyone who reads the task reads the line, and whose choice it was is theirs. It names no person.
    const patch = await takeOffOtherSettings(tx, { task, agentId, actor: {} });
    if (Object.keys(patch).length > 0) await tx.update(issues).set({ ...patch, updatedAt: new Date() }).where(eq(issues.id, task.id));
  }
}

async function takeOffOtherSettings(tx: DbOrTx, input: {
  task: Pick<Task, "id" | "companyId" | "assigneeAdapterOverrides">;
  agentId: string;
  actor: { agentId?: string | null; userId?: string | null; runId?: string | null };
}): Promise<Partial<Pick<Task, "assigneeAdapterOverrides">>> {
  const { task, agentId, actor } = input;
  const { modelAndLevel, others, rest } = splitSettings(task.assigneeAdapterOverrides);
  if (others.size === 0) return {};
  await logActivityAfterCommit(tx as Db, {
    companyId: task.companyId,
    actorType: actor.agentId ? "agent" : actor.userId ? "user" : "system",
    actorId: actor.agentId ?? actor.userId ?? "issue_service",
    agentId: actor.agentId ?? null,
    runId: actor.runId ?? null,
    action: "issue.earlier_settings_removed",
    entityType: "issue",
    entityId: task.id,
    // What stood there stays readable, so that a person can put it back. The log masks values by the names of their
    // fields, so they keep the shape they had on the task.
    details: { message: "The settings chosen for this task were taken off, because a person's main agent has it now. Please choose them again if you still want them.",
      fields: [...others.keys()].sort(), settings: rest, assigneeAgentId: agentId },
  });
  return { assigneeAdapterOverrides: Object.keys(modelAndLevel).length > 0 ? { adapterConfig: modelAndLevel } : null };
}
