import { isDeepStrictEqual } from "node:util";
import { issueChatSelection, type IssueChatSelection } from "@paperclipai/shared";
import { agents, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { assertAgentTaskModelPolicy, hasPiTaskModelChoice } from "../adapters/pi-model-selection.js";
import { piSelectionEnvironment } from "./pi-selection-environment.js";
import { validatePiTaskSelection } from "./pi-selection-eligibility.js";
import { conflict, forbidden, unprocessable } from "../errors.js";

// Only the board handler and an authenticated Retry intent set this key.
// In particular, no actor field in a plug-in's JSON patch is a click.
export const personPickUser = Symbol("personPickUser");

type Chooser = {
  conversationAgentId?: string | null;
  conversationUserId?: string | null;
  responsibleUserId?: string | null;
};

type Overrides = Record<string, unknown> | null;
type PickIssue = Chooser & { assigneeAdapterOverrides?: Overrides };

export function assertPersonMayPick(issue: Chooser, userId: string | null | undefined) {
  const chat = !!issue.conversationAgentId;
  const chooser = chat ? issue.conversationUserId : issue.responsibleUserId;
  if (userId && userId === chooser) return;
  const message = chat
    ? "Only the owner of this chat can choose its model and connection."
    : chooser
      ? "Only the person responsible for this task can choose its model and connection."
      : "This task needs a responsible person before a model, level or connection can be chosen.";
  throw forbidden(message, { code: "person_pick_not_allowed" });
}

export function assertChatSelection(saved: Overrides, expected: IssueChatSelection) {
  if (!isDeepStrictEqual(issueChatSelection(saved), issueChatSelection(expected))) {
    throw conflict("The chat's model, reasoning level or connection changed. Nothing was sent. Check the settings and send again.",
      { code: "chat_selection_changed" });
  }
}

export function rejectClientPickRecord(overrides: Overrides | undefined) {
  if (overrides && Object.hasOwn(overrides, "personPick")) {
    throw unprocessable("The server records who chose the model. Omit personPick.", { code: "person_pick_read_only" });
  }
}

function hasPersonPick(saved: Overrides) {
  const record = saved?.personPick as { act?: unknown } | undefined;
  return record?.act === "pick" || saved?.aiConnection != null;
}

/** Check before other preflights and again on the row locked by the write.
 * Overrides replace the entire object: an omitted field can be a clear. */
export function assertPickWrite(issue: PickIssue, submitted: Overrides, userId: string | null | undefined) {
  rejectClientPickRecord(submitted);
  const saved = issue.assigneeAdapterOverrides ?? null;
  const previous = issueChatSelection(saved);
  const next = issueChatSelection(submitted);
  const changed = !isDeepStrictEqual(previous, next);
  if (userId && issue.conversationAgentId) assertPersonMayPick(issue, userId);
  if (!changed) return false;
  if (!userId && hasPersonPick(saved)) {
    throw forbidden("Only a person can change or clear this model choice.", { code: "person_pick_locked" });
  }
  // A partial preflight may not project task responsibility. The writer
  // always supplies it, including an explicit null for an unowned task.
  if (issue.conversationAgentId || submitted?.aiConnection != null || hasPersonPick(saved)
    || (userId && issue.responsibleUserId !== undefined)) {
    assertPersonMayPick(issue, userId);
  }
  return true;
}

type SelectionTarget = PickIssue & {
  id?: string;
  companyId: string;
  assigneeAgentId?: string | null;
  projectId?: string | null;
  executionPolicy?: unknown;
  executionWorkspaceSettings?: unknown;
};

async function checkSelection(db: Db, issue: SelectionTarget, submitted: Overrides, person: boolean) {
  if (submitted?.aiConnection == null && !hasPiTaskModelChoice(submitted)) return submitted;
  if (!issue.assigneeAgentId) throw unprocessable("Choose an agent before choosing a task model.");
  const [agent] = await db.select({
    id: agents.id, companyId: agents.companyId, role: agents.role, adapterType: agents.adapterType,
    adapterConfig: agents.adapterConfig, runtimeConfig: agents.runtimeConfig, defaultEnvironmentId: agents.defaultEnvironmentId,
  }).from(agents).where(and(eq(agents.companyId, issue.companyId), eq(agents.id, issue.assigneeAgentId)));
  if (!agent) throw unprocessable("The assigned agent is unavailable.");
  if (!person) assertAgentTaskModelPolicy(agent, submitted, issue.id ? "task_reassign" : "task_create");
  return validatePiTaskSelection(db, {
    companyId: issue.companyId, issueId: issue.id, agent, responsibleUserId: issue.responsibleUserId ?? null,
    environmentId: () => piSelectionEnvironment(db, issue, agent),
  }, submitted);
}

/** An omitted override never follows the old assignee. A request may also
 * echo the old settings explicitly. Remove that pick before looking up the
 * new agent's catalog, keeping unrelated options the caller actually sent. */
export function handoffOverrides(saved: Overrides, submitted: Overrides | undefined): Overrides {
  rejectClientPickRecord(submitted);
  if (!submitted) return null;
  if (!hasPersonPick(saved) && submitted.aiConnection == null) return submitted;
  const { aiConnection: _connection, adapterConfig, ...rest } = submitted;
  const config = { ...adapterConfig as Record<string, unknown> };
  for (const key of Object.keys(issueChatSelection(submitted)?.adapterConfig ?? {})) delete config[key];
  if (Object.keys(config).length) rest.adapterConfig = config;
  return Object.keys(rest).length ? rest : null;
}

export async function preparePickWrite(
  db: Db,
  issue: SelectionTarget,
  submitted: Overrides | undefined,
  userId: string | null | undefined,
  reassigned: boolean,
): Promise<Overrides | undefined> {
  if (reassigned) submitted = handoffOverrides(issue.assigneeAdapterOverrides ?? null, submitted);
  if (submitted === undefined) return undefined;
  const baseline = {
    ...issue, responsibleUserId: issue.responsibleUserId ?? null,
    assigneeAdapterOverrides: reassigned ? null : issue.assigneeAdapterOverrides,
  };
  const changed = assertPickWrite(baseline, submitted, userId);
  // The settings PATCH preflights a person's selection. Creation and direct
  // tool/plug-in writes must use that same check, not just a provider label.
  if (changed && (!userId || !issue.id)) submitted = await checkSelection(db, issue, submitted, !!userId);
  const selection = issueChatSelection(submitted);
  const chooser = issue.conversationAgentId ? issue.conversationUserId : issue.responsibleUserId;
  const record = baseline.assigneeAdapterOverrides?.personPick;
  // A handoff itself is never a reset. A new model explicitly chosen for
  // the incoming assignee, unlike the cleared settings, is a person's act.
  const explicitChoice = changed || (!record && selection) || (!reassigned && submitted === null);
  if (userId && userId === chooser && explicitChoice) {
    return { ...submitted, personPick: { act: selection ? "pick" : "reset", userId, at: new Date().toISOString() } };
  }
  if (!changed && record) return { ...submitted, personPick: record };
  return submitted;
}
