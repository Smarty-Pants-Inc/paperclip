import { createHash } from "node:crypto";
import { and, desc, eq, ne, sql } from "drizzle-orm";
import { agentConfigRevisions, heartbeatRuns, runIdentityContexts, type Db } from "@paperclipai/db";
import { DEFAULT_TRUST_PRESET, isUuidLike, LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { GENERATED_RUNTIME_ENVIRONMENT_KEYS, PROVIDER_CREDENTIAL_ENVIRONMENT_KEYS } from "../../vendor/paperclip-runner/index.js";
import { AI_AUTH_ENV_KEYS } from "../ai-connection-runtime.js";
import type { EffectiveRunConfigSecretManifestEntry } from "../effective-run-config-fingerprints.js";
import { stableHash } from "../tool-catalog-hash.js";
import { EXECUTION_REVIEW_PARTICIPANT_RECOVERY_WAKE_REASON } from "./run-state.js";
import type { NativeRuntimeContextSnapshot } from "../../vendor/paperclip-runner/index.js";
import { sameModelRoute } from "./model-route.fork.js";
import type { EffectiveRunSessionConfigCategory } from "./workspaces.js";

/**
 * Fork: a change of settings starts the PROCESS anew, never the CONVERSATION (Pi).
 *
 * The comparison of settings decides only whether the next turn needs a new process, which then has the new values, notes,
 * tools and skills. A saved conversation ends only for a reason on this closed list. Everything that is not on it keeps the
 * conversation. A new entry takes a conversation away from the people and agents who work in it, so it needs the
 * organization's own yes, not only a reviewer's.
 *
 * 1. Another company, agent or task; the conversation was reset; the person or the wake asks for a new session; the last
 *    run's content was deleted.
 *    WHY: it is another conversation, or somebody decided that this one is over, or its content must not be used again.
 *    WHERE: the task session's own key, shouldResetTaskSessionForWake, runContentDeleted.
 * 2. Another person than the one it answers to.
 *    WHY: it can hold what was read with the first person's own access.
 *    WHERE: on a managed account managedAiTaskSessionCompatible, word for word as before this rule, which keeps nothing
 *    without its yes. On every account samePerson below: a change of settings keeps the conversation only for the one person
 *    its last run acted for. For another person it ends, as before; where nothing differs it goes on, as before. A run that
 *    a timer or the server started acts for the person responsible for the task, or for the agent, so that person's next
 *    message goes on. Only a run for whom nobody at all could be found differs from every person.
 *    An assignment is stricter, on every adapter: for another person it ends the conversation, whatever else is the same
 *    (assignedToAnotherPerson below).
 * 3. Another AI account: another login, key, address or route.
 *    WHY: the provider keeps the thread for the account and the program that wrote it. Another model or effort on the same
 *    route and login continues it: Pi opens the saved file and switches before the turn starts.
 *    ONE EXCEPTION: after a refusal the server itself moves a task's conversation to another connection that the company
 *    shares, by the company's own list (model-after-refusal.fork.ts). A person's change of account ends it as before.
 *    WHERE: the account and sameModelRoute below, taskSessionCredentialCompatible, the category `adapter`, and the model
 *    rule in session-preparation.ts (a name Pi cannot switch to).
 * 4. Another working folder or another environment.
 *    WHY: the conversation speaks about files and processes that are not there.
 *    WHERE: the category `environment` (only a proved change of how the same sandbox is made can differ: sandbox-settings.fork.ts);
 *    and the native check of the folder itself (sameWorkspaceScope and the remote root in
 *    native-session-resume.ts). The category `workspaceConfig` holds no folder, only settings: the mode, the project's policy
 *    and the task's own workspace settings. When one of them changes the folder is chosen as for a new conversation, and the
 *    saved one goes on only if it is the same folder, whatever project the task lies in now. The category `issueOverrides`,
 *    the task's own choice of agent settings, stays strict with them.
 * 5. The agent's trust level goes to or from low trust; and any change of settings while it is, or its last run was, low trust.
 *    WHY: a low-trust run reads raw, unreviewed input. That text must not reach a run with more rights, and a change of
 *    settings can give the same conversation more rights.
 *    WHERE: trustReset and keptCategories below.
 * 6. The native layer cannot prove the saved checkpoint (identity, thread, cursor, copy).
 *    WHY: a thread that cannot be proven may be another one, or lack a turn. It is refused, never guessed.
 *    WHERE: rebindNativeSessionCheckpoint, which stays strict in everything but the settings themselves.
 */
const CATEGORIES_THAT_KEEP = ["instructions", "secrets", "envBindings", "runtimeSkills", "agentRuntimeConfig", "adapterConfig", "workspaceConfig"] as const;
/** The rule before this one: an edit of the agent's instructions alone keeps the conversation. */
const CATEGORIES_THAT_KEPT_BEFORE = ["instructions"] as const;
export type KeptSettingsCategory = (typeof CATEGORIES_THAT_KEEP)[number] | "environment";
/** A change of one of these ends the conversation. Only the environment has an exception (no. 4). */
export type StrictSettingsCategory = Exclude<EffectiveRunSessionConfigCategory, (typeof CATEGORIES_THAT_KEEP)[number]>;

/** Read once, when the server starts. `off` gives back the rule before this one, with its exact-match replays. */
export const CONVERSATION_KEEP_RULE_ENV = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE";
const ruleIsOn = !/^(?:off|false|0|no)$/i.test((process.env[CONVERSATION_KEEP_RULE_ENV] ?? "").trim());
export function conversationKeepRuleIsOn() { return ruleIsOn; }

export const PERSON_RESET_REASON = "another person works on this task now";
export const TRUST_RESET_REASON = "the agent's trust level changed";
export const PROVIDER_RESET_REASON = "the agent now uses another AI provider";
/** The server began it, after a saved conversation that could not go on. session-continuity.ts names the cause where it knows one. */
export const SERVER_RESET_REASON = "the saved conversation could not be continued";
export const PROGRAM_RESET_REASON = "the agent runs on another program";
export const FOLDER_RESET_REASON = "the task now works in another folder";

/** Why a new conversation had to begin, in one plain line for the person who reads it in the chat or task. */
export function resetReasonForPerson(input: {
  wake: { forceFresh: boolean; byServer: boolean; reason: unknown; workspaceSelectionChanged: boolean; /** Why a person's Retry began anew. */ retry?: string | null }; contentDeleted: boolean; reset: boolean;
  decision: Omit<ConversationKeepDecision, "lastRun">; modelChanged: boolean; assignedToAnother: boolean;
  credentialCompatible: boolean; changedCategories: readonly string[];
}): string | null {
  const { wake, decision, changedCategories } = input;
  if (!input.reset) return null;
  if (wake.workspaceSelectionChanged) return "the task workspace selection changed";
  if (input.contentDeleted) return "the previous run's content was deleted";
  if (decision.trustReset) return TRUST_RESET_REASON;
  if (wake.reason === "execution_approval_requested" || wake.reason === EXECUTION_REVIEW_PARTICIPANT_RECOVERY_WAKE_REASON) return "a review of this task began anew";
  // The server asks for one too: after a saved conversation that the provider or its program refused.
  if (wake.forceFresh) return wake.retry ? wake.retry : wake.byServer ? SERVER_RESET_REASON : "a new session was asked for";
  if (input.assignedToAnother) return PERSON_RESET_REASON;
  // Another person or managed account has a reason of its own (nameCredentialIdentityReset).
  if (!input.credentialCompatible) return null;
  if (!decision.samePerson) return PERSON_RESET_REASON;
  if (changedCategories.includes("environment")) return "the agent now works in another environment";
  if (changedCategories.includes("issueOverrides")) return "the task's own agent settings changed";
  if (changedCategories.includes("adapter")) return PROGRAM_RESET_REASON;
  if (!decision.sameProvider || decision.providerReset) return PROVIDER_RESET_REASON;
  if (input.modelChanged) return "the agent's model changed";
  if (decision.lowTrust) return "the settings of an agent that reads unreviewed input changed";
  if (decision.sameAccount === false) return "the agent's AI account changed";
  return "the saved conversation could not be matched with the agent's settings";
}

type Trust = "standard" | "low";
/** Saved with the task session by the run that wrote it. `runId` ties it to that save: a server from before it existed can
 * carry the field through its own save, and the field then says nothing about that server's run. */
export type SavedConversationIdentity = { runId: string; trust: Trust; account: string; person: string | null;
  /** Only to tell the agent when it changed; it decides nothing. */
  reasoningLevel?: string | null };
const MANAGED_ACCOUNT = "managed";

const text = (value: unknown) => typeof value === "string" && value.trim().length > 0 ? value : null;

/** A low-trust run always records its policy on the run (resolveAndRetainRunTrustPreset). */
export function trustOfRunContext(context: unknown): Trust {
  const policy = parseObject(parseObject(context).executionPolicy), authorization = parseObject(policy.authorizationPolicy);
  const presets = [policy.trustPreset, authorization.trustPreset, parseObject(policy.reviewPreset).id, parseObject(authorization.reviewPreset).id];
  // An unknown preset is no proof of standard trust.
  return presets.some(preset => preset !== undefined && preset !== null && preset !== DEFAULT_TRUST_PRESET)
    || presets.includes(LOW_TRUST_REVIEW_PRESET) || authorization.trustBoundary != null ? "low" : "standard";
}

/** The route a run gets from its environment's variables: one gateway login for several providers. */
const ROUTE_KEY = "PAPERCLIP_AI_PROVIDER_KEY", ROUTE_URL = "PAPERCLIP_AI_PROVIDER_URL";

export function isAccountKey(key: string) {
  if (key === ROUTE_KEY || key === ROUTE_URL) return true;
  // A GitHub token in the environment is the agent's tool, not its model account.
  return !GENERATED_RUNTIME_ENVIRONMENT_KEYS.has(key) && ((AI_AUTH_ENV_KEYS as readonly string[]).includes(key)
    || (PROVIDER_CREDENTIAL_ENVIRONMENT_KEYS.includes(key) && !/^(?:GH_|GITHUB_|PAPERCLIP_GIT_)/.test(key)));
}

/** The model account's own secrets among a run's secrets. The binding's row id is not part of an account: a save of the same
 * settings replaces the rows. */
function accountSecrets(manifest: unknown) {
  const entries = new Map<string, unknown[]>();
  for (const value of Array.isArray(manifest) ? manifest : []) {
    const entry = parseObject(value), key = text(entry.envKey);
    // A new version of the route's key is a new key of the same login; the provider's own login did not change.
    if (key === ROUTE_KEY) entries.set(key, [key, entry.secretId ?? null]);
    else if (key && isAccountKey(key)) entries.set(key, [key, entry.secretId ?? null, entry.version ?? null, entry.provider ?? null, entry.providerVersionRef ?? null]);
  }
  return entries;
}

function accountVariables(env: unknown, secrets: ReadonlyMap<string, unknown>) {
  return Object.entries(parseObject(env)).filter(([key, value]) => isAccountKey(key) && !secrets.has(key) && value !== "" && value != null)
    .map(([key, value]) => [key, createHash("sha256").update(JSON.stringify(value)).digest("hex")]);
}

/** Where a managed account sends its requests. Its list of models is not part of it: a longer list is the same login. */
function destination(routing: unknown) {
  const { models: _models, ...route } = parseObject(routing);
  return Object.keys(route).length ? `:${stableHash(route)}` : "";
}

/** Which model account the run uses. A managed account has its own identity on the task session (paperclipAiCredentialIdentity). */
function accountOf(input: { managed: boolean; routing: unknown; env: unknown; manifest: unknown }) {
  if (input.managed) return MANAGED_ACCOUNT + destination(input.routing);
  const secrets = accountSecrets(input.manifest);
  return createHash("sha256").update(JSON.stringify([...secrets.values(), ...accountVariables(input.env, secrets)]
    .sort((a, b) => String(a[0]).localeCompare(String(b[0]))))).digest("hex") + destination(input.routing);
}

export function conversationIdentityOf(input: {
  runId: string; person: string | null; context: unknown; managed: boolean; routing: unknown; env: unknown; manifest: unknown; reasoningLevel: unknown;
}): SavedConversationIdentity {
  return { runId: input.runId, person: input.person, trust: trustOfRunContext(input.context), account: accountOf(input), reasoningLevel: text(input.reasoningLevel) };
}

function readSavedIdentity(value: unknown, lastRunId: string | null): SavedConversationIdentity | null {
  const saved = parseObject(value);
  return lastRunId && saved.runId === lastRunId && (saved.trust === "standard" || saved.trust === "low") && text(saved.account)
    && (saved.person === null || text(saved.person))
    ? saved as SavedConversationIdentity : null;
}

/** What the saved conversation's last run was started with, from the run's own record. No value of a secret is in it. */
export type LastRunRecord = {
  /** Everyone the run acted for: at its launch, now, and after each accepted steering. Null is nobody in particular. */
  persons: (string | null)[];
  executionPolicy: unknown; manifest: unknown; agentEnvFingerprint: string | null; provider: string | null; acpxAgent?: string | null;
  skills: NativeRuntimeContextSnapshot["skills"] | null; connectionInstructions: { text: string } | null; hasRuntimeContext: boolean;
};

async function readLastRun(db: Pick<Db, "select">, input: { companyId: string; agentId: string; runId: string }): Promise<LastRunRecord | null> {
  const context = sql`${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,runtimeContext}'`;
  const [row] = await db.select({
    person: heartbeatRuns.responsibleUserId,
    launchedFor: sql<{ responsibleUserId?: string | null } | null>`${heartbeatRuns.contextSnapshot} -> 'paperclipSecretIdentity'`,
    // Read as nativeSessionLineage reads them (managed-ai-session-personal-use.ts): the identity the run opened with is the latest one
    // that is no steering. A run that follows another person's begins with theirs, a moment before its own instruction replaces it.
    actedFor: sql<(string | null)[]>`array(select context.responsible_user_id from ${runIdentityContexts} context
      where context.company_id = ${input.companyId}::uuid and context.run_id = ${input.runId}::uuid
        and ((context.cause = 'steering' and context.status = 'accepted') or context.id = ${heartbeatRuns.activeIdentityContextId}
          or context.revision = (select max(opening.revision) from ${runIdentityContexts} opening where opening.company_id = context.company_id
            and opening.run_id = context.run_id and opening.cause <> 'steering')))`,
    executionPolicy: sql<unknown>`${heartbeatRuns.contextSnapshot} -> 'executionPolicy'`,
    manifest: sql<unknown>`${heartbeatRuns.contextSnapshot} #> '{paperclipSecrets,manifest}'`,
    agentEnvFingerprint: sql<string | null>`${heartbeatRuns.contextSnapshot} #>> '{paperclipHeldConfiguration,agentEnvFingerprint}'`,
    provider: sql<string | null>`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,provider,kind}'`,
    acpxAgent: sql<string | null>`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,provider,agent}'`,
    skills: sql<LastRunRecord["skills"]>`${context} -> 'skills'`,
    connectionInstructions: sql<LastRunRecord["connectionInstructions"]>`${context} -> 'connectionInstructions'`,
    hasRuntimeContext: sql<boolean>`coalesce(jsonb_typeof(${context}) = 'object', false)`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId)));
  if (!row) return null;
  const { person, launchedFor, actedFor, ...record } = row;
  return { ...record, persons: [person, ...(launchedFor ? [launchedFor.responsibleUserId ?? null] : []), ...actedFor] };
}

/** Whether this run is an assignment for another person than the saved conversation's last run acted for. A run that repeats an
 * unfinished assignment counts as one: a Retry, or the next try after a wait, has a wake reason of its own. For every adapter,
 * whatever the switch above says. A last run that cannot be read is nobody's. */
export async function assignedToAnotherPerson(db: Pick<Db, "select">, input: { companyId: string; agentId: string;
  lastRunId: string | null; person: string | null; wakeReason: unknown; repeats: unknown }): Promise<boolean> {
  const { companyId, agentId, lastRunId } = input;
  let assigned = input.wakeReason === "issue_assigned";
  for (let id = input.repeats, steps = 0; !assigned && typeof id === "string" && isUuidLike(id) && steps < 32; steps++) {
    const [earlier] = await db.select({ reason: sql<unknown>`${heartbeatRuns.contextSnapshot} ->> 'wakeReason'`,
      repeats: sql<unknown>`coalesce(${heartbeatRuns.retryOfRunId}::text, ${heartbeatRuns.contextSnapshot} ->> 'previousRunId')` }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, id), ne(heartbeatRuns.status, "succeeded")));
    assigned = earlier?.reason === "issue_assigned";
    id = earlier?.repeats;
  }
  if (!assigned) return false;
  const lastRun = lastRunId ? await readLastRun(db, { companyId, agentId, runId: lastRunId }) : null;
  return !lastRun?.persons.every(person => person === input.person);
}

/** The agent's own variables when the last run was admitted, if they can be proven: today's, or those of a saved revision, with
 * exactly the sum that the run recorded. A revision whose value was masked has another sum and proves nothing. */
async function agentEnvOfLastRun(db: Db, input: { companyId: string; agentId: string; agentEnv: unknown }, lastRun: LastRunRecord) {
  if (!lastRun.agentEnvFingerprint) return null;
  if (lastRun.agentEnvFingerprint === stableHash(input.agentEnv ?? null)) return parseObject(input.agentEnv);
  const revisions = await db.select({
    before: sql<unknown>`${agentConfigRevisions.beforeConfig} #> '{adapterConfig,env}'`,
    after: sql<unknown>`${agentConfigRevisions.afterConfig} #> '{adapterConfig,env}'`,
  }).from(agentConfigRevisions).where(and(eq(agentConfigRevisions.companyId, input.companyId), eq(agentConfigRevisions.agentId, input.agentId)))
    .orderBy(desc(agentConfigRevisions.createdAt)).limit(20);
  const found = revisions.flatMap(revision => [revision.before, revision.after]).find(env => stableHash(env ?? null) === lastRun.agentEnvFingerprint);
  return found === undefined ? null : parseObject(found);
}

/** For a session saved before its identity was: the same account only if the last run's own record shows it. Null when the
 * record cannot tell; the conversation then ends as it did before the rule. */
async function sameAccountByRecord(db: Db, input: { companyId: string; agentId: string; managed: boolean; storedManagedIdentity: boolean;
  env: unknown; manifest: unknown; agentEnv: unknown }, lastRun: LastRunRecord): Promise<boolean | null> {
  if (input.managed || input.storedManagedIdentity) return input.managed && input.storedManagedIdentity;
  const now = accountSecrets(input.manifest), then = accountSecrets(lastRun.manifest);
  if (JSON.stringify([...now].sort()) !== JSON.stringify([...then].sort())) return false;
  // A plain key leaves no trace on the run but the sum of the agent's whole environment.
  const envThen = await agentEnvOfLastRun(db, input, lastRun), envNow = parseObject(input.agentEnv);
  // The route's address comes from the environment, whose own variables left no trace on the run; its key is compared above.
  if (!envThen || !accountVariables(input.env, now).every(([key]) => key === ROUTE_URL || Object.hasOwn(envNow, String(key)))) return null;
  const plain = (env: Record<string, unknown>) => JSON.stringify(accountVariables(env, now).sort());
  return plain(envThen) === plain(envNow);
}

export type ConversationKeepDecision = {
  keptCategories: readonly KeptSettingsCategory[]; lastRun: LastRunRecord | null;
  trustReset: boolean; providerReset: boolean; samePerson: boolean; lowTrust: boolean; sameAccount: boolean | null; sameProvider: boolean;
  /** Undefined where the saved session does not say it. */
  savedReasoningLevel?: string | null;
  /** Identity permission only. The caller must also reproduce the saved settings. */
  canRefreshAntigravity?: boolean;
};

/**
 * Which changed categories of settings keep this saved Pi conversation, and whether a change of trust ends it.
 * Reads the published run when settings differ or the saved identity is missing. A session saved without it
 * may need the agent's settings history too. A later pinned stall has its own record of who took part.
 */
export async function decideConversationKeep(db: Db, input: {
  companyId: string; agentId: string; lastRunId: string | null; settingsDiffer: boolean; sameModelRule: boolean; antigravity?: boolean;
  /** Only for a proven continuation of a cancelled stall, whose turn is newer than the task row. */
  stalledWriterId?: string;
  storedModel: string | null; configuredModel: string | null;
  /** taskSessionCredentialCompatible: the saved conversation may continue for this person on this managed account. */
  credentialCompatible: boolean; savedIdentity: unknown; storedManagedIdentity: boolean; current: SavedConversationIdentity;
  managed: boolean; env: unknown; manifest: readonly EffectiveRunConfigSecretManifestEntry[] | undefined; agentEnv: unknown;
  /** The server's own step to another connection after a refusal: the one exception of no. 3. */
  movedByServer?: boolean;
  /** The last run's environment fingerprint was reproduced by changing only sandbox creation settings. */
  sandboxChange?: boolean;
}): Promise<ConversationKeepDecision> {
  if (!ruleIsOn) return { keptCategories: CATEGORIES_THAT_KEPT_BEFORE, lastRun: null, trustReset: false, providerReset: false, samePerson: true, lowTrust: false, sameAccount: true, sameProvider: true };
  const saved = readSavedIdentity(input.savedIdentity, input.lastRunId);
  const lastRun = input.lastRunId && (!saved || input.settingsDiffer)
    ? await readLastRun(db, { companyId: input.companyId, agentId: input.agentId, runId: input.lastRunId }) : null;
  const savedTrust = saved?.trust ?? (lastRun ? trustOfRunContext(lastRun) : null);
  const sameAccount = input.movedByServer || (saved ? saved.account === input.current.account : lastRun && await sameAccountByRecord(db, input, lastRun));
  const sameProvider = input.antigravity
    ? lastRun?.provider === "acpx" && lastRun.acpxAgent === "antigravity" && lastRun.hasRuntimeContext
    : lastRun === null || lastRun.provider === null || lastRun.provider === "pi_rpc";
  const lowTrust = savedTrust === "low" || input.current.trust === "low";
  // The run's own record goes first: somebody can have steered into it after the row's field was written. Two runs for nobody
  // in particular had no person's own access either.
  // The published row still owns the saved settings, account and trust. The pinned turn owns the
  // people it acted for, including steering that the earlier publication could not have seen.
  const people = input.stalledWriterId
    ? (await readLastRun(db, { companyId: input.companyId, agentId: input.agentId, runId: input.stalledWriterId }))?.persons
    : lastRun?.persons;
  const samePerson = people ? people.every(person => person === input.current.person)
    : !input.stalledWriterId && saved?.person === input.current.person;
  const everyCategory = input.credentialCompatible && samePerson && savedTrust === "standard" && !lowTrust && sameAccount === true && sameProvider && input.sameModelRule;
  return {
    // Unlike Pi, never forgive the entire adapter category on an ACPX session.
    canRefreshAntigravity: input.antigravity && everyCategory,
    keptCategories: input.antigravity ? [] : !everyCategory ? CATEGORIES_THAT_KEPT_BEFORE : input.sandboxChange ? [...CATEGORIES_THAT_KEEP, "environment"] : CATEGORIES_THAT_KEEP,
    providerReset: !sameModelRoute(input.storedModel, input.configuredModel),
    trustReset: savedTrust !== null && savedTrust !== input.current.trust,
    lastRun, samePerson, lowTrust, sameAccount, sameProvider, savedReasoningLevel: saved?.reasoningLevel,
  };
}
