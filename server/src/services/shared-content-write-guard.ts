import { and, eq, getTableName, inArray, is, or, Param, SQL, sql, type Table } from "drizzle-orm";
import {
  prepareFurtherDbHandles, aiConnectionPools, companies, companySecretBindings, companySecretProviderConfigs, companySecrets, companySecretVersions, companySkillPolicies,
  companySkillRepositorySnapshots, companySkills, companySkillSourceEntries, companySkillSources, companySkillVersions, connectionGrantMembers, connectionGrants,
  folders, projectSkillSources, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections, toolMcpSkills, toolPolicies, toolProfileBindings,
  toolProfileEntries, toolProfiles, toolStdioCommandTemplates, type Db,
} from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { HttpError } from "../errors.js";
import { mayChangeSharedContent, onlyReports, OWNER_ONLY_SHARED_CONTENT, ownerOnlySharedContentEnabled, sharedContentCaller, sharedContentRefusal } from "./owner-only-shared-content.js";
import { hasAgentAccessConfiguredMarker, readConnectionAccessBoundaries } from "./tool-access/connection-access-boundary.js";

/**
 * The one check for owner-only-shared-content.ts, where the rows are written: on the server's database handle, for every
 * insert, update and delete of the tables below, inside a transaction or not. A new route, tool or service needs no check
 * of its own; what it writes is refused unless an owner or named upkeep writes it.
 *
 * What counts is what the whole company gets, read before the write and again when its transaction is about to commit. A
 * transaction that leaves it as it was passes: a member's own sign-in on a shared connection, a private connection, a
 * status text, rows that are taken out and put back.
 */
type Row = Record<string, any>;
type Tx = Db;
type Rows = Array<Row>;
type Write = { kind: "insert" | "update" | "delete"; table: Table; config: Row };
type Rule = {
  what: string;
  /** What an insert has to say about a row, so that the check knows what the row belongs to. */
  key?: string;
  /** The company of a row that has no company_id. */
  companyOf?: (tx: Tx, rows: Rows) => Promise<string[]>;
  /** Anybody who may change the row may end it. */
  mayEnd?: boolean;
  /** Upkeep that only reports writes here too, within the limits of `onlyReported`. */
  reported?: boolean;
} & (
  /** Each row is shared content by itself: `view` is the part that counts, or null. */
  | { view: (tx: Tx, row: Row, co: Companies) => unknown }
  /** The row belongs to something shared: `within` names it, `state` reads what the company gets of it. */
  | (Belongs & { /** What else the row can change by standing there. */ also?: Belongs[] })
);
type Belongs = { reads: string; within: (tx: Tx, rows: Rows, co: Companies) => Promise<string[]>; state: (tx: Tx, id: string, co: Companies) => Promise<unknown>; /** Anybody who may change it may end it. */ mayEnd?: boolean };
/** The companies that a write's rows stand in, as a rule one. Everything the check reads for it is read in these only. */
type Companies = string[];

const strings = (values: unknown[]) => [...new Set(values.filter((value): value is string => typeof value === "string" && value !== ""))];
const pick = (row: Row, keys: readonly string[]) => Object.fromEntries(keys.map(key => [key, row[key] ?? null]));
const without = (row: Row, keys: readonly string[]) => Object.fromEntries(Object.entries(row).filter(([key]) => !keys.includes(key)));
const canonical = (value: unknown): string => JSON.stringify(value, (_key, part) =>
  part && typeof part === "object" && !Array.isArray(part) && !(part instanceof Date)
    ? Object.fromEntries(Object.entries(part).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)) : part) ?? "null";

// ---- What the whole company gets ----

async function secretState(tx: Tx, named: string[], co: Companies) {
  if (!named.length) return [];
  const secrets = await tx.select().from(companySecrets).where(and(inArray(companySecrets.companyId, co), inArray(companySecrets.id, named))).orderBy(companySecrets.id);
  // A version has no company of its own: it is read through the secrets of this one.
  const ids = secrets.map(secret => secret.id);
  const versions = !ids.length ? [] : await tx.select({ secretId: companySecretVersions.secretId, version: companySecretVersions.version,
    status: companySecretVersions.status, value: companySecretVersions.valueSha256 })
    .from(companySecretVersions).where(inArray(companySecretVersions.secretId, ids)).orderBy(companySecretVersions.secretId, companySecretVersions.version);
  const vaultIds = strings(secrets.map(secret => secret.providerConfigId));
  const vaults = vaultIds.length ? await tx.select().from(companySecretProviderConfigs)
    .where(and(inArray(companySecretProviderConfigs.companyId, co), inArray(companySecretProviderConfigs.id, vaultIds))).orderBy(companySecretProviderConfigs.id) : [];
  return [secrets.map(secret => pick(secret, ["id", "provider", "status", "externalRef", "providerConfigId", "latestVersion", "deletedAt"])),
    versions, vaults.map(vault => pick(vault, ["id", "provider", "status", "config"]))];
}

/** Every secret id that a stored setting names, wherever it stands in it. */
function secretIdsIn(value: unknown): string[] {
  if (Array.isArray(value)) return value.flatMap(secretIdsIn);
  if (!value || typeof value !== "object") return [];
  return Object.entries(value).flatMap(([key, part]) => typeof part === "string" ? /secretId$/i.test(key) ? [part] : [] : secretIdsIn(part));
}

const CONNECTION_PARTS = ["applicationId", "name", "uid", "connectionKind", "connectionPurpose", "ownership", "transport", "authKind",
  "credentialSource", "externalCredential", "credentialPolicy", "status", "enabled", "agentInstructions", "config", "transportConfig",
  "credentialRefs", "credentialSecretRefs"] as const;
/**
 * Next to the address stand when the last sign-in was and until when it holds, and which services single people have asked
 * for in their own next one. That is no change of the connection.
 */
const LAST_SIGN_IN = ["connectedAt", "expiresAt", "refreshedAt", "refreshLease", "scope", "scopes", "tokenType", "pendingWorkspaceServiceRequests"];
function settings(config: Row): Row {
  const { oauth, providerMetadata, ...rest } = config;
  return { ...rest, oauth: oauth && without(oauth, LAST_SIGN_IN), providerMetadata: providerMetadata && without(providerMetadata, ["oauth"]) };
}
const APPLICATION_PARTS = ["name", "description", "type", "status", "pluginId", "metadata"] as const;
const SKILL_PARTS = ["id", "name", "description", "frontmatter", "status", "approvedManifestDigest", "allowedToolsApproved"] as const;
const ACTION_PARTS = ["id", "name", "toolName", "title", "description", "inputSchema", "outputSchema", "annotations", "riskLevel", "status", "quarantineReason"] as const;

/** Who has a tool profile that holds this connection. */
const profilesWithConnection = (tx: Tx, connection: Row, targetType: "company" | "agent") =>
  tx.select({ targetId: toolProfileBindings.targetId }).from(toolProfileBindings)
    .innerJoin(toolProfileEntries, eq(toolProfileEntries.profileId, toolProfileBindings.profileId))
    .where(and(eq(toolProfileBindings.companyId, connection.companyId), eq(toolProfileEntries.companyId, connection.companyId), eq(toolProfileBindings.targetType, targetType),
      eq(toolProfileEntries.effect, "include"), or(eq(toolProfileEntries.connectionId, connection.id),
        eq(toolProfileEntries.applicationId, connection.applicationId), inArray(toolProfileEntries.catalogEntryId,
          tx.select({ id: toolCatalogEntries.id }).from(toolCatalogEntries).where(and(eq(toolCatalogEntries.companyId, connection.companyId), eq(toolCatalogEntries.connectionId, connection.id)))))));

/** An email inbox or another channel has no share of its own: a tool profile for the whole company gives it to everybody. */
const channelReachesCompany = async (tx: Tx, connection: Row) => (await profilesWithConnection(tx, connection, "company").limit(1)).length > 0;

/**
 * Does the whole company get this connection? By a share, or because nobody ever chose who gets it. A tool profile that
 * somebody parked for it is no such choice: a person has to have assigned it.
 */
async function connectionReachesCompany(tx: Tx, connection: Row): Promise<boolean> {
  const shares = await tx.select({ targetType: toolConnectionInstalls.targetType }).from(toolConnectionInstalls)
    .where(and(eq(toolConnectionInstalls.companyId, connection.companyId), eq(toolConnectionInstalls.connectionId, connection.id)));
  if (shares.some(share => share.targetType === "company")) return true;
  if (connection.connectionPurpose === "channel") return channelReachesCompany(tx, connection);
  return connection.connectionPurpose === "tool" && connection.status !== "archived" && connection.transport !== "plugin"
    && !shares.length && !hasAgentAccessConfiguredMarker(connection.config);
}

/** What the company gets of a connection: itself, its app, the company's accounts on it, and their secrets. Null: nothing. */
async function connectionState(tx: Tx, id: string, co: Companies, actions = false) {
  const [connection] = await tx.select().from(toolConnections).where(and(inArray(toolConnections.companyId, co), eq(toolConnections.id, id)));
  if (!connection || !await connectionReachesCompany(tx, connection)) return null;
  const [application] = await tx.select().from(toolApplications).where(and(eq(toolApplications.companyId, connection.companyId), eq(toolApplications.id, connection.applicationId)));
  const accounts = await tx.select().from(connectionGrants)
    .where(and(eq(connectionGrants.companyId, connection.companyId), eq(connectionGrants.connectionId, id), eq(connectionGrants.kind, "organization"))).orderBy(connectionGrants.id);
  const members = accounts.length ? await tx.select({ grantId: connectionGrantMembers.grantId, subjectId: connectionGrantMembers.subjectId })
    .from(connectionGrantMembers).where(and(eq(connectionGrantMembers.companyId, connection.companyId), inArray(connectionGrantMembers.grantId, accounts.map(account => account.id))))
    .orderBy(connectionGrantMembers.grantId, connectionGrantMembers.subjectId) : [];
  const [pool] = connection.connectionPurpose === "ai" ? await tx.select({ config: aiConnectionPools.config }).from(aiConnectionPools).where(and(eq(aiConnectionPools.companyId, connection.companyId), eq(aiConnectionPools.id, id))) : [];
  const template = typeof connection.config.templateId === "string" ? await tx.select().from(toolStdioCommandTemplates)
    .where(and(eq(toolStdioCommandTemplates.companyId, connection.companyId), eq(toolStdioCommandTemplates.templateKey, connection.config.templateId))) : [];
  return {
    command: template.map(row => pick(row, ["status", "command", "args", "envKeys", "tools"])),
    connection: { ...pick(connection, CONNECTION_PARTS), config: settings(connection.config), transportConfig: settings(connection.transportConfig) } as Row, application: application ? pick(application, APPLICATION_PARTS) : null,
    accounts: accounts.map(account => pick(account, ["id", "status", "isDefault", "credentialSecretRefs", "externalCredential"])),
    members, pool,
    secrets: await secretState(tx, strings([...secretIdsIn(pick(connection, CONNECTION_PARTS)), ...accounts.flatMap(account => secretIdsIn(account.credentialSecretRefs))]), [connection.companyId]),
    skills: actions ? (await tx.select().from(toolMcpSkills).where(and(eq(toolMcpSkills.companyId, connection.companyId), eq(toolMcpSkills.connectionId, id))).orderBy(toolMcpSkills.id))
      .map(skill => pick(skill, SKILL_PARTS)) : null,
    actions: actions ? (await tx.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.companyId, connection.companyId), eq(toolCatalogEntries.connectionId, id))).orderBy(toolCatalogEntries.id))
      .map(entry => pick(entry, ACTION_PARTS)) : null,
  };
}

type Shared = Awaited<ReturnType<typeof connectionState>>;
/** The settings of a connection that a service answers with, or that the server works out from its answers. */
const REPORTED_SETTINGS = ["mcpProtocolVersion", "mcpSessionRequired", "oauth", "providerMetadata", "railwayApiStatus", "railwayApiMessage", "aiLegacyAdoption"];
const REMOVED_BY_SERVICE = ["mcp_tool_removed", "provider_tool_removed"];
const ofSignIn = (ref: Row) => String(ref.configPath ?? ref.name ?? "").startsWith("oauth.");

/**
 * Is this no more than a service or the server itself reports? New tokens, an ended sign-in, the actions and skills that
 * are offered now. It switches nothing on, approves nothing, and leaves address, guidance, accounts and access as they are.
 */
function onlyReported(before: Shared, after: Shared): boolean {
  if (!before || !after) return before === after;
  const on = (state: NonNullable<Shared>) => state.connection.enabled === true && state.connection.status === "active";
  const kept = (state: NonNullable<Shared>) => canonical([state.application, state.command, state.members, state.pool,
    without(state.connection, ["status", "enabled", "authKind", "config", "transportConfig", "credentialRefs", "credentialSecretRefs"]),
    [state.connection.config, state.connection.transportConfig].map(config => without(config, after.connection.config.quarantineNewEntries === true
      ? [...REPORTED_SETTINGS, "quarantineNewEntries"] : REPORTED_SETTINGS)),
    [...state.connection.credentialRefs, ...state.connection.credentialSecretRefs].filter((ref: Row) => !ofSignIn(ref)),
    state.accounts.map(account => [account.id, account.isDefault, account.credentialSecretRefs.filter((ref: Row) => !ofSignIn(ref))])]);
  if (on(after) && !on(before) || kept(before) !== kept(after)) return false;
  const earlier = <T extends Row>(rows: T[] | null, row: Row) => rows?.find(other => other.id === row.id);
  const [secretsBefore] = before.secrets as Rows[], [secretsAfter] = after.secrets as Rows[];
  return after.accounts.every(account => account.status !== "active" || earlier(before.accounts, account)?.status !== "revoked")
    && (secretsAfter ?? []).every(secret => { const was = earlier(secretsBefore ?? [], secret); return !was || canonical(without(was, ["latestVersion"])) === canonical(without(secret, ["latestVersion"])); })
    && (after.skills ?? []).every(skill => { const was = earlier(before.skills, skill);
      return (skill.status !== "approved" || was?.status === "approved") && (skill.approvedManifestDigest === null || skill.approvedManifestDigest === was?.approvedManifestDigest)
        && (skill.allowedToolsApproved !== true || was?.allowedToolsApproved === true); })
    && (after.actions ?? []).every(action => { const was = earlier(before.actions, action);
      return action.status !== "active" || !was || was.status === "active" || REMOVED_BY_SERVICE.includes(was.quarantineReason); });
}

const isSharedConnection = async (tx: Tx, id: string, co: Companies) => await connectionState(tx, id, co) !== null;

async function connectionsOfGrants(tx: Tx, grantIds: unknown[], co: Companies) {
  const ids = strings(grantIds);
  return ids.length ? strings((await tx.select({ id: connectionGrants.connectionId }).from(connectionGrants).where(and(inArray(connectionGrants.companyId, co), inArray(connectionGrants.id, ids)))).map(row => row.id)) : [];
}

async function connectionsOfApplications(tx: Tx, applicationIds: unknown[], co: Companies) {
  const ids = strings(applicationIds);
  return ids.length ? (await tx.select({ id: toolConnections.id }).from(toolConnections).where(and(inArray(toolConnections.companyId, co), inArray(toolConnections.applicationId, ids)))).map(row => row.id) : [];
}

/** An insert that meets a saved row changes that one: find it by its key. */
async function savedApplications(tx: Tx, rows: Rows) {
  const found = strings(rows.map(row => row.id));
  for (const row of rows) if (!row.id && row.applicationKey && row.companyId) found.push(...(await tx.select({ id: toolApplications.id }).from(toolApplications)
    .where(and(eq(toolApplications.companyId, row.companyId), eq(toolApplications.applicationKey, row.applicationKey)))).map(saved => saved.id));
  return found;
}
async function savedProfiles(tx: Tx, rows: Rows) {
  const found = strings(rows.map(row => row.id));
  for (const row of rows) if (!row.id && row.profileKey && row.companyId) found.push(...(await tx.select({ id: toolProfiles.id }).from(toolProfiles)
    .where(and(eq(toolProfiles.companyId, row.companyId), eq(toolProfiles.profileKey, row.profileKey)))).map(saved => saved.id));
  return found;
}

async function connectionsOfCommands(tx: Tx, rows: Rows) {
  const found: string[] = [];
  for (const row of rows) if (row.companyId && row.templateKey) found.push(...(await tx.select({ id: toolConnections.id }).from(toolConnections)
    .where(and(eq(toolConnections.companyId, row.companyId), sql`${toolConnections.config}->>'templateId' = ${row.templateKey}`))).map(saved => saved.id));
  return strings(found);
}

/** The connections that use one of these secrets, in their settings or through a company account. */
async function connectionsOfSecrets(tx: Tx, secretIds: unknown[], co: Companies) {
  const ids = strings(secretIds);
  const found: string[] = [];
  for (const id of ids) {
    const [secret] = await tx.select({ companyId: companySecrets.companyId }).from(companySecrets).where(and(inArray(companySecrets.companyId, co), eq(companySecrets.id, id)));
    if (!secret) continue;
    const names = `%${id}%`;
    found.push(...(await tx.select({ id: toolConnections.id }).from(toolConnections).where(and(eq(toolConnections.companyId, secret.companyId),
      sql`(${toolConnections.credentialSecretRefs}::text like ${names} or ${toolConnections.credentialRefs}::text like ${names}
        or ${toolConnections.config}::text like ${names} or ${toolConnections.transportConfig}::text like ${names})`))).map(row => row.id));
    found.push(...(await tx.select({ id: connectionGrants.connectionId }).from(connectionGrants).where(and(eq(connectionGrants.companyId, secret.companyId),
      eq(connectionGrants.kind, "organization"), sql`${connectionGrants.credentialSecretRefs}::text like ${names}`))).map(row => row.id));
  }
  return strings(found);
}

/** A tool profile for the whole company, with its entries. Null: it is for single agents, or for nobody. */
async function profileState(tx: Tx, id: string, co: Companies): Promise<unknown> {
  const [profile] = await tx.select().from(toolProfiles).where(and(inArray(toolProfiles.companyId, co), eq(toolProfiles.id, id)));
  if (!profile) return null;
  const bindings = await tx.select().from(toolProfileBindings).where(and(eq(toolProfileBindings.companyId, profile.companyId), eq(toolProfileBindings.profileId, id), eq(toolProfileBindings.targetType, "company")))
    .orderBy(toolProfileBindings.id);
  if (!bindings.length) return null;
  const entries = await tx.select().from(toolProfileEntries).where(and(eq(toolProfileEntries.companyId, profile.companyId), eq(toolProfileEntries.profileId, id))).orderBy(toolProfileEntries.id);
  return { profile: pick(profile, ["profileKey", "name", "description", "status", "defaultAction", "newToolsReviewedAt", "metadata"]),
    bindings: bindings.map(binding => pick(binding, ["targetId", "priority"])),
    entries: entries.map(entry => pick(entry, ["selectorType", "effect", "applicationId", "connectionId", "catalogEntryId", "toolName", "riskLevel", "conditions"])) };
}

/**
 * A connection reaches everybody without a share, until an active tool profile stands for it that is assigned to nobody:
 * then every agent is told that it isn't installed. Null: the whole company doesn't get this connection.
 */
async function takenByProfile(tx: Tx, id: string, co: Companies): Promise<boolean | null> {
  const [connection] = await tx.select().from(toolConnections).where(and(inArray(toolConnections.companyId, co), eq(toolConnections.id, id)));
  if (!connection || !await connectionReachesCompany(tx, connection)) return null;
  const found = await readConnectionAccessBoundaries(tx, { companyId: connection.companyId, agentId: null, connectionIds: [id] });
  return found.get(id)!.requiresInstall;
}
/**
 * A tool profile for single agents, a project or a task that switches on actions of a shared connection: what an owner has
 * left off there would be on again. Null: it switches none on. A selector that names no connection reaches all of them.
 */
async function switchesOnShared(tx: Tx, id: string, co: Companies): Promise<unknown> {
  const [profile] = await tx.select().from(toolProfiles).where(and(inArray(toolProfiles.companyId, co), eq(toolProfiles.id, id), eq(toolProfiles.status, "active")));
  if (!profile) return null;
  const bindings = (await tx.select().from(toolProfileBindings).where(and(eq(toolProfileBindings.companyId, profile.companyId), eq(toolProfileBindings.profileId, id)))
    .orderBy(toolProfileBindings.id)).filter(binding => binding.targetType !== "company" && binding.targetType !== "gateway");
  if (!bindings.length) return null;
  const entries = await tx.select().from(toolProfileEntries).where(and(eq(toolProfileEntries.companyId, profile.companyId), eq(toolProfileEntries.profileId, id),
    eq(toolProfileEntries.effect, "include"))).orderBy(toolProfileEntries.id);
  const on: unknown[] = profile.defaultAction === "allow" ? ["everything"] : [];
  for (const entry of entries) {
    const reached = entry.connectionId ? [entry.connectionId] : entry.applicationId ? await connectionsOfApplications(tx, [entry.applicationId], co)
      : entry.catalogEntryId ? (await tx.select({ id: toolCatalogEntries.connectionId }).from(toolCatalogEntries).where(and(inArray(toolCatalogEntries.companyId, co), eq(toolCatalogEntries.id, entry.catalogEntryId)))).map(row => row.id) : null;
    let shared = !reached;
    for (const connection of strings(reached ?? [])) shared ||= await isSharedConnection(tx, connection, co);
    if (shared) on.push(pick(entry, ["selectorType", "applicationId", "connectionId", "catalogEntryId", "toolName", "riskLevel", "conditions"]));
  }
  return on.length ? { on, bindings: bindings.map(binding => pick(binding, ["targetType", "targetId"])) } : null;
}
const switchesOn = (within: Belongs["within"]): Belongs => ({ reads: "switches on", within, state: switchesOnShared, mayEnd: true });
const uuids = (ids: string[]) => ids.filter(id => /^[0-9a-f-]{36}$/i.test(id));
/** The connection that a tool profile is for. */
const connectionsNamedBy = (profiles: Rows) => uuids(strings(profiles.map(profile => profile.metadata?.connectionId)));
const profilesIn = async (tx: Tx, ids: string[], co: Companies): Promise<Rows> => ids.length ? tx.select().from(toolProfiles).where(and(inArray(toolProfiles.companyId, co), inArray(toolProfiles.id, ids))) : [];
const takesConnection = (profilesOf: (tx: Tx, rows: Rows, co: Companies) => Promise<Rows>): Belongs =>
  ({ reads: "access without a share", within: async (tx, rows, co) => connectionsNamedBy(await profilesOf(tx, rows, co)), state: takenByProfile });

/** What a rule's selector names, as selectorMatches reads it: one text, a list of texts, or null for "any". */
function named(selectors: unknown, one: string, many: string): string[] | null {
  const record = (selectors && typeof selectors === "object" && !Array.isArray(selectors) ? selectors : {}) as Row;
  if (typeof record[one] === "string" && record[one]) return [record[one]];
  const list = Array.isArray(record[many]) ? strings(record[many]) : [];
  return list.length ? list : null;
}

/**
 * A tool rule that reaches a shared connection, or every connection: whatever it says, and whichever agents it names. One
 * that lets something run is as much a change as one that stops it, because the first rule that fits decides.
 */
async function policyView(tx: Tx, row: Row, co: Companies): Promise<unknown> {
  if (row.enabled === false) return null;
  const connections = named(row.selectors, "connectionId", "connectionIds");
  const applications = named(row.selectors, "applicationId", "applicationIds");
  const actions = named(row.selectors, "catalogEntryId", "catalogEntryIds");
  if (connections || applications || actions) {
    const reached = connections ? uuids(connections) : applications ? await connectionsOfApplications(tx, uuids(applications), co)
      : (await tx.select({ id: toolCatalogEntries.connectionId }).from(toolCatalogEntries).where(and(inArray(toolCatalogEntries.companyId, co), inArray(toolCatalogEntries.id, uuids(actions!))))).map(entry => entry.id);
    let shared = false;
    for (const id of strings(reached)) shared ||= await isSharedConnection(tx, id, co);
    if (!shared) return null;
  }
  // A trust rule counts its own uses.
  const config = row.config?.trustRule ? { ...row.config, trustRule: without(row.config.trustRule, ["hitCount", "lastHitAt"]) } : row.config;
  return { ...pick(row, ["name", "description", "policyType", "priority", "selectors", "conditions"]), config };
}

// ---- The tables ----

const SKILLS = "the company's skills";
const CONNECTION = "a connection that is shared with the whole company";
const PROFILE = "a tool profile for the whole company, or one that switches on actions of a shared connection";
const COUNTERS = ["starCount", "installCount", "forkCount", "updatedAt"] as const;
const everything = (_tx: Tx, row: Row) => row;
const ofConnection = (what: string, key: string | undefined, within: Belongs["within"], actions = false): Rule =>
  ({ what, key, within, reads: actions ? "connection and actions" : "connection", state: (tx, id, co) => connectionState(tx, id, co, actions) });

const rules = new Map<Table, Rule>([
  [companySkills, { what: SKILLS, view: (_tx, row) => without(row, COUNTERS) }],
  [companySkillVersions, { what: SKILLS, view: everything }],
  // The saved bytes never change. Where they are kept, and until when, is bookkeeping.
  [companySkillRepositorySnapshots, { what: SKILLS, view: (_tx, row) => pick(row, ["id", "contentHash"]) }],
  [companySkillSources, { what: SKILLS, view: everything }],
  [companySkillPolicies, { what: SKILLS, view: everything }],
  [folders, { what: SKILLS, view: (_tx, row) => row.kind === "skill" ? row : null }],
  [companySkillSourceEntries, { what: SKILLS, view: everything }],
  // Whoever may change a project may take its repository off it. That only ends the updates from there.
  [projectSkillSources, { what: SKILLS, mayEnd: true, view: (_tx, row) => row.active === false ? null : row }],
  [toolConnections, { ...ofConnection(CONNECTION, "id", async (_tx, rows) => strings(rows.map(row => row.id))), reported: true }],
  [toolApplications, ofConnection(CONNECTION, undefined, async (tx, rows, co) => connectionsOfApplications(tx, await savedApplications(tx, rows), co))],
  [connectionGrants, { ...ofConnection(CONNECTION, "connectionId", async (_tx, rows) => strings(rows.map(row => row.connectionId))), reported: true }],
  [connectionGrantMembers, ofConnection(CONNECTION, "grantId", (tx, rows, co) => connectionsOfGrants(tx, rows.map(row => row.grantId), co))],
  [toolConnectionInstalls, ofConnection("which connections the whole company shares", "connectionId", async (_tx, rows) => strings(rows.map(row => row.connectionId)))],
  [toolCatalogEntries, { ...ofConnection(CONNECTION, "connectionId", async (_tx, rows) => strings(rows.map(row => row.connectionId)), true), reported: true }],
  [toolMcpSkills, { ...ofConnection("a skill of a connection that is shared with the whole company", "connectionId", async (_tx, rows) => strings(rows.map(row => row.connectionId)), true), reported: true }],
  [aiConnectionPools, ofConnection(CONNECTION, "id", async (_tx, rows) => strings(rows.map(row => row.id)))],
  [companySecrets, { ...ofConnection("a secret that a shared connection uses", undefined, (tx, rows, co) => connectionsOfSecrets(tx, rows.map(row => row.id), co)), reported: true }],
  [companySecretVersions, { reported: true, ...ofConnection("a secret that a shared connection uses", "secretId", (tx, rows, co) => connectionsOfSecrets(tx, rows.map(row => row.secretId), co)),
    companyOf: async (tx, rows) => (await tx.select({ id: companySecrets.companyId }).from(companySecrets)
      .where(inArray(companySecrets.id, strings(rows.map(row => row.secretId))))).map(row => row.id) }],
  [companySecretProviderConfigs, ofConnection("a vault that a shared connection uses", undefined, async (tx, rows, co) => connectionsOfSecrets(tx,
    (await tx.select({ id: companySecrets.id }).from(companySecrets).where(and(inArray(companySecrets.companyId, co), inArray(companySecrets.providerConfigId, strings(rows.map(row => row.id)))))).map(row => row.id), co))],
  [companySecretBindings, { what: "a secret that a shared connection uses", reads: "secret bindings", reported: true,
    within: async (_tx, rows) => strings(rows.filter(row => row.targetType === "tool_connection").map(row => row.targetId)),
    state: async (tx, id, co) => await isSharedConnection(tx, id, co) ? (await tx.select().from(companySecretBindings)
      .where(and(inArray(companySecretBindings.companyId, co), eq(companySecretBindings.targetType, "tool_connection"), eq(companySecretBindings.targetId, id))))
      .map(binding => canonical(pick(binding, ["secretId", "configPath"]))).sort() : null }],
  [toolProfiles, { what: PROFILE, reads: "profile", within: async (tx, rows) => strings(await savedProfiles(tx, rows)), state: profileState,
    also: [takesConnection(async (tx, rows, co) => [...rows, ...await profilesIn(tx, await savedProfiles(tx, rows), co)]), switchesOn(async (tx, rows) => strings(await savedProfiles(tx, rows)))] }],
  [toolProfileEntries, { what: PROFILE, reads: "profile", key: "profileId", within: async (_tx, rows) => strings(rows.map(row => row.profileId)), state: profileState,
    also: [switchesOn(async (_tx, rows) => strings(rows.map(row => row.profileId)))] }],
  [toolProfileBindings, { what: PROFILE, reads: "profile", key: "profileId", within: async (_tx, rows) => strings(rows.map(row => row.profileId)), state: profileState,
    also: [takesConnection((tx, rows, co) => profilesIn(tx, strings(rows.map(row => row.profileId)), co)), switchesOn(async (_tx, rows) => strings(rows.map(row => row.profileId)))] }],
  [toolPolicies, { what: "a tool rule on a connection that is shared with the whole company", view: policyView }],
  [toolStdioCommandTemplates, ofConnection("a command that a shared connection runs", "templateKey", connectionsOfCommands)],
  [companies, { what: "the opening text for new agents", companyOf: async (_tx, rows) => strings(rows.map(row => row.id)),
    view: (_tx, row) => row.instructionsPrefix || null }],
]);

/** Budgets and settings write the company's row often. Only the opening text is shared content in it; a new company has none yet. */
const concerns = (write: Write) => write.table !== companies || (write.kind === "update" && "instructionsPrefix" in write.config.set);

// ---- The check ----

function refuse(what: string, write: string): never {
  const caller = sharedContentCaller();
  // A person who may not is an answer. Work without a known caller is a gap in the server: say where it stands.
  if (!caller) logger.warn({ write, stack: new Error("unknown caller").stack }, "Refused a change of shared content without a known caller");
  throw sharedContentRefusal(what);
}

const plainValue = (value: unknown) => is(value, Param) ? value.value : value;
/** The rows of an insert, as far as they stand in the statement. A value the database makes stays out. */
function insertedRows(config: Row): Rows | null {
  if (config.select || !Array.isArray(config.values)) return null;
  return config.values.map((row: Row) => Object.fromEntries(Object.entries(row).map(([key, value]) => [key, plainValue(value)])
    .filter(([, value]) => !is(value, SQL))));
}

const idOf = (table: Table) => (table as unknown as Row).id;
const readRows = (tx: Tx, table: Table, where: SQL | undefined, lock = false): Promise<Rows> => {
  const query = tx.select().from(table as any).where(where);
  return (lock ? query.for("update") : query) as unknown as Promise<Rows>;
};

/** What a transaction still has to answer for when it ends: what the company got before its first write to it. */
type Pending = Map<string, { what: string; belongs: Belongs; co: Companies; label: string; id: string; earlier: string }>;
type Open = { pending: Pending; error?: unknown };

async function settle(tx: Tx, open: Open) {
  for (const { what, belongs, co, label, id, earlier } of open.pending.values()) {
    const later = canonical(await belongs.state(tx, id, co));
    if (later !== earlier && !(belongs.mayEnd && later === "null")) refuse(what, label);
  }
  open.pending.clear();
}

/** Runs the write if its caller may make it. `tx` is the write's own transaction. */
async function checked<T>(tx: Tx, write: Write, open: Open, run: () => Promise<T>): Promise<T> {
  const { table, kind, config } = write;
  const rule = rules.get(table)!;
  const label = `${kind} ${getTableName(table)}`;
  const inserted = kind === "insert" ? insertedRows(config) : null;
  if (kind === "insert" ? !inserted : config.from || config.withList?.length || config.joins?.length) return refuse(rule.what, `${label}, which cannot be read before it runs`);
  if (inserted && "key" in rule && rule.key && inserted.some(row => !row[rule.key!])) return refuse(rule.what, `${label} without ${rule.key}`);
  // Rows an insert may meet and change instead of adding one. By id alone on purpose: a row of another company has to be
  // seen here, because then the caller has to be an owner there too.
  const met = inserted && config.onConflict && "view" in rule ? await readRows(tx, table, inArray(idOf(table), strings(inserted.map(row => row.id)))) : [];
  const before = inserted ? met : await readRows(tx, table, config.where, true);
  const rows = inserted ? [...inserted, ...met] : before;
  if (!rows.length) return run();
  const companyIds = rule.companyOf ? await rule.companyOf(tx, rows) : strings(rows.map(row => row.companyId));
  let owner = companyIds.length > 0;
  for (const companyId of companyIds) owner &&= await mayChangeSharedContent(tx, companyId);
  if (owner) return run();

  if ("view" in rule) {
    const view = async (row: Row) => canonical(await rule.view(tx, row, companyIds) ?? null);
    if (inserted) for (const row of rows) if (await view(row) !== "null") return refuse(rule.what, label);
    const earlier = new Map<string, string>();
    for (const row of before) earlier.set(row.id, await view(row));
    if (kind === "delete" && [...earlier.values()].some(value => value !== "null")) return refuse(rule.what, label);
    const result = await run();
    if (kind === "update") for (const row of await readRows(tx, table, inArray(idOf(table), [...earlier.keys()]))) {
      const later = await view(row);
      if (later !== earlier.get(row.id) && !(rule.mayEnd && later === "null")) return refuse(rule.what, label);
    }
    return result;
  }

  // An update can move a row from one connection or profile to another: look at both.
  const target = kind === "update" ? rows.map(row => ({ ...row, ...Object.fromEntries(Object.entries(config.set as Row).map(([key, value]) => [key, plainValue(value)])) })) : [];
  const named = async (belongs: Belongs) => {
    const ids = strings([...await belongs.within(tx, rows, companyIds), ...await belongs.within(tx, target, companyIds)]).sort();
    // Whoever shares, switches off or signs in at the same moment waits here: the check sees the state the write lands on.
    if (belongs.state !== profileState && belongs.state !== switchesOnShared && ids.length) await tx.select({ id: toolConnections.id }).from(toolConnections)
      .where(and(inArray(toolConnections.companyId, companyIds), inArray(toolConnections.id, ids))).orderBy(toolConnections.id).for("update");
    return ids;
  };
  if (rule.reported && onlyReports()) {
    // Each statement of a report answers for itself. The list of a connection's secrets follows from its settings.
    if (rule.reads === "secret bindings") return run();
    const ids = await named(rule);
    const states = async () => { const found: Shared[] = []; for (const id of ids) found.push(await rule.state(tx, id, companyIds) as Shared); return found; };
    const earlier = await states();
    const result = await run();
    if ((await states()).some((state, index) => !onlyReported(earlier[index]!, state))) return refuse(rule.what, label);
    return result;
  }
  for (const belongs of [rule, ...rule.also ?? []]) for (const id of await named(belongs)) {
    const key = `${belongs.reads}:${id}`;
    if (!open.pending.has(key)) open.pending.set(key, { what: rule.what, belongs, co: companyIds, label, id, earlier: canonical(await belongs.state(tx, id, companyIds)) });
  }
  return run();
}

/**
 * For work that also changes something outside the database, such as an account at its provider: ask before it starts.
 * The write is checked again where it lands.
 */
export async function assertMayChangeSharedConnection(db: Db, companyId: string, of: { connectionId: string } | { secretId: string }): Promise<void> {
  if (await mayChangeSharedContent(db, companyId) || onlyReports()) return;
  for (const id of "connectionId" in of ? [of.connectionId] : await connectionsOfSecrets(db, [of.secretId], [companyId])) {
    if (await isSharedConnection(db, id, [companyId])) refuse("connectionId" in of ? CONNECTION : "a secret that a shared connection uses", "work outside the database");
  }
}

// ---- The database handle ----

const names = [...rules.keys()].filter(table => table !== companies).map(table => getTableName(table));
const WRITES_SHARED_TABLE = new RegExp(`\\b(?:insert\\s+into|update(?:\\s+only)?|delete\\s+from(?:\\s+only)?|merge\\s+into|truncate(?:\\s+table)?)\\s+(?:"?public"?\\.)?"?(?:${names.join("|")})"?(?![\\w])`
  + `|\\bupdate\\s+"?companies"?(?![\\w])[^;]*?"?instructions_prefix"?\\s*=`, "i");

/** Set only while a statement that has been checked is handed to the driver, which happens in one go. */
let passing = false;
function pass<T>(run: () => T): T {
  const outer = passing;
  passing = true;
  try { return run(); } finally { passing = outer; }
}

/** A statement of its own that an owner may send, for this company's rows only. */
export async function ownersStatement<T>(db: Db, companyId: string, what: string, send: () => PromiseLike<T>): Promise<T> {
  if (!ownerOnlySharedContentEnabled()) return send();
  if (!await mayChangeSharedContent(db, companyId)) refuse(what, "a statement of its own");
  return pass(send);
}

/** A statement of the server's own whose text is fixed and names nothing that agents get. */
export const fixedStatement = <T>(send: () => T): T => pass(send);

/** May this caller decide what agents may do with this connection? Always, unless the whole company shares it. */
export async function mayDecideAccess(db: Db, connection: { id: string; companyId: string }): Promise<boolean> {
  return await mayChangeSharedContent(db, connection.companyId) || !await isSharedConnection(db, connection.id, [connection.companyId]);
}

/**
 * Who gets a connection's first tool profile. `targets` is the default without the setting: nobody chose, so the whole
 * company. An inbox that single agents have stays theirs, whoever loads its actions. Null: there is nobody to give it to,
 * and a profile for nobody would take the connection away.
 */
export async function firstProfileTargets<T extends { targetType: "company" | "agent"; targetId: string }>(db: Pick<Db, "select">, connection: typeof toolConnections.$inferSelect,
  targets: T[]): Promise<Array<T | { targetType: "agent"; targetId: string }> | null> {
  if (!ownerOnlySharedContentEnabled() || !targets.some(target => target.targetType === "company")) return targets;
  const tx = db as Tx;
  if (connection.connectionPurpose === "channel" && !await channelReachesCompany(tx, connection)) {
    const agents = strings((await profilesWithConnection(tx, connection, "agent")).map(binding => binding.targetId));
    if (agents.length) return agents.map(targetId => ({ targetType: "agent" as const, targetId }));
  }
  return await mayChangeSharedContent(db, connection.companyId) ? targets : null;
}

/** A service that answers again shows that a connection works. It doesn't switch on what an owner switched off. */
export async function connected(db: Db, connection: { id: string; companyId: string }): Promise<{ status?: "active"; enabled?: true }> {
  const on = { status: "active", enabled: true } as const;
  if (!ownerOnlySharedContentEnabled()) return on;
  const [row] = await db.select({ status: toolConnections.status, enabled: toolConnections.enabled }).from(toolConnections).where(and(eq(toolConnections.companyId, connection.companyId), eq(toolConnections.id, connection.id)));
  return row?.enabled && row.status === "active" || await mayDecideAccess(db, connection) ? on : {};
}

/** SQL text that writes a shared table by itself cannot be read row by row. Only named upkeep and ownersStatement send any. */
function watchStatements(session: Row) {
  const prepareQuery = session.prepareQuery.bind(session);
  session.prepareQuery = (query: { sql: string }, ...rest: unknown[]) => {
    const prepared = prepareQuery(query, ...rest);
    if (passing || !WRITES_SHARED_TABLE.test(query.sql)) return prepared;
    const execute = prepared.execute.bind(prepared);
    prepared.execute = async (...args: unknown[]) => {
      if (sharedContentCaller()?.kind !== "upkeep" || onlyReports()) refuse("what the whole company shares", "a statement of its own");
      return execute(...args);
    };
    return prepared;
  };
}

const isRefusal = (error: unknown) => error instanceof HttpError && (error.details as { code?: unknown } | undefined)?.code === OWNER_ONLY_SHARED_CONTENT;

/** `open` is set inside a transaction: one refused write undoes all of it, also when its error is caught on the way. */
function watch(handle: Row, transaction: (work: (tx: Row) => Promise<unknown>) => Promise<unknown>, open: Open | null) {
  watchStatements(handle._.session);
  const guard = (query: Row, table: Table, kind: Write["kind"]) => {
    const execute = query.execute;
    const run = (placeholders?: unknown) => pass(() => execute(placeholders)) as Promise<unknown>;
    query.execute = async (placeholders?: unknown) => {
      const write = { kind, table, config: query.config };
      if (!concerns(write)) return run(placeholders);
      const upkeep = sharedContentCaller()?.kind === "upkeep", free = upkeep && !onlyReports();
      if (!open) return free ? run(placeholders) : transaction(async tx => {
        const { session } = query, own: Open = { pending: new Map() };
        query.session = tx._.session;
        try {
          const result = await checked(tx as unknown as Tx, write, own, () => run(placeholders));
          await settle(tx as unknown as Tx, own);
          return result;
        } finally { query.session = session; }
      });
      const tx = handle as unknown as Tx;
      try {
        if (!upkeep) return await checked(tx, write, open, () => run(placeholders));
        // The server's own write inside somebody's transaction is not theirs: it answers for what came before it.
        const waiting = [...open.pending];
        await settle(tx, open);
        const result = free ? await run(placeholders) : await checked(tx, write, open, () => run(placeholders));
        for (const [key, entry] of waiting) if (!open.pending.has(key)) open.pending.set(key, { ...entry, earlier: canonical(await entry.belongs.state(tx, entry.id, entry.co)) });
        return result;
      } catch (error) {
        if (isRefusal(error)) open.error ??= error;
        throw error;
      }
    };
    return query;
  };
  const builders = (source: Row): Row => {
    const { insert, update } = source, remove = source.delete;
    return {
      insert(table: Table, ...rest: unknown[]) {
        const builder = insert.call(source, table, ...rest);
        if (!rules.has(table)) return builder;
        for (const step of ["values", "select"]) { const next = builder[step].bind(builder); builder[step] = (...args: unknown[]) => guard(next(...args), table, "insert"); }
        return builder;
      },
      update(table: Table, ...rest: unknown[]) {
        const builder = update.call(source, table, ...rest);
        if (!rules.has(table)) return builder;
        const set = builder.set.bind(builder);
        builder.set = (...args: unknown[]) => guard(set(...args), table, "update");
        return builder;
      },
      delete(table: Table, ...rest: unknown[]) {
        const query = remove.call(source, table, ...rest);
        return rules.has(table) ? guard(query, table, "delete") : query;
      },
    };
  };
  const withQueries = handle.with.bind(handle);
  Object.assign(handle, builders(handle), { with: (...queries: unknown[]) => { const chain = withQueries(...queries); return { ...chain, ...builders(chain) }; } });
  const nested = handle.transaction.bind(handle);
  handle.transaction = (work: (tx: Row) => unknown, ...rest: unknown[]) => nested(async (tx: Row) => {
    const inner: Open = open ?? { pending: new Map() };
    watch(tx, work => tx.transaction(work), inner);
    const result = await work(tx);
    if (inner.error) throw inner.error;
    if (!open) await settle(tx as unknown as Tx, inner);
    return result;
  }, ...rest);
}

/** Puts the check on the server's database handle and on those it opens later. Without the setting they stay as they are. */
export function guardSharedContentWrites(db: Db): void {
  if (!ownerOnlySharedContentEnabled()) return;
  const guard = (opened: Db) => { const handle = opened as unknown as Row; watch(handle, work => handle.transaction(work), null); };
  guard(db);
  prepareFurtherDbHandles(db, guard);
}
