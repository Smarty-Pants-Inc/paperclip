import { createHash } from "node:crypto";
import { and, eq, gt, inArray, isNotNull, or, sql } from "drizzle-orm";
import { activityLog, connectionGrantDelegations, connectionGrants, heartbeatRuns, toolConnectionInstalls, toolConnections, toolMcpSkills, type Db } from "@paperclipai/db";
import { readPaperclipSkillSyncPreference, writePaperclipSkillSyncPreference, type PaperclipSkillEntry } from "@paperclipai/adapter-utils/server-utils";
import { isUuidLike, type ConnectionInstructionsSnapshot } from "@paperclipai/shared";
import type { NativeRuntimeContextSnapshot } from "../../vendor/paperclip-runner/index.js";
import { connectionGuidanceProseOnlyChange, connectionInstructionBlock, matchingConnectionSources, type InstructionSource } from "../connection-instructions.js";
import { isMcpSkillKey, MCP_SKILL_KEY_PREFIX } from "../mcp-skill-runtime.js";
import { preparedSkillBundle } from "../native-runtime/skill-asset-cache.js";

const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
type Binding = { companyId: string; agentId: string; responsibleUserId: string | null };
type Candidate = { effectiveAdapterConfig: Record<string, unknown>; runtimeSkills: unknown };
type Saved = Pick<NativeRuntimeContextSnapshot, "connectionInstructions" | "skills">;

/** Only compare sources already installed for this agent. Never use this inventory for delivery or discovery.
 * The grant identity survives revocation, but not a replacement, a move to another principal or a new installation. */
export async function connectionInventory(db: Db, { companyId, agentId, responsibleUserId }: Binding) {
  const rows = await db.select({
    id: toolConnections.id, name: toolConnections.name, agentInstructions: toolConnections.agentInstructions,
    config: toolConnections.config, transportConfig: toolConnections.transportConfig, policy: toolConnections.credentialPolicy,
    install: toolConnectionInstalls.id, installedAt: toolConnectionInstalls.createdAt,
    grant: connectionGrants.id, grantedAt: connectionGrants.createdAt, kind: connectionGrants.kind,
    principal: connectionGrants.subjectUserId, owner: connectionGrants.subjectAgentId, isDefault: connectionGrants.isDefault,
    account: sql<string | null>`${connectionGrants.providerTenant}->>'externalId'`,
    status: connectionGrants.status, delegation: connectionGrantDelegations.id, delegatedAt: connectionGrantDelegations.createdAt,
  }).from(toolConnections)
    .innerJoin(connectionGrants, and(eq(connectionGrants.companyId, companyId), eq(connectionGrants.connectionId, toolConnections.id)))
    .leftJoin(connectionGrantDelegations, and(eq(connectionGrantDelegations.companyId, companyId),
      eq(connectionGrantDelegations.agentId, agentId), eq(connectionGrantDelegations.grantId, connectionGrants.id)))
    .leftJoin(toolConnectionInstalls, and(eq(toolConnectionInstalls.companyId, companyId),
      eq(toolConnectionInstalls.connectionId, toolConnections.id), or(
        and(eq(toolConnectionInstalls.targetType, "agent"), eq(toolConnectionInstalls.targetId, agentId)),
        and(eq(toolConnectionInstalls.targetType, "company"), eq(toolConnectionInstalls.targetId, companyId)),
      )))
    .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.enabled, true), eq(toolConnections.status, "active"),
      or(isNotNull(toolConnectionInstalls.id), and(eq(toolConnections.credentialPolicy, "per_agent"),
        eq(connectionGrants.kind, "agent"), isNotNull(connectionGrantDelegations.id))),
      sql`${toolConnections.agentInstructions}->>'enabled' = 'true'`));
  const byId = new Map<string, { source: InstructionSource; personal: boolean; since: Date; skills: string[]; digest: string }>();
  if (!rows.length) return byId;
  const ids = [...new Set(rows.map(r => r.id))];
  const approved = await db.select({ id: toolMcpSkills.id, connection: toolMcpSkills.connectionId, reviewed: toolMcpSkills.reviewedAt,
    digest: toolMcpSkills.approvedManifestDigest, allowed: toolMcpSkills.allowedToolsApproved, frontmatter: toolMcpSkills.frontmatter })
    .from(toolMcpSkills).where(and(eq(toolMcpSkills.companyId, companyId), inArray(toolMcpSkills.connectionId, ids),
      eq(toolMcpSkills.status, "approved"), eq(toolMcpSkills.approvedManifestDigest, toolMcpSkills.manifestDigest))).orderBy(toolMcpSkills.id);
  for (const id of ids) {
    const group = rows.filter(row => row.id === id);
    const personal = group.filter(r => r.kind === "user" && r.principal === responsibleUserId);
    const organization = group.filter(r => r.kind === "organization");
    const policy = group[0]!.policy;
    // A dedicated grant may be shared with this agent. A revoked grant retains this share, but losing it is reassignment.
    let grants: typeof group;
    if (policy === "per_agent") grants = group.filter(r => r.kind === "agent" && (r.owner === agentId || r.delegation));
    else if (policy === "per_user" || (policy === "per_user_with_fallback" && personal.length)) grants = personal;
    else grants = organization.some(r => r.isDefault) ? organization.filter(r => r.isDefault) : organization.filter(r => r.status === "revoked");
    if (new Set(grants.map(r => r.grant)).size !== 1) continue;
    const connection = grants[0]!;
    const source = { connection, grantId: connection.grant };
    const block = connectionInstructionBlock(source);
    if (!block) continue;
    const skills = approved.filter(skill => skill.connection === id);
    if (skills.some(skill => !skill.reviewed)) continue;
    const since = new Date(Math.max(connection.grantedAt.getTime(), connection.delegatedAt?.getTime() ?? 0,
      ...grants.map(g => g.installedAt?.getTime() ?? 0), ...skills.map(s => s.reviewed!.getTime())));
    byId.set(id, { source, personal: connection.kind === "user", since, skills: skills.map(s => MCP_SKILL_KEY_PREFIX + s.id),
      digest: hash([block, policy, connection.owner, connection.principal, connection.account, connection.delegation, grants.map(g => g.install).sort(), skills]) });
  }
  return byId;
}
type Inventory = Awaited<ReturnType<typeof connectionInventory>>;

export function inventoryDigests(inventory: Inventory) {
  return Object.fromEntries([...inventory].map(([id, item]) => [hash(id), item.digest]));
}

/** Re-create only the two fingerprint inputs owned by app selection. No saved text or skill goes into the launch config. */
export function previousConnectionSelection<T extends Candidate>(candidate: T, saved: Saved) {
  const apps = saved.skills.filter(s => isMcpSkillKey(s.key)).map(({ key, runtimeName, bundle }) => ({
    key, runtimeName, source: bundle.rootPath, sourceStatus: "available" as const,
  }));
  const replace = (entries: unknown) => [...(entries as PaperclipSkillEntry[]).filter(s => !isMcpSkillKey(s.key)), ...apps];
  const config = { ...candidate.effectiveAdapterConfig, paperclipConnectionInstructions: saved.connectionInstructions ?? null } as Record<string, unknown>;
  if (Array.isArray(config.paperclipRuntimeSkills)) config.paperclipRuntimeSkills = replace(config.paperclipRuntimeSkills);
  const preference = readPaperclipSkillSyncPreference(config);
  const desired = preference.desiredSkillEntries.filter(s => !isMcpSkillKey(s.key));
  const effectiveAdapterConfig = apps.length || desired.length !== preference.desiredSkillEntries.length
    ? writePaperclipSkillSyncPreference(config, [...desired, ...apps.map(s => s.key)]) : config;
  return { ...candidate, effectiveAdapterConfig, runtimeSkills: replace(candidate.runtimeSkills) };
}

/** Match the checkpoint's exact task and conversation. A saved block cannot supply authorization for another run. */
export async function connectionAvailabilityReplay(db: Db, input: Binding & {
  issueId: string; sessionId: string; savedRunId: string; inventory: Inventory; savedDigests: Record<string, string> | undefined;
  candidate: Candidate; legacySourceRunId?: unknown;
}) {
  const { companyId, agentId, issueId, sessionId, savedRunId, inventory, savedDigests, candidate } = input;
  if (!inventory.size || !Array.isArray(candidate.runtimeSkills)) return null;
  const [row] = await db.select({ createdAt: heartbeatRuns.createdAt, responsible: heartbeatRuns.responsibleUserId,
    instructions: sql<Saved["connectionInstructions"] | null>`${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,runtimeContext,connectionInstructions}'`,
    skills: sql<Saved["skills"] | null>`${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,runtimeContext,skills}'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(heartbeatRuns.id, savedRunId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId),
    sql`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,provider,kind}' = 'pi_rpc'`));
  if (!row || !Array.isArray(row.skills) || row.skills.some(s => !s || typeof s.key !== "string" || !s.bundle)) return null;
  const saved = { connectionInstructions: row.instructions ?? undefined, skills: row.skills };
  const standing = candidate.effectiveAdapterConfig.paperclipConnectionInstructions as ConnectionInstructionsSnapshot | null;
  if ((saved.connectionInstructions?.digest ?? null) === (standing?.digest ?? null)) return null;
  const sources = [...inventory.values()].map(item => item.source);
  const before = matchingConnectionSources(saved.connectionInstructions ?? null, sources);
  const after = matchingConnectionSources(standing, sources);
  if (!before || !after || before.prefix !== after.prefix) return null;
  const lost = [...before.ids].filter(id => !after.ids.has(id));
  const gained = [...after.ids].filter(id => !before.ids.has(id));
  const changed = [...lost, ...gained];
  if (!changed.length) return null;
  if (savedDigests) {
    if (changed.some(id => savedDigests[hash(id)] !== inventory.get(id)!.digest)) return null;
  } else {
    // Read the last selection above, but check assignment and edit history back to the pre-update
    // checkpoint. An intervening save of this conversation does not verify a hidden source.
    const sourceId = input.legacySourceRunId ?? savedRunId;
    if (typeof sourceId !== "string" || !isUuidLike(sourceId)) return null;
    const [source] = sourceId === savedRunId ? [row] : await db.select({ createdAt: heartbeatRuns.createdAt,
      responsible: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, sourceId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.nativeSessionId, sessionId)));
    if (!source || source.createdAt > row.createdAt || changed.some(id => {
      const item = inventory.get(id)!;
      return item.since > source.createdAt || (item.personal && source.responsible !== input.responsibleUserId);
    })) return null;
    const [edit] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, companyId),
      inArray(activityLog.entityId, changed), gt(activityLog.createdAt, source.createdAt),
      inArray(activityLog.action, ["tool_connection.updated", "tool_app.connected", "tool_app.reconnected", "tool_app.finished"]))).limit(1);
    if (edit) return null;
  }
  const oldApps = saved.skills.filter(s => isMcpSkillKey(s.key));
  const newApps = (candidate.runtimeSkills as PaperclipSkillEntry[]).filter(s => isMcpSkillKey(s.key));
  const removed = oldApps.filter(s => !newApps.some(n => n.key === s.key));
  const added = newApps.filter(s => !oldApps.some(o => o.key === s.key));
  if (removed.some(s => !lost.some(id => inventory.get(id)!.skills.includes(s.key))) ||
      added.some(s => !gained.some(id => inventory.get(id)!.skills.includes(s.key)))) return null;
  // The compatibility candidate must not mask a simultaneous edit to an app skill that stayed visible.
  if (newApps.some(skill => {
    const bundle = preparedSkillBundle(skill);
    const prior = oldApps.find(s => s.key === skill.key);
    return !bundle || (prior && (prior.runtimeName !== skill.runtimeName || prior.bundle.digest !== bundle.digest));
  })) return null;
  return { saved, lost, authorization: {
    from: saved.connectionInstructions?.digest ?? null, to: standing?.digest ?? null,
    removed: removed.map(s => [s.key, s.runtimeName, s.bundle.digest] as const),
    added: added.map(s => [s.key, s.runtimeName, preparedSkillBundle(s)!.digest] as const),
  } };
}

/**
 * True only when the exact saved checkpoint's standing guidance differs from this run's guidance by prose alone, on the same
 * connection sources and the same grant identity, and each current block is the block rendered from the current inventory's
 * grant. A changed, replaced, added, removed or unverified grant is refused here so the session starts fresh as it did before.
 */
export async function connectionGuidanceProseOnlyReplay(db: Db, input: Binding & {
  issueId: string; sessionId: string; savedRunId: string; inventory: Inventory; candidate: Candidate;
}) {
  const { companyId, agentId, issueId, sessionId, savedRunId, inventory, candidate } = input;
  if (!inventory.size || !Array.isArray(candidate.runtimeSkills)) return false;
  const [row] = await db.select({
    instructions: sql<Saved["connectionInstructions"] | null>`${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,runtimeContext,connectionInstructions}'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(heartbeatRuns.id, savedRunId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId),
    sql`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,provider,kind}' = 'pi_rpc'`));
  if (!row) return false;
  const saved = row.instructions ?? null;
  const standing = candidate.effectiveAdapterConfig.paperclipConnectionInstructions as ConnectionInstructionsSnapshot | null;
  if ((saved?.digest ?? null) === (standing?.digest ?? null)) return false;
  return connectionGuidanceProseOnlyChange(saved, standing,
    [...inventory.values()].map(item => item.source));
}
