import { isIP } from "node:net";
import { posix } from "node:path";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { z } from "zod";
import { shellQuote } from "@paperclipai/adapter-utils/ssh";
import { agents, connectionGrantMembers, connectionGrants, toolConnectionInstalls, toolConnections, type Db } from "@paperclipai/db";
import { aiConnectionMetadataSchema } from "@paperclipai/shared";
import { forbidden, unprocessable } from "../errors.js";
import { logActivity, logActivitiesBatch, type LogActivityInput } from "./activity-log.js";
import { agyAssignments, resolveAgySignIn, type AgySignIn } from "./agy-sign-in.js";
import { agySshEnvironment, prepareAgySsh } from "./agy-usage.js";

/** Text for the operator's terminal, never input to the command runner. Only
 * use the saved SSH address, not the host's login credentials or agent config. */
function directSignInCommand(config: Record<string, unknown>, seat: AgySignIn) {
  const host = typeof config.host === "string" ? config.host : "";
  const port = Number(config.port ?? 22);
  if (!Number.isInteger(port) || port <= 0 || port > 65535 || host.length > 253 ||
      !(/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/.test(host) || (isIP(host) === 6 && /^[a-fA-F0-9:.]+$/.test(host)))) return null;
  const binary = !seat.agyPath ? '"$HOME/.local/bin/agy"'
    : /^\/[a-zA-Z0-9_./-]+$/.test(seat.agyPath) ? seat.agyPath : shellQuote(seat.agyPath);
  return `ssh -t ${port === 22 ? "" : `-p ${port} `}${seat.agyOsUser}@${host} ${shellQuote(`${binary} login --no-browser`)}`;
}

/** Creation and listing must agree: only an assignment with no outstanding
 * grant is available. An inaccessible or ambiguous grant is not claimable. */
export async function agyGrantLookup(db: Pick<Db, "select">, companyId: string, userId: string, osUser?: string) {
  const grants = await db.select({ connection: toolConnections, grant: connectionGrants }).from(toolConnections)
    .innerJoin(connectionGrants, and(eq(connectionGrants.connectionId, toolConnections.id), eq(connectionGrants.companyId, companyId)))
    .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.connectionPurpose, "ai"),
      osUser ? sql`${toolConnections.config}->'ai'->>'agyOsUser' = ${osUser}` : sql`${toolConnections.config}->'ai'->>'agyOsUser' IS NOT NULL`,
      ne(connectionGrants.status, "revoked")));
  const grantIds = grants.map(row => row.grant.id);
  const installs = grants.length ? await db.select({ connectionId: toolConnectionInstalls.connectionId,
    type: toolConnectionInstalls.targetType, id: toolConnectionInstalls.targetId }).from(toolConnectionInstalls)
    .where(and(eq(toolConnectionInstalls.companyId, companyId), inArray(toolConnectionInstalls.connectionId, grants.map(r => r.connection.id)))) : [];
  const members = grantIds.length ? await db.select({ grantId: connectionGrantMembers.grantId,
    subjectType: connectionGrantMembers.subjectType, subjectId: connectionGrantMembers.subjectId })
    .from(connectionGrantMembers)
    .where(and(eq(connectionGrantMembers.companyId, companyId), inArray(connectionGrantMembers.grantId, grantIds))) : [];
  return (assignment: AgySignIn & { agentId: string }) => {
    const existing = grants.filter(({ connection }) => (connection.config.ai as { agyOsUser?: string })?.agyOsUser === assignment.agyOsUser);
    if (!existing.length) return { kind: "available" } as const;
    if (existing.length !== 1) return null;
    const { connection, grant } = existing[0]!;
    if (!connection.enabled || connection.status !== "active" || connection.createdByUserId !== userId ||
        grant.createdByUserId !== userId || grant.kind !== "organization" || grant.status !== "active" || grant.credentialSecretRefs.length) return null;
    const audience = members.filter(member => member.grantId === grant.id && member.subjectType === "user");
    if (audience.length > 0 && !audience.some(member => member.subjectId === userId)) return null;
    const metadata = aiConnectionMetadataSchema.safeParse(connection.config.ai).data;
    if (!metadata || metadata.agyAgentId !== assignment.agentId || metadata.agyEnvironmentId !== assignment.agyEnvironmentId || metadata.agyPath !== assignment.agyPath) return null;
    const targets = installs.filter(target => target.connectionId === connection.id);
    if (targets.length !== 1 || targets[0]!.type !== "agent" || targets[0]!.id !== assignment.agentId) return null;
    return { kind: "owned", connection, grant, metadata } as const;
  };
}

async function accountsForManager(db: Db, companyId: string, userId: string, connectionId?: string) {
  const configured = agyAssignments();
  const assignments = configured.filter(s => s.companyId === companyId && s.agyEnvironmentId !== null &&
    !configured.some(other => other !== s && (other.agyOsUser === s.agyOsUser || other.agyHome === s.agyHome)));
  if (!assignments.length) return [];
  const names = new Map((await db.select({ id: agents.id, name: agents.name }).from(agents).where(and(
    eq(agents.companyId, companyId), ne(agents.status, "terminated"), inArray(agents.id, assignments.map(s => s.agentId)),
  ))).map(row => [row.id, row.name]));
  const lookup = await agyGrantLookup(db, companyId, userId);
  const accounts = [];
  for (const assignment of assignments) {
    const { agentId, agyEnvironmentId, agyOsUser } = assignment;
    const agentName = names.get(agentId);
    if (!agentName || !agyEnvironmentId) continue;
    const existing = lookup(assignment);
    if (!existing || (connectionId && (existing.kind !== "owned" || existing.connection.id !== connectionId))) continue;
    const environment = await agySshEnvironment(db, companyId, agyEnvironmentId, agyOsUser);
    if (!environment) continue;
    const info = { osUser: agyOsUser, agentId, agentName, environmentName: environment.name };
    if (existing.kind === "available") {
      accounts.push({ summary: { ...info, environmentId: agyEnvironmentId, connectionId: null } });
      continue;
    }
    const { connection, grant, metadata } = existing;
    accounts.push({ metadata, summary: {
      ...info, connectionId: connection.id, account: grant.providerTenant?.name ?? connection.name,
      terminalCommand: assignment.signInCommand ?? directSignInCommand(environment.config, assignment),
      needsDirectAccess: !assignment.signInCommand,
    } });
  }
  return accounts;
}

export async function listAgyAccounts(db: Db, companyId: string, userId: string) {
  return (await accountsForManager(db, companyId, userId)).map(row => row.summary);
}

export async function assignedAgyAccount(db: Db, companyId: string, userId: string, connectionId: string) {
  const [account] = await accountsForManager(db, companyId, userId, connectionId);
  if (!account?.metadata || account.summary.connectionId !== connectionId) throw forbidden("Choose an assigned Gemini account that you manage.");
  return resolveAgySignIn(companyId, account.metadata, account.summary.agentId);
}

// `reason` says why `signedIn` is null: the host user's session bus, a status check without a definite answer, or
// credits not off, so agy was not launched to check. An older provider pack sends no reason; it gave null only for
// the session bus.
const status = z.object({ signedIn: z.boolean().nullable(), creditsOff: z.boolean(),
  reason: z.enum(["session_bus", "status_unanswered", "credits_on", "credits_unconfirmed"]).optional() }).strict();

async function runAccountCommand(db: Db, companyId: string, account: AgySignIn, action: "status" | "credits-off") {
  const { runner, root, command } = await prepareAgySsh(db, companyId, account);
  return runner.execute({ command, args: [posix.join(root, "dist/cli/agy-login.js"),
    action, account.agyOsUser, account.agyHome, ...(account.agyPath ? [account.agyPath] : [])] });
}

/** The only board reply is a bounded status record. Never forward SSH or CLI output. */
export async function agyAccountStatus(db: Db, companyId: string, account: AgySignIn) {
  try {
    const result = await runAccountCommand(db, companyId, account, "status");
    if (result.exitCode === 0 && !result.timedOut) return status.parse(JSON.parse(result.stdout));
  } catch { /* Report a provider-independent error below. */ }
  throw unprocessable("Could not check this Gemini account. Check the assigned server and its provider pack.");
}

export async function setAgyCreditsOff(db: Db, account: AgySignIn, audit: Omit<LogActivityInput, "action">) {
  // A remote file rename cannot join the activity transaction. Record intent
  // before dispatch, then keep every acknowledged save even if the next fails.
  const attempt = await logActivity(db, { ...audit, action: "ai_connection.agy_credits_off_requested" });
  const preferences = ["useG1Credits", "userSettings.useAiCredits"];
  const saved: string[] = [];
  let confirmed: z.infer<typeof status> | undefined;
  try {
    const result = await runAccountCommand(db, audit.companyId, account, "credits-off");
    const lines = result.stdout.split("\n");
    for (const preference of preferences) {
      if (lines.length < 2 || lines.shift() !== preference) break;
      saved.push(preference);
    }
    if (saved.length === preferences.length && result.exitCode === 0 && !result.timedOut) {
      confirmed = status.parse(JSON.parse(lines.join("\n")));
    }
  } catch { /* A missing reply does not prove the host made no changes. */ }
  const events: LogActivityInput[] = saved.map(preference => ({
    ...audit, action: "ai_connection.agy_credits_off",
    details: { attemptId: attempt.id, preference, value: false, creditsOff: confirmed?.creditsOff ?? null },
  }));
  if (!confirmed?.creditsOff) events.push({ ...audit, action: "ai_connection.agy_credits_off_unconfirmed", details: { attemptId: attempt.id } });
  await logActivitiesBatch(db, events);
  if (!confirmed) throw unprocessable("Could not confirm both credit settings. Check the account’s settings files and try again.");
  return confirmed;
}
