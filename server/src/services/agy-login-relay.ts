import { spawn } from "node:child_process";
import { posix } from "node:path";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { z } from "zod";
import { buildSshSpawnTarget } from "@paperclipai/adapter-utils/ssh";
import { agents, connectionGrants, toolConnectionInstalls, toolConnections, type Db } from "@paperclipai/db";
import { aiConnectionMetadataSchema } from "@paperclipai/shared";
import { forbidden, unprocessable } from "../errors.js";
import { agyAssignments, resolveAgySignIn, type AgySignIn } from "./agy-sign-in.js";
import { agySshEnvironment, prepareAgySsh } from "./agy-usage.js";

/** List the operator's SSH seats, not arbitrary host users. A seat with an
 * inaccessible grant is NOT a fresh seat another manager can claim. */
async function accountsForManager(db: Db, companyId: string, userId: string, connectionId?: string) {
  const assignments = agyAssignments();
  const seats = assignments.filter(s => s.companyId === companyId && s.agyEnvironmentId !== null &&
    !assignments.some(other => other !== s && (other.agyOsUser === s.agyOsUser || other.agyHome === s.agyHome)));
  if (!seats.length) return [];
  const names = new Map((await db.select({ id: agents.id, name: agents.name }).from(agents).where(and(
    eq(agents.companyId, companyId), ne(agents.status, "terminated"), inArray(agents.id, seats.map(s => s.agentId)),
  ))).map(row => [row.id, row.name]));
  const grants = await db.select({ connection: toolConnections, grant: connectionGrants }).from(toolConnections)
    .innerJoin(connectionGrants, and(eq(connectionGrants.connectionId, toolConnections.id), eq(connectionGrants.companyId, companyId)))
    .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.connectionPurpose, "ai"),
      sql`${toolConnections.config}->'ai'->>'agyOsUser' IS NOT NULL`, ne(connectionGrants.status, "revoked")));
  const installs = grants.length ? await db.select({ connectionId: toolConnectionInstalls.connectionId,
    type: toolConnectionInstalls.targetType, id: toolConnectionInstalls.targetId }).from(toolConnectionInstalls)
    .where(and(eq(toolConnectionInstalls.companyId, companyId), inArray(toolConnectionInstalls.connectionId, grants.map(r => r.connection.id)))) : [];
  const accounts = [];
  for (const seat of seats) {
    const agentName = names.get(seat.agentId);
    if (!agentName || !seat.agyEnvironmentId) continue;
    const existing = grants.filter(({ connection }) => (connection.config.ai as { agyOsUser?: string })?.agyOsUser === seat.agyOsUser);
    if (connectionId && !existing.some(row => row.connection.id === connectionId)) continue;
    const environment = await agySshEnvironment(db, companyId, seat.agyEnvironmentId, seat.agyOsUser);
    if (!environment) continue;
    const info = { osUser: seat.agyOsUser, agentId: seat.agentId, agentName, environmentName: environment.name };
    if (!existing.length) {
      accounts.push({ seat, summary: { ...info, environmentId: seat.agyEnvironmentId, connectionId: null } });
      continue;
    }
    if (existing.length !== 1) continue;
    const { connection, grant } = existing[0]!;
    if (!connection.enabled || connection.status !== "active" || connection.createdByUserId !== userId ||
        grant.createdByUserId !== userId || grant.kind !== "organization" || grant.status !== "active" || grant.credentialSecretRefs.length) continue;
    const metadata = aiConnectionMetadataSchema.safeParse(connection.config.ai).data;
    if (!metadata || metadata.agyAgentId !== seat.agentId || metadata.agyEnvironmentId !== seat.agyEnvironmentId || metadata.agyPath !== seat.agyPath) continue;
    const targets = installs.filter(target => target.connectionId === connection.id);
    if (targets.length !== 1 || targets[0]!.type !== "agent" || targets[0]!.id !== seat.agentId) continue;
    accounts.push({ seat, metadata, summary: { ...info, connectionId: connection.id, account: grant.providerTenant?.name ?? connection.name } });
  }
  return accounts;
}

export async function listAgyAccounts(db: Db, companyId: string, userId: string) {
  return (await accountsForManager(db, companyId, userId)).map(row => row.summary);
}

export async function assignedAgyAccount(db: Db, companyId: string, userId: string, connectionId: string) {
  const [account] = await accountsForManager(db, companyId, userId, connectionId);
  if (!account?.metadata || account.summary.connectionId !== connectionId) throw forbidden("Choose an assigned Gemini account that you manage.");
  resolveAgySignIn(companyId, account.metadata, account.seat.agentId);
  return account.seat;
}

type Action = "status" | "credits-off";
export async function agyCommandTarget(db: Db, companyId: string, seat: AgySignIn, action: Action) {
  const { spec, root, command } = await prepareAgySsh(db, companyId, seat);
  return buildSshSpawnTarget({ spec, command, env: {}, args: [posix.join(root, "dist/cli/agy-login.js"),
    action, seat.agyOsUser, seat.agyHome, ...(seat.agyPath ? [seat.agyPath] : [])] });
}

const status = z.object({ signedIn: z.boolean(), creditsOff: z.boolean() }).strict();

/** The only reply is a bounded status record. Never include SSH or CLI output in an error. */
export async function agyAccountStatus(db: Db, companyId: string, seat: AgySignIn, action: Action, target = agyCommandTarget) {
  const unavailable = () => unprocessable("Could not check this Gemini account. Check the assigned server and its provider pack.");
  const launch = await target(db, companyId, seat, action).catch(() => { throw unavailable(); });
  try {
    const child = spawn(launch.command, launch.args, { stdio: ["pipe", "pipe", "ignore"], timeout: 30_000 });
    const closed = new Promise<boolean>(resolve => {
      child.once("error", () => resolve(false));
      child.once("close", code => resolve(code === 0));
    });
    child.stdin.on("error", () => child.kill());
    child.stdin.end(launch.stdinPrefix);
    let output = "";
    child.stdout.setEncoding("utf8").on("data", chunk => {
      if (output.length < 1024) output += chunk;
      if (output.length >= 1024) child.kill();
    });
    if (!await closed || output.length >= 1024) throw unavailable();
    return status.parse(JSON.parse(output));
  } catch { throw unavailable(); }
  finally { await launch.cleanup(); }
}
