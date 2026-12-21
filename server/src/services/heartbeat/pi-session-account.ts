import { and, eq, lt, sql } from "drizzle-orm";
import { companySecrets, heartbeatRuns, type Db, type agents } from "@paperclipai/db";
import { aiConnectionMetadataSchema, issueAssigneePersonPickSchema } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { aiConnectionService } from "../ai-connections.js";
import { managedProviderRouting } from "../ai-provider-routing.js";
import { findNativeSessionResumeRun } from "../native-runtime/native-session-resume.js";
import { evaluatePiSelection } from "../pi-selection-eligibility.js";
import { withoutPiGateway } from "./session-fingerprint-inputs.js";

type Scope = {
  agent: typeof agents.$inferSelect;
  issueId: string;
  environmentId: string | null | undefined;
  responsibleUserId: string;
};

type Account = Record<string, unknown>;

/** Recheck this exact account, including its audience today. Catalog eligibility
 * alone can include a grant shared with a list that happens to name this user. */
async function currentGateway(db: Db, scope: Scope, selection: Account, identity: unknown) {
  const { agent, responsibleUserId } = scope;
  const { companyId } = agent;
  const { connectionId, grantId, provider, method, model, level } = selection;
  if (selection.routeKind !== "gateway" || selection.grantScope !== "company" ||
      (selection.source !== "agent_default" && selection.source !== "person_pick") ||
      typeof identity !== "string" || typeof model !== "string" || typeof level !== "string") return null;
  const result = await evaluatePiSelection(db, {
    ...scope, companyId, model, level,
    aiConnection: selection.source === "agent_default" ? null : { mode: "shared", provider, method, connectionId, grantId },
  });
  const binding = result.ok ? result.row.aiConnection : null;
  if (!binding || binding.connectionId !== connectionId || binding.grantId !== grantId ||
      binding.method !== method || binding.provider !== provider) return null;
  const account = await aiConnectionService(db).select({
    companyId, agentId: agent.id, userId: responsibleUserId, adapterType: agent.adapterType,
    runnerProvider: "pi_rpc", binding, model,
  });
  const route = aiConnectionMetadataSchema.safeParse(account.connection.config.ai).data?.routing;
  if (account.grantScope !== "company" || route?.kind !== "gateway" || route.protocol !== selection.protocol) return null;

  // Compare the session epoch, not a token generation. No credential value is
  // needed either here or to reconstruct the old fingerprint.
  let generation = "no-auth";
  if (route.auth !== "none") {
    const ref = account.grant.credentialSecretRefs.find(entry => entry.configPath === "ai.credential");
    if (!ref) return null;
    const [secret] = await db.select({ epoch: companySecrets.aiSessionEpoch }).from(companySecrets).where(and(
      eq(companySecrets.companyId, companyId), eq(companySecrets.id, ref.secretId), eq(companySecrets.status, "active")));
    if (!secret) return null;
    generation = `${ref.secretId}:${secret.epoch}`;
  }
  if (identity !== `${grantId}:${responsibleUserId}:${generation}`) return null;
  return { route, attribution: account.attribution, identity, model };
}

type Gateway = NonNullable<Awaited<ReturnType<typeof currentGateway>>>;
export type PiAccountDecision =
  | { kind: "same" | "fresh"; sourceRunId: string | null }
  | { kind: "carry"; sourceRunId: string; previous: Gateway & { agentDefault: boolean } };

/** A failed attempt can have published the task pointer without writing a
 * checkpoint. Use the native progress barrier and pin its result through launch. */
export async function piSessionAccount(db: Db, input: Scope & {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "createdAt">;
  sessionId: string;
  pointerRunId: string;
  storedIdentity: unknown;
  selection: Account;
  destinationIdentity: string;
}): Promise<PiAccountDecision> {
  const { agent, issueId, sessionId, selection, responsibleUserId, run } = input;
  const { companyId } = agent;
  const source = await findNativeSessionResumeRun(db, {
    companyId, agentId: agent.id, issueId, normalizedSessionId: sessionId, currentRunId: run.id, beforeCreatedAt: run.createdAt,
  });
  const fresh = { kind: "fresh" as const, sourceRunId: source?.id ?? null };
  if (!source) return fresh;
  const session = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agent.id),
    eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, sessionId), eq(heartbeatRuns.driverKind, "pi_rpc"));
  const [writer] = await db.select({
    userId: heartbeatRuns.responsibleUserId,
    selection: sql<unknown>`${heartbeatRuns.contextSnapshot}->'aiSelection'`,
    account: sql<unknown>`${heartbeatRuns.contextSnapshot}->'aiConnection'`,
  }).from(heartbeatRuns).where(and(session, eq(heartbeatRuns.id, source.id)));
  const previous = parseObject(writer?.selection);
  const account = parseObject(writer?.account);
  // Preserve the exact-account rules, including old sessions without a
  // selection record. A newer pointer cannot attest a different account.
  if (!writer) return fresh;
  if (!account.connectionId || account.connectionId === selection.connectionId) {
    if (source.id !== input.pointerRunId && (!account.sessionIdentity || account.sessionIdentity !== input.storedIdentity)) return fresh;
    return { kind: "same", sourceRunId: source.id };
  }

  const act = issueAssigneePersonPickSchema.safeParse(selection.personPick).data;
  const priorAct = issueAssigneePersonPickSchema.safeParse(previous.personPick).data;
  if (!act || act.userId !== responsibleUserId || writer.userId !== responsibleUserId ||
      account.responsibleUserId !== responsibleUserId || account.mode !== "shared" ||
      previous.connectionId !== account.connectionId || previous.grantId !== account.grantId ||
      previous.grantId === selection.grantId || source.supersededByFreshContinuation) return fresh;
  if (previous.source === "person_pick" && (priorAct?.act !== "pick" || priorAct.userId !== responsibleUserId)) return fresh;
  const picked = selection.source === "person_pick" && act.act === "pick";
  const reset = selection.source === "agent_default" && act.act === "reset" && previous.source === "person_pick";
  if (!picked && !reset) return fresh;

  const scope = { agent, issueId, environmentId: input.environmentId, responsibleUserId };
  const [from, to] = await Promise.all([
    currentGateway(db, scope, previous, account.sessionIdentity),
    currentGateway(db, scope, selection, input.destinationIdentity),
  ]);
  if (!from || !to) return fresh;

  // Coming back to an account used earlier in this very conversation must
  // not carry through a rotation that occurred during the visit.
  const [changed] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    session, lt(heartbeatRuns.createdAt, source.createdAt),
    sql`${heartbeatRuns.contextSnapshot}#>>'{aiConnection,connectionId}' = ${to.attribution.connectionId}`,
    sql`${heartbeatRuns.contextSnapshot}#>>'{aiConnection,sessionIdentity}' is distinct from ${to.identity}`,
  )).limit(1);
  if (changed) return fresh;
  return { kind: "carry", sourceRunId: source.id, previous: { ...from, agentDefault: previous.source === "agent_default" } };
}

/** Rebuild the verified writer's gateway for comparison only.
 * The provider key is a generated environment key, never hashed. */
export function priorPiAdapterConfig(config: Account, previous: Gateway) {
  const base = withoutPiGateway(config);
  const projected = managedProviderRouting(previous.route, "pi_rpc", "", previous.model);
  return {
    ...base,
    env: { ...parseObject(base.env), ...projected.env },
    managedAiRouting: previous.route,
    managedAiConnection: { ...previous.attribution, identity: previous.identity, sessionIdentity: previous.identity },
  };
}
