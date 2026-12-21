import { and, eq, inArray } from "drizzle-orm";
import { connectionGrants, toolConnectionInstalls, toolConnections, type Db } from "@paperclipai/db";
import { paperclipPeerFromMcpUrl, type ToolRedactedValueSummary } from "@paperclipai/shared";
import type { AuthorizationActor } from "../../authorization.js";

/**
 * A call's text (its arguments, its result and its error message) belongs to whoever may use the connection, not to
 * everyone who may audit it. The connection log keeps that text, cut to 4,000 characters (tool-content-guards.ts), and
 * the three log reads (a connection's activity, a run's decisions, the company's gateway audit) show it only to:
 * - an agent the connection is installed on, directly or company-wide, or the agent that made the call;
 * - a person, unless the connection holds another party's data; then only the person who signed it in.
 * Any other reader gets the hash, the size and the outcome, with the text replaced by CALL_TEXT_WITHHELD_SUMMARY.
 */
export const CALL_TEXT_WITHHELD = "call_text_withheld";
export const CALL_TEXT_WITHHELD_SUMMARY = "[withheld: only the agents that hold this connection, and for another party's data the person who signed it in, see its calls' text]";

type ConnectionShape = {
  credentialPolicy: string;
  transport: string;
  config: Record<string, unknown> | null | undefined;
  transportConfig?: Record<string, unknown> | null | undefined;
};

/**
 * Another party's data: a connection to another Paperclip (a client's org), recognized by the address it was set up with,
 * or a connection each person signs in to with their own account. Its results stay with that party: the log keeps only
 * their hash, size and outcome, and its stored text is shown only to the person who signed it in and the agents that hold it.
 */
export function connectionHoldsOtherPartyData(connection: ConnectionShape): boolean {
  if (connection.credentialPolicy === "per_user" || connection.credentialPolicy === "per_user_with_fallback") return true;
  const config = connection.config ?? {};
  if (typeof config.paperclipPeerToolNamespace === "string" && config.paperclipPeerToolNamespace) return true;
  if (connection.transport !== "mcp_remote") return false;
  const url = typeof config.url === "string" ? config.url
    : typeof connection.transportConfig?.url === "string" ? connection.transportConfig.url : null;
  return paperclipPeerFromMcpUrl(url) !== null;
}

/** Whether a stored result of this connection keeps its text; false for a connection that holds another party's data. */
export async function connectionKeepsResultText(db: Pick<Db, "select">, companyId: string, connectionId: string | null | undefined): Promise<boolean> {
  if (!connectionId) return true;
  const [connection] = await db.select({
    credentialPolicy: toolConnections.credentialPolicy,
    transport: toolConnections.transport,
    config: toolConnections.config,
    transportConfig: toolConnections.transportConfig,
  }).from(toolConnections).where(and(eq(toolConnections.id, connectionId), eq(toolConnections.companyId, companyId))).limit(1);
  return !connection || !connectionHoldsOtherPartyData(connection);
}

export type CallTextRow = { connectionId: string | null; agentId: string | null };
export type CallTextVisibility = (row: CallTextRow) => boolean;

/**
 * Decides, for one reader and the connections of the rows it reads, which rows' text it may see. A row with no connection
 * (a built-in tool) keeps its text. A reader that is neither an agent nor a person sees no connection's text.
 */
export async function readCallTextVisibility(
  db: Pick<Db, "select">,
  input: { companyId: string; actor: AuthorizationActor | null | undefined; connectionIds: readonly (string | null | undefined)[] },
): Promise<CallTextVisibility> {
  const connectionIds = [...new Set(input.connectionIds.filter((id): id is string => Boolean(id)))];
  const actor = input.actor;
  if (connectionIds.length === 0) return () => true;
  if (actor?.type === "agent" && actor.agentId) {
    const agentId = actor.agentId;
    const installRows = await db.select({
      connectionId: toolConnectionInstalls.connectionId,
      targetType: toolConnectionInstalls.targetType,
      targetId: toolConnectionInstalls.targetId,
    }).from(toolConnectionInstalls).where(and(
      eq(toolConnectionInstalls.companyId, input.companyId),
      inArray(toolConnectionInstalls.connectionId, connectionIds),
    ));
    const held = new Set(installRows.filter(row =>
      (row.targetType === "agent" && row.targetId === agentId)
      || (row.targetType === "company" && row.targetId === input.companyId)).map(row => row.connectionId));
    return row => !row.connectionId || held.has(row.connectionId) || row.agentId === agentId;
  }
  if (actor?.type === "board") {
    if (actor.source === "local_implicit") return () => true;
    const userId = actor.userId ?? null;
    const connections = await db.select({
      id: toolConnections.id,
      credentialPolicy: toolConnections.credentialPolicy,
      transport: toolConnections.transport,
      config: toolConnections.config,
      transportConfig: toolConnections.transportConfig,
      createdByUserId: toolConnections.createdByUserId,
    }).from(toolConnections).where(and(eq(toolConnections.companyId, input.companyId), inArray(toolConnections.id, connectionIds)));
    const otherParty = connections.filter(connection => connectionHoldsOtherPartyData(connection));
    if (otherParty.length === 0) return () => true;
    const signedIn = new Set(otherParty.filter(connection => userId && connection.createdByUserId === userId).map(connection => connection.id));
    if (userId) {
      const grants = await db.select({ connectionId: connectionGrants.connectionId }).from(connectionGrants).where(and(
        eq(connectionGrants.companyId, input.companyId),
        inArray(connectionGrants.connectionId, otherParty.map(connection => connection.id)),
        eq(connectionGrants.kind, "user"),
        eq(connectionGrants.subjectUserId, userId),
        eq(connectionGrants.status, "active"),
      ));
      for (const grant of grants) signedIn.add(grant.connectionId);
    }
    const hidden = new Set(otherParty.filter(connection => !signedIn.has(connection.id)).map(connection => connection.id));
    return row => !row.connectionId || !hidden.has(row.connectionId);
  }
  return row => !row.connectionId;
}

/** The summary with its text withheld: the hash, the size and the redaction notes stay. */
export function withheldSummary<T extends ToolRedactedValueSummary | null | undefined>(summary: T): T {
  if (!summary || typeof summary !== "object") return summary;
  const { artifactId: _artifactId, ...rest } = summary;
  return {
    ...rest,
    summary: CALL_TEXT_WITHHELD_SUMMARY,
    redactedFields: [...new Set([...(summary.redactedFields ?? []), CALL_TEXT_WITHHELD])],
  } as T;
}

export function withheldText(text: string | null | undefined): string | null {
  return text == null ? null : CALL_TEXT_WITHHELD_SUMMARY;
}

/** A summary that arrived as a bare object in an event's details (`argumentsSummary`, `resultSummary`). */
export function withheldDetailSummary(value: unknown): unknown {
  if (!value || typeof value !== "object" || Array.isArray(value)) return value == null ? value : CALL_TEXT_WITHHELD_SUMMARY;
  return withheldSummary(value as ToolRedactedValueSummary);
}
