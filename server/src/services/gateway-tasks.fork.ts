// Fork: a gateway can name tasks, and a tool session works on one. Whoever may not open such a task learns nothing of it here: not its
// id, not the gateway's client tokens, and a change to either answers as for something that is not there. Every route asks with these.
import { and, eq, not } from "drizzle-orm";
import { issues, type Db } from "@paperclipai/db";
import type { ToolMcpGateway } from "@paperclipai/shared";
import { inUuidArray, isCanonicalUuid } from "../database-id-filter.js";
import { issueReadSqlCondition, type AuthorizationActor } from "./authorization.js";

/** The fields by which a named gateway points at a task; the context id counts when its type is "issue". */
export type GatewayTaskFields = Partial<Pick<ToolMcpGateway, "issueId" | "approvalIssueId" | "contextScopeType" | "contextScopeId">>;

/** The task in each of those places, or none. */
export function gatewayTaskIds(fields: GatewayTaskFields) {
  return [fields.issueId, fields.approvalIssueId, fields.contextScopeType === "issue" ? fields.contextScopeId : null];
}

/** What a change does to the tasks a gateway names: those it sets, as they will be saved, and the saved ones it takes away. */
export function gatewayTaskChange(saved: GatewayTaskFields, change: GatewayTaskFields) {
  const { issueId, approvalIssueId, contextScopeType, contextScopeId } = change;
  // The context's type and id name a task only together, and one of them may already be saved.
  const context = contextScopeType === undefined && contextScopeId === undefined ? {} : {
    contextScopeType: contextScopeType ?? saved.contextScopeType,
    contextScopeId: contextScopeId === undefined ? saved.contextScopeId : contextScopeId,
  };
  const after = gatewayTaskIds({ ...saved, ...context,
    issueId: issueId === undefined ? saved.issueId : issueId,
    approvalIssueId: approvalIssueId === undefined ? saved.approvalIssueId : approvalIssueId });
  return { set: gatewayTaskIds({ issueId, approvalIssueId, ...context }), removed: gatewayTaskIds(saved).filter((id, place) => id !== after[place]) };
}

type TaskIds = Iterable<string | null | undefined>;
const named = (ids: TaskIds) => [...new Set([...ids].flatMap((id) => id ? [id.toLowerCase()] : []))];

/** Which of these tasks the caller may not open, in lower case, by the rule of the task lists. One that is gone is not among them. */
export async function closedTaskIds(db: Db, actor: AuthorizationActor, companyId: string, ids: TaskIds): Promise<Set<string>> {
  const asked = named(ids).filter(isCanonicalUuid);
  if (!asked.length) return new Set();
  const closed = await db.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.companyId, companyId), inUuidArray(issues.id, asked), not(await issueReadSqlCondition(db, actor))));
  return new Set(closed.map(({ id }) => id));
}

/** Whether each of these tasks is there and open to the caller: for a task that the caller names. */
export async function mayNameTasks(db: Db, actor: AuthorizationActor, companyId: string, ids: TaskIds): Promise<boolean> {
  const asked = named(ids);
  if (!asked.length) return true;
  if (!asked.every(isCanonicalUuid)) return false;
  return await db.$count(issues, and(eq(issues.companyId, companyId), inUuidArray(issues.id, asked), await issueReadSqlCondition(db, actor))) === asked.length;
}

/** Gateways as this caller sees them: a task that they may not open is not named, and the clients of its gateway are left out. */
export async function gatewaysFor<T extends ToolMcpGateway & { tokens: unknown[] }>(db: Db, actor: AuthorizationActor, companyId: string, gateways: T[]): Promise<T[]> {
  const closed = await closedTaskIds(db, actor, companyId, gateways.flatMap(gatewayTaskIds));
  if (!closed.size) return gateways;
  const isClosed = (id: string | null | undefined) => !!id && closed.has(id.toLowerCase());
  const open = (id: string | null) => isClosed(id) ? null : id;
  return gateways.map((gateway) => gatewayTaskIds(gateway).some(isClosed) ? {
    ...gateway, tokens: [], issueId: open(gateway.issueId), approvalIssueId: open(gateway.approvalIssueId),
    contextScopeId: gateway.contextScopeType === "issue" ? open(gateway.contextScopeId) : gateway.contextScopeId,
  } : gateway);
}
