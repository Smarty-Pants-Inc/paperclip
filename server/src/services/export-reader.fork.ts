import { randomUUID } from "node:crypto";
import { and, eq, inArray, or, sql } from "drizzle-orm";
import { issues, type Db } from "@paperclipai/db";
import { isUuidLike, type IssueCommentMetadata } from "@paperclipai/shared";
import { canActorReadAssetContent } from "./asset-content-access.js";
import { authorizationService, issueReadSqlCondition, projectReadSqlCondition, type AuthorizationActor } from "./authorization.js";

type Task = { id: string; companyId: string; projectId?: string | null; parentId?: string | null; assigneeAgentId?: string | null; assigneeUserId?: string | null; status?: string };

/**
 * Fork: what a company's export may carry is what its reader can open: the same question that the page of a task, a project or a file asks.
 * These stand in for the reads of an export. What the reader can't open is left out, and is not there when it is named.
 */
export function exportReader(db: Db, companyId: string, actor: AuthorizationActor) {
  const access = authorizationService(db);
  const openTasks = async <T extends Task>(rows: T[]) => {
    const decisions = await access.decideReads(actor, rows.map((task) => ({ type: "issue" as const, companyId: task.companyId, issueId: task.id, projectId: task.projectId,
      parentIssueId: task.parentId, assigneeAgentId: task.assigneeAgentId, assigneeUserId: task.assigneeUserId, status: task.status })));
    return rows.filter((_, index) => decisions[index]?.allowed);
  };
  /** The ids and numbers, among these, of tasks that the reader can't open. */
  const closedAmong = async (refs: Array<string | null | undefined>): Promise<ReadonlySet<string | null>> => {
    const asked = [...new Set(refs.filter((ref): ref is string => !!ref))];
    const closed = new Set<string | null>();
    // In parts, as decideReads does: a large company has more parents than one query takes.
    for (let from = 0; from < asked.length; from += 500) {
      const part = asked.slice(from, from + 500);
      const rows = await db.select({ id: issues.id, identifier: issues.identifier, companyId: issues.companyId, projectId: issues.projectId, parentId: issues.parentId,
        assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, status: issues.status }).from(issues)
        .where(and(eq(issues.companyId, companyId), or(inArray(issues.id, part.filter(isUuidLike)), inArray(issues.identifier, part.filter((ref) => !isUuidLike(ref))))));
      const open = new Set(await openTasks(rows));
      for (const row of rows) if (!open.has(row)) closed.add(row.id).add(row.identifier);
    }
    return closed;
  };
  /** The tasks that the reader can open. A parent that he can't open is no parent here, so no warning counts it. */
  const tasks = async <T extends Task>(rows: T[]) => {
    const open = await openTasks(rows);
    const closed = await closedAmong(open.map((task) => task.parentId));
    return open.map((task) => task.parentId && closed.has(task.parentId) ? { ...task, parentId: null } : task);
  };
  /** What a comment's details say of other tasks: a link to one that the reader can't open goes. */
  const comments = async <T extends { metadata?: IssueCommentMetadata | null }>(rows: T[]) => {
    const links = rows.flatMap(({ metadata }) => [metadata?.chatMessage?.sourceTaskId, ...(metadata?.sections ?? []).flatMap((section) => section.rows.flatMap((row) => row.type === "issue_link" ? [row.issueId, row.identifier] : []))]);
    const closed = await closedAmong(links);
    if (closed.size === 0) return rows;
    return rows.map((comment) => {
      if (!comment.metadata) return comment;
      const { chatMessage, ...metadata } = comment.metadata;
      const sections = (metadata.sections ?? []).map((section) => ({ ...section, rows: section.rows.filter((row) => row.type !== "issue_link" || !(closed.has(row.issueId ?? "") || closed.has(row.identifier ?? ""))) }));
      return { ...comment, metadata: { ...metadata, ...(chatMessage && !closed.has(chatMessage.sourceTaskId) ? { chatMessage } : {}), sections: sections.filter((section) => section.rows.length > 0) } };
    });
  };
  const projects = async <T extends { id: string; companyId: string }>(rows: T[]) => {
    const decisions = await access.decideReads(actor, rows.map((project) => ({ type: "project" as const, companyId: project.companyId, projectId: project.id })));
    return rows.filter((_, index) => decisions[index]?.allowed);
  };
  const one = async <T>(row: T | null, open: (rows: T[]) => Promise<T[]>) => row ? (await open([row]))[0] ?? null : null;
  /** Whether this reader opens everything: asked of a private task and a private project that nobody has, so the answer says nothing about what there is. */
  const opensEverything = async () => {
    // An assistant connection is never an instance admin, as in decide().
    const reader = actor.source === "mcp_oauth" ? { ...actor, isInstanceAdmin: false, ignoreInstanceAdmin: true } : actor;
    const madeUp = JSON.stringify({ id: randomUUID(), company_id: companyId, visibility: "private", origin_kind: "manual" });
    const [answer] = await db.execute<{ all: boolean }>(sql`select
      (select ${await issueReadSqlCondition(db, reader)} from jsonb_populate_record(null::issues, ${madeUp}::text::jsonb) as "issues")
      and (select ${await projectReadSqlCondition(db, reader)} from jsonb_populate_record(null::projects, ${madeUp}::text::jsonb) as "projects") as "all"`);
    return answer?.all === true;
  };
  return {
    /** Said whether something was left out or not, and never with a number. */
    warnings: async () => await opensEverything() ? [] : ["Private work of other people isn't in this export."],
    issues: <S extends {
      list(...args: never[]): Promise<Task[]>; getById(id: string): Promise<Task | null>; getByIdentifier(id: string): Promise<Task | null>;
      listComments(...args: never[]): Promise<Array<{ metadata?: IssueCommentMetadata | null }>>;
      getRelationSummaries(...args: never[]): Promise<{ blockedBy: Array<{ id: string }>; blocks: Array<{ id: string }> }>;
    }>(service: S): S => ({
      ...service,
      listComments: async (...args: Parameters<S["listComments"]>) => comments(await service.listComments(...args)),
      getRelationSummaries: async (...args: Parameters<S["getRelationSummaries"]>) => {
        const { blockedBy, blocks } = await service.getRelationSummaries(...args);
        const closed = await closedAmong([...blockedBy, ...blocks].map((task) => task.id));
        return { blockedBy: blockedBy.filter((task) => !closed.has(task.id)), blocks: blocks.filter((task) => !closed.has(task.id)) };
      },
      list: async (...args: Parameters<S["list"]>) => tasks(await service.list(...args)),
      getById: async (id: string) => one(await service.getById(id), tasks),
      getByIdentifier: async (id: string) => one(await service.getByIdentifier(id), tasks),
    }),
    projects,
    /** A routine of a project goes with it. */
    routines: async <T extends { projectId: string | null; companyId: string }>(rows: T[]) => {
      const ids = [...new Map(rows.flatMap((routine) => routine.projectId ? [[routine.projectId, { id: routine.projectId, companyId: routine.companyId }] as const] : [])).values()];
      const open = new Set((await projects(ids)).map((project) => project.id));
      return rows.filter((routine) => !routine.projectId || open.has(routine.projectId));
    },
    file: async <T extends Parameters<typeof canActorReadAssetContent>[2]>(row: T | null) => row && await canActorReadAssetContent(db, actor, row) ? row : null,
  };
}
export type ExportReader = ReturnType<typeof exportReader>;
