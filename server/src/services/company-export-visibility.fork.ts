// Fork: export respects task visibility. What one requester may take out in a company export. Every
// answer comes from the same decisions the product's own read routes use; this file adds no rule.
import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import type { AnyPgColumn } from "drizzle-orm/pg-core";
import type { Db } from "@paperclipai/db";
import { issues } from "@paperclipai/db";
import { isUuidLike, type IssueCommentMetadata } from "@paperclipai/shared";
import { canActorReadAssetContent } from "./asset-content-access.js";
import { authorizationService, type AuthorizationActor } from "./authorization.js";

/** Who the export is for. "system" is an internal caller with no requester: nothing is left out. */
export type CompanyExportRequester = AuthorizationActor | "system";

export const UNREADABLE_TASKS_EXPORT_WARNING = "Tasks you can't open are not in this export.";

const QUERY_CHUNK = 5_000;

function chunks<T>(values: T[]): T[][] {
  const result: T[][] = [];
  for (let offset = 0; offset < values.length; offset += QUERY_CHUNK) result.push(values.slice(offset, offset + QUERY_CHUNK));
  return result;
}

/** `column in (ids)` with one bound parameter, however many ids there are. */
export function inIdList(column: AnyPgColumn, ids: Iterable<string>, type: "uuid" | "text" = "uuid"): SQL {
  const list = JSON.stringify([...ids]);
  return type === "uuid"
    ? sql`${column} in (select jsonb_array_elements_text(${list}::jsonb)::uuid)`
    : sql`${column} in (select jsonb_array_elements_text(${list}::jsonb))`;
}

/** The instance admin and the single-user local board, as assertInstanceAdmin names them. A narrowed key is neither. */
export function exportsWholeCompany(requester: CompanyExportRequester) {
  if (!requester) throw new Error("A company export needs a requester");
  return requester === "system" || (requester.type === "board" && (requester.source === "local_implicit"
    || (requester.isInstanceAdmin === true && !requester.ignoreInstanceAdmin && requester.source !== "mcp_oauth")));
}

export type CompanyExportReader = NonNullable<ReturnType<typeof companyExportReader>>;

/** Null when the export stays whole. A missing requester is an error, never a whole export. */
export function companyExportReader(db: Db, companyId: string, requester: CompanyExportRequester) {
  if (exportsWholeCompany(requester)) return null;
  const actor = requester as AuthorizationActor;
  // An agent run that acts for a person gets what that person may read too: the agent's own wider
  // rights (an owner's primary agent reads the whole company) never add to it.
  const people = actor.type === "agent"
    ? [...new Set([actor.onBehalfOfUserId, actor.authorizingUserId].flatMap((id) => id?.trim() ? [id.trim()] : []))] : [];
  const readers: AuthorizationActor[] = [actor, ...people.map((userId): AuthorizationActor => ({
    type: "board", source: "session", userId, companyIds: [companyId], memberships: actor.onBehalfOfMemberships,
  }))];
  const access = authorizationService(db);
  const decided = new Map<string, boolean>();

  async function allowedToAll(resources: Parameters<typeof access.decideReads>[1]) {
    const allowed = resources.map(() => true);
    for (const reader of readers) {
      const decisions = await access.decideReads(reader, resources);
      decisions.forEach((decision, index) => { allowed[index] &&= decision.allowed; });
    }
    return allowed;
  }

  /** The task page's issue:read decision, batched. Ids that are no task of this company are not readable. */
  async function readableIssues(ids: Iterable<string>): Promise<Set<string>> {
    const wanted = [...new Set(ids)];
    const unknown = wanted.filter((id) => !decided.has(id));
    for (const id of unknown) decided.set(id, false);
    const rows = [];
    for (const chunk of chunks(unknown)) {
      rows.push(...await db.select({
        id: issues.id, companyId: issues.companyId, projectId: issues.projectId, parentId: issues.parentId,
        assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, status: issues.status,
        originKind: issues.originKind, originId: issues.originId, responsibleUserId: issues.responsibleUserId,
      }).from(issues).where(and(eq(issues.companyId, companyId), inArray(issues.id, chunk))));
    }
    const allowed = await allowedToAll(rows.map(({ id, parentId, ...row }) => ({
      ...row, type: "issue" as const, issueId: id, parentIssueId: parentId,
    })));
    rows.forEach((row, index) => decided.set(row.id, allowed[index]!));
    return new Set(wanted.filter((id) => decided.get(id)));
  }

  return {
    readers,
    issues: readableIssues,

    async projects(ids: string[]): Promise<Set<string>> {
      const allowed = await allowedToAll(ids.map((projectId) => ({ type: "project" as const, companyId, projectId })));
      return new Set(ids.filter((_, index) => allowed[index]));
    },

    /** Comment metadata without the task links that name a task the requester may not open. */
    async commentMetadata(all: Array<IssueCommentMetadata | null | undefined>) {
      const links = all.flatMap((metadata) => metadata?.sections?.flatMap((section) =>
        section.rows.flatMap((row) => row.type === "issue_link" ? [row] : [])) ?? []);
      const identifiers = [...new Set(links.flatMap((row) => row.identifier ? [row.identifier] : []))];
      const idByIdentifier = new Map<string, string>();
      for (const chunk of chunks(identifiers)) {
        for (const row of await db.select({ id: issues.id, identifier: issues.identifier }).from(issues)
          .where(and(eq(issues.companyId, companyId), inArray(issues.identifier, chunk)))) {
          idByIdentifier.set(row.identifier!, row.id);
        }
      }
      const targets = new Map(links.map((row) => [row, [
        ...(row.issueId && isUuidLike(row.issueId) ? [row.issueId] : []),
        ...(row.identifier && idByIdentifier.has(row.identifier) ? [idByIdentifier.get(row.identifier)!] : []),
      ]]));
      const readable = await readableIssues([...targets.values()].flat());
      return all.map((metadata) => metadata?.sections ? {
        ...metadata,
        sections: metadata.sections.map((section) => ({
          ...section,
          rows: section.rows.filter((row) => {
            if (row.type !== "issue_link") return true;
            const ids = targets.get(row)!;
            return ids.length > 0 && ids.every((id) => readable.has(id));
          }),
        })).filter((section) => section.rows.length > 0),
      } : metadata);
    },

    async asset(asset: Parameters<typeof canActorReadAssetContent>[2]) {
      for (const reader of readers) {
        if (!await canActorReadAssetContent(db, reader, asset)) return false;
      }
      return true;
    },

    /** As GET /agents/:id/instructions-bundle: any board member, or an agent with agent_config:read for it. */
    async agentInstructions(agentId: string) {
      if (actor.type !== "agent") return true;
      return (await access.decide({
        actor,
        action: "agent_config:read",
        resource: { type: "agent", companyId, agentId },
        scope: { targetAgentId: agentId },
      })).allowed;
    },
  };
}
