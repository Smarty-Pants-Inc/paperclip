// The figures of a live dashboard: what Paperclip has on its agents and tasks just now.
//
// WHOSE RIGHTS? Always those of whoever asks, a person or an agent, and there is no way to ask as somebody else:
//   - A figure counts what its reader would find in Paperclip's own lists, by the same rules. What they may not read isn't
//     counted, named or hinted at: nothing says that there is more.
//   - The page keeps only which figure it shows. The values never go into the document, its history or its Markdown, nor
//     through the documents' process, and nothing is kept here: the next reader's are read anew.
import { type Db } from "@paperclipai/db";
import type { SmartFigure, SmartFigureItem, SmartFigureName } from "@paperclipai/shared";
import type { Request } from "express";
import { accessService, agentService, issueService } from "../services/index.js";
import { issueReadSqlCondition } from "../services/authorization.js";
import { ISSUE_LIST_MAX_LIMIT, type IssueFilters } from "../services/issues.js";

const OPEN = ["in_progress", "in_review", "blocked", "todo", "backlog"];
const DAY_MS = 24 * 60 * 60_000;
/** So many are named; the number counts all of them. */
const NAMED = 12;

export async function readSmartFigures(db: Db, actor: Request["actor"], companyId: string, names: readonly SmartFigureName[]) {
  const access = accessService(db);
  const issues = issueService(db);
  const readCondition = await issueReadSqlCondition(db, actor);
  /** Somebody who may not read the company as a whole is asked about for each task, as in the list of tasks. */
  const whole = (await access.decide({ actor, action: "company_scope:read", resource: { type: "company", companyId } })).allowed;

  async function list(filters: IssueFilters, limit = ISSUE_LIST_MAX_LIMIT) {
    const found: Awaited<ReturnType<typeof issues.list>> = [];
    const page = whole ? Math.min(limit, ISSUE_LIST_MAX_LIMIT) : ISSUE_LIST_MAX_LIMIT;
    for (let offset = 0; ; offset += page) {
      const rows = await issues.list(companyId, { ...filters, readCondition, listProjection: "index", sortField: "updated", sortDir: "desc", limit: page, offset });
      const decisions = whole ? null : await access.decideReads(actor, rows.map((t) => ({
        type: "issue" as const, companyId: t.companyId, issueId: t.id, projectId: t.projectId, parentIssueId: t.parentId,
        assigneeAgentId: t.assigneeAgentId, assigneeUserId: t.assigneeUserId, status: t.status,
      })));
      found.push(...rows.filter((_, i) => !decisions || decisions[i]?.allowed));
      if (rows.length < page || found.length >= limit) return found.slice(0, limit);
    }
  }
  const count = async (status: string) => (whole ? issues.count(companyId, { status, readCondition }) : (await list({ status }, Infinity)).length);
  const named = (t: Awaited<ReturnType<typeof list>>[number]): SmartFigureItem => ({ id: t.id, title: t.title, state: t.status, detail: null, at: t.updatedAt.toISOString() });

  const read: Record<SmartFigureName, () => Promise<SmartFigure | null>> = {
    "org.tasks": async () => {
      const states: Record<string, number> = {};
      for (const status of OPEN) states[status] = await count(status);
      return { number: Object.values(states).reduce((n, x) => n + x, 0), states, items: (await list({ status: OPEN }, NAMED)).map(named) };
    },
    "org.blocked": async () => ({ number: await count("blocked"), states: {}, items: (await list({ status: "blocked" }, NAMED)).map(named) }),
    "org.done": async () => {
      const since = Date.now() - DAY_MS;
      const done = (await list({ status: "done", updatedSince: new Date(since).toISOString() }, Infinity)).filter((t) => (t.completedAt ?? t.updatedAt).getTime() > since);
      return { number: done.length, states: {}, items: done.slice(0, NAMED).map(named) };
    },
    "org.agents": async () => {
      const all = await agentService(db).list(companyId);
      const may = async (resource: { type: "company"; companyId: string } | { type: "agent"; companyId: string; agentId: string }) => (await access.decide({ actor, action: "agent:read", resource })).allowed;
      // As in the list of agents: a person may read all of them or none, an agent is asked about for each.
      if (actor.type === "board" && !(await may({ type: "company", companyId }))) return null;
      const allowed = actor.type === "board" ? null : await Promise.all(all.map((a) => may({ type: "agent", companyId, agentId: a.id })));
      const agents = all.filter((_, i) => !allowed || allowed[i]);
      // What an agent works on is named only by a task that this reader may read.
      const task = new Map((await list({ status: "in_progress" }, Infinity)).reverse().map((t) => [t.assigneeAgentId, t.title]));
      const states: Record<string, number> = {};
      for (const a of agents) states[a.status] = (states[a.status] ?? 0) + 1;
      const items = agents.map((a): SmartFigureItem => ({ id: a.id, title: a.name, state: a.status, detail: (a.status === "running" && task.get(a.id)) || a.title || null, at: a.updatedAt.toISOString() }));
      return { number: states.running ?? 0, states, items };
    },
  };
  const figures: Partial<Record<SmartFigureName, SmartFigure | null>> = {};
  for (const name of new Set(names)) figures[name] = await read[name]();
  return figures;
}
