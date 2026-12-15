import { and, eq } from "drizzle-orm";
import { agents, companies, heartbeatRuns, type Db } from "@paperclipai/db";
import {
  SEARCH_TRACES,
  SEARCH_TRACES_DEFINITION,
  defaultSearchTracesDeps,
  executeSearchTraces,
  traceSearchEnabled,
} from "@paperclipai/trace-search";
import { logger } from "../../middleware/logger.js";

export { SEARCH_TRACES, SEARCH_TRACES_DEFINITION };

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Whether this server offers search_traces to a run of this company.
 * PAPERCLIP_TRACE_SEARCH_ENABLED=true turns it on (off by default). When
 * PAPERCLIP_TRACE_SEARCH_COMPANY_IDS (comma-separated company ids) is set, only
 * those companies are offered the tool; the others have no index to search.
 */
export function traceSearchAdvertised(companyId: string): boolean {
  if (!traceSearchEnabled()) return false;
  const allowed = process.env.PAPERCLIP_TRACE_SEARCH_COMPANY_IDS?.split(",").map(id => id.trim().toLowerCase()).filter(Boolean);
  return !allowed?.length || allowed.includes(companyId.toLowerCase());
}

/**
 * The product run page for a hit, or null. The run must belong to the company
 * bound to the calling run; its agent and the company's page prefix come from
 * the database, never from the index.
 */
export function runLinkResolver(db: Db, companyId: string) {
  const links = new Map<string, Promise<string | null>>();
  return (hit: { run_id: string | null }): Promise<string | null> => {
    const runId = hit.run_id;
    if (!runId || !UUID.test(runId)) return Promise.resolve(null);
    let link = links.get(runId);
    if (!link) {
      link = db.select({ agentId: heartbeatRuns.agentId, prefix: companies.issuePrefix }).from(heartbeatRuns)
        .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
        .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)))
        .limit(1)
        .then(([row]) => row?.prefix ? `/${row.prefix}/agents/${row.agentId}/runs/${runId}` : null);
      links.set(runId, link);
    }
    return link;
  };
}

/** The agent's current name, or null when the agent is not in the bound company. */
export function agentNameResolver(db: Db, companyId: string) {
  const names = new Map<string, Promise<string | null>>();
  return (agentId: string): Promise<string | null> => {
    if (!UUID.test(agentId)) return Promise.resolve(null);
    let name = names.get(agentId);
    if (!name) {
      name = db.select({ name: agents.name }).from(agents)
        .where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)))
        .limit(1)
        .then(([row]) => row?.name ?? null);
      names.set(agentId, name);
    }
    return name;
  };
}

/**
 * Runs search_traces for the company bound to the calling run. The agent's
 * arguments cannot name a company. Argument and search-service errors come
 * back as a failed tool outcome; the search service's own message is logged
 * on the server only.
 */
export async function callSearchTraces(db: Db, binding: { companyId: string; runId: string }, input: unknown) {
  try {
    return await executeSearchTraces({ companyId: binding.companyId }, input,
      { ...defaultSearchTracesDeps(), resolveLink: runLinkResolver(db, binding.companyId),
        resolveAgentName: agentNameResolver(db, binding.companyId) });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    if (/^(search_traces|trace_search)_/.test(message)) {
      return { outcome: "failed", code: message.split(":")[0], message };
    }
    const name = error instanceof Error ? error.name : "Error";
    logger.warn({ err: error, runId: binding.runId }, "search_traces failed");
    return { outcome: "failed", code: "search_traces_unavailable", message: `Trace search failed (${name}). Try again later.` };
  }
}
