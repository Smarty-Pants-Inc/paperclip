import { and, eq, inArray } from "drizzle-orm";
import { agents, companies, heartbeatRuns, type Db } from "@paperclipai/db";
import type * as TraceSearchPackage from "@paperclipai/trace-search";
import { authorizationService, type AuthorizationActor } from "../authorization.js";
import { getHeartbeatRunReadDecisions } from "../heartbeat-run-privacy.js";
import { instanceSettingsService } from "../instance-settings.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry, redactRegisteredSecretValues } from "../run-secret-redaction.js";
import { redactCurrentUserValue } from "../../log-redaction.js";
import { redactEventPayload } from "../../redaction.js";
import { logger } from "../../middleware/logger.js";
import { productWouldRedact } from "./trace-search-redaction.js";

type TraceSearch = typeof TraceSearchPackage;

/** The tool's name. The package's definition must carry the same one, or the tool stays off. */
export const SEARCH_TRACES = "search_traces";

/**
 * Each search round asks the index for up to this many times the requested
 * results (at most the index's own maximum), so hits from runs the caller
 * cannot read can be dropped and the caller still gets up to its limit.
 */
const OVERFETCH = 5;
/**
 * The index has no offset, so a later round reaches further candidates by
 * excluding the runs found unreadable so far. Rounds stop at the limit of
 * readable hits, when the index runs dry, or after this many.
 */
const ROUNDS = 3;
/** At most this many unreadable runs are excluded in one round. */
const MAX_EXCLUDED_RUNS = 100;

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

let traceSearch: TraceSearch | null = null;
let loading: Promise<TraceSearch | null> | null = null;

/**
 * Loads @paperclipai/trace-search once, and only when
 * PAPERCLIP_TRACE_SEARCH_ENABLED=true (off by default). The package is private
 * and is not published, so the server declares it as a devDependency, like the
 * private @paperclipai/paperclip-runner. The server's runtime bundle compiles
 * it in: bundle-runtime.mjs bundles every @paperclipai/ import (doc/DOCKER.md,
 * "runtime bundle"). A server installed from npm does not have it; there the
 * tool stays off and the reason is logged.
 */
export function traceSearchReady(): Promise<TraceSearch | null> {
  if (process.env.PAPERCLIP_TRACE_SEARCH_ENABLED !== "true") return Promise.resolve(null);
  return loading ??= import("@paperclipai/trace-search").then((module) => {
    if (module.SEARCH_TRACES !== SEARCH_TRACES) throw new Error(`trace-search names its tool ${module.SEARCH_TRACES}`);
    traceSearch = module;
    return module;
  }).catch((error: unknown) => {
    logger.error({ err: error }, "trace search is enabled but its package did not load; search_traces stays off");
    return null;
  });
}

/**
 * The search_traces definition when this server offers it to a run of this
 * company, else null. It is offered only when PAPERCLIP_TRACE_SEARCH_ENABLED
 * is true AND PAPERCLIP_TRACE_SEARCH_COMPANY_IDS (comma-separated company
 * ids) lists the company. An absent or empty list admits no company.
 */
export function traceSearchDefinition(companyId: string): Record<string, unknown> | null {
  if (!traceSearch?.traceSearchEnabled()) return null;
  const allowed = (process.env.PAPERCLIP_TRACE_SEARCH_COMPANY_IDS ?? "").split(",").map(id => id.trim().toLowerCase()).filter(Boolean);
  if (!allowed.includes(companyId.toLowerCase())) return null;
  return traceSearch.SEARCH_TRACES_DEFINITION;
}

const UNAVAILABLE = { outcome: "failed", code: "search_traces_unavailable", message: "Trace search failed. Try again later." } as const;

/** What the agent is told for each refusal it can fix. Fixed strings: no input or service text reaches it. */
const AGENT_REFUSALS: Record<string, string> = {
  search_traces_arguments_invalid: "The arguments must be one object matching the search_traces schema.",
  search_traces_argument_unknown: "search_traces does not accept one of these arguments; use only the fields in its schema.",
  search_traces_query_invalid: "query must be text of 1 to 1,024 characters.",
  search_traces_mode_invalid: "mode must be hybrid or bm25.",
  search_traces_limit_invalid: "limit must be a whole number from 1 to 25.",
  search_traces_since_invalid: "since must be non-empty text.",
  search_traces_until_invalid: "until must be non-empty text.",
  search_traces_run_id_invalid: "run_id must be a run's UUID.",
  search_traces_agent_id_invalid: "agent_id must be an agent's UUID.",
  search_traces_role_invalid: "role must be one of user, assistant, tool_call or tool_result.",
  trace_search_run_id_invalid: "run_id must be a run's UUID.",
  trace_search_agent_id_invalid: "agent_id must be an agent's UUID.",
  trace_search_role_invalid: "role must be one of user, assistant, tool_call or tool_result.",
  trace_search_query_empty: "query must not be empty.",
  trace_search_query_refused: "The query looks like it contains a credential, so it was not searched. Search without the secret.",
  trace_search_since_invalid: "since must be an ISO-8601 time.",
  trace_search_until_invalid: "until must be an ISO-8601 time.",
  trace_search_since_needs_timezone: "since needs a time zone: end it with Z or an offset such as +02:00.",
  trace_search_until_needs_timezone: "until needs a time zone: end it with Z or an offset such as +02:00.",
};

/**
 * The hits' runs that the caller may read, with each run's page link and agent
 * name. The rule is the run-events read's (routes/agents.ts, GET
 * /heartbeat-runs/:runId/events): the run is in the caller's company, the
 * caller has company_scope:read there, and canActorReadHeartbeatRun allows it
 * (a company-scoped run is readable; an issue-bound run needs issue:read on
 * its task, so a private task's runs follow the task ACL; a run with neither
 * is denied). It is decided now, at query time, because visibility can change
 * after a passage is indexed. A run missing from the database is denied.
 */
async function readableRuns(db: Db, actor: AuthorizationActor, companyId: string, runIds: Array<string | null>) {
  const readable = new Map<string, { link: string | null; agent: string }>();
  const ids = [...new Set(runIds.filter((id): id is string => typeof id === "string" && UUID.test(id)))];
  if (!ids.length) return readable;
  const access = authorizationService(db);
  const scope = await access.decide({ actor, action: "company_scope:read", resource: { type: "company", companyId } });
  if (!scope.allowed) return readable;
  const runs = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, scopeKind: heartbeatRuns.scopeKind,
    issueId: heartbeatRuns.issueId, agentId: heartbeatRuns.agentId, agentName: agents.name, prefix: companies.issuePrefix,
  }).from(heartbeatRuns)
    .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
    .leftJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, ids)));
  const allowed = await getHeartbeatRunReadDecisions(db, access, actor, runs);
  runs.forEach((run, index) => {
    if (allowed[index]) readable.set(run.id, {
      link: run.prefix ? `/${run.prefix}/agents/${run.agentId}/runs/${run.id}` : null,
      agent: run.agentName || run.agentId,
    });
  });
  return readable;
}

/**
 * Each kept hit's text, redacted as the run-events read redacts what it
 * returns (routes/agents.ts, GET /heartbeat-runs/:runId/events): the event
 * payload sanitizer, then the current-user censor, then the secrets
 * registered for that hit's own run. The registries are read in one batch.
 * Both of the run's registries: the values registered for it
 * (paperclipSecretRedactions) and the values its environment's secrets
 * resolved to (paperclipOutputSecretRedactions), which the product masks where
 * it captures the run's output but which the raw trace the index holds may
 * carry.
 */
async function redactHitTexts(db: Db, companyId: string, hits: Array<{ runId: string; text: string }>) {
  if (!hits.length) return [];
  const currentUser = { enabled: (await instanceSettingsService(db).getGeneral()).censorUsernameInLogs };
  const redactRuns = await createRunSecretRedactionRegistry(db).prepareRedactorForRuns(companyId, hits.map(hit => hit.runId));
  const sanitized = hits.map(hit => redactCurrentUserValue({
    id: hit.runId,
    text: String(redactEventPayload({ text: hit.text })?.text ?? ""),
  }, currentUser));
  const outputStore = createRunOutputSecretStore(db);
  const outputValues = new Map<string, string[]>();
  for (const runId of new Set(hits.map(hit => hit.runId))) {
    outputValues.set(runId, (await outputStore.valuesForRun(companyId, runId)).sort((a, b) => b.length - a.length));
  }
  return redactRuns(sanitized).map(hit => redactRegisteredSecretValues(hit.text, outputValues.get(hit.id) ?? []));
}

/**
 * Runs search_traces for the company bound to the calling run, as the run's
 * own actor (its agent and the person it acts for). The agent's arguments
 * cannot name a company. Hits from runs the actor cannot read are dropped
 * before the agent sees anything; only the count can be smaller. Ranking and
 * the limit apply to the readable hits: up to ROUNDS searches, each excluding
 * the runs found unreadable so far, fill the limit in the index's order.
 * Each kept hit's text is redacted as that run's events are, and a hit whose
 * final fields (redacted text, run link, agent name) carry a credential is
 * withheld whole. Every failure is a failed tool outcome with a fixed
 * message: an argument the agent can fix gets its own fixed message; anything
 * else, including the search service's error (its name and message, logged on
 * the server only), is "Trace search failed. Try again later."
 */
export async function callSearchTraces(db: Db, binding: { companyId: string; runId: string }, actor: AuthorizationActor, input: unknown) {
  const search = traceSearch;
  if (!search) return UNAVAILABLE;
  try {
    const args = search.parseSearchTracesArgs(input);
    const deps = search.defaultSearchTracesDeps();
    const topK = Math.min(args.limit * OVERFETCH, search.LIMITS.maxTopK);
    const runs = new Map<string, { link: string | null; agent: string }>();
    const denied = new Set<string>();
    const seen = new Set<string>();
    let withheld = 0;
    const results: Array<{ text: string; link: string | null; run_id: string | null; agent: string; role: string | null; ts: string | null; entry_id: string }> = [];
    for (let round = 0; round < ROUNDS && results.length < args.limit; round++) {
      let hits: Awaited<ReturnType<TraceSearch["searchTraces"]>>;
      try {
        hits = await search.searchTraces({
          companyId: binding.companyId, query: args.query, mode: args.mode, topK,
          since: args.since, until: args.until, runId: args.run_id, agentId: args.agent_id, role: args.role,
          ...(denied.size ? { excludeRunIds: [...denied].slice(0, MAX_EXCLUDED_RUNS) } : {}),
        }, deps);
      } catch (error) {
        if (round === 0 && (error as { name?: string } | null)?.name === "NotFoundException") {
          return { mode: args.mode, results: [], note: "This company's traces are not indexed yet." };
        }
        throw error;
      }
      const fresh = hits.filter(hit => !seen.has(hit.key));
      for (const hit of fresh) seen.add(hit.key);
      const unclassified = [...new Set(fresh.map(hit => hit.run_id).filter((id): id is string =>
        id !== null && !runs.has(id) && !denied.has(id)))];
      const readable = await readableRuns(db, actor, binding.companyId, unclassified);
      let newlyDenied = 0;
      for (const id of unclassified) {
        const run = readable.get(id);
        if (run) runs.set(id, run);
        else if (UUID.test(id)) { denied.add(id); newlyDenied++; }
      }
      // Later rounds exclude denied runs, so their new hits rank below the ones already kept.
      const kept = fresh.filter(hit => hit.run_id !== null && runs.has(hit.run_id));
      const texts = await redactHitTexts(db, binding.companyId, kept.map(hit => ({ runId: hit.run_id!, text: hit.text })));
      kept.forEach((hit, index) => {
        const run = runs.get(hit.run_id!)!;
        const final = { ...hit, text: texts[index]!, link: run.link, agent: run.agent };
        // The resolved fields (redacted text, run link, agent name) are screened again:
        // a hit with a credential in any of them is withheld whole, with no marker.
        if (results.length >= args.limit) return;
        // A hit whose stored text the product's own redaction would change is withheld whole too.
        if (productWouldRedact(hit.text) || !search.hitIsShowable(final)) { withheld++; return; }
        results.push({ text: final.text, link: final.link, run_id: hit.run_id, agent: final.agent,
          role: hit.role, ts: hit.ts, entry_id: hit.key });
      });
      if (hits.length < topK || newlyDenied === 0 || denied.size > MAX_EXCLUDED_RUNS) break;
    }
    // The count goes to the server log only; the agent's result never mentions it.
    if (withheld) logger.warn({ runId: binding.runId, withheld }, "search_traces withheld hits whose resolved fields carry a credential");
    return { mode: args.mode, results };
  } catch (error) {
    const code = (error instanceof Error ? error.message : "").split(":")[0]!;
    if (Object.hasOwn(AGENT_REFUSALS, code)) return { outcome: "failed", code, message: AGENT_REFUSALS[code] };
    logger.warn({ err: error, runId: binding.runId }, "search_traces failed");
    return UNAVAILABLE;
  }
}
