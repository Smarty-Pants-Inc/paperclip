import { agentsToldSignIns } from "../comment-sign-ins.js";
import { withoutSignInNote } from "./turn-sign-in-note.js";
import { and, eq, inArray } from "drizzle-orm";
import { agents, companies, heartbeatRuns, type Db } from "@paperclipai/db";
import type * as TraceSearchPackage from "@paperclipai/trace-search";
import { authorizationService, type AuthorizationActor } from "../authorization.js";
import { getHeartbeatRunReadDecisions } from "../heartbeat-run-privacy.js";
import { instanceSettingsService } from "../instance-settings.js";
import { secretOutputForms } from "../agent-identity-redaction.js";
import { companyRegisteredSecretValues, redactRegisteredSecretValues, registeredSecretValuesForRuns } from "../run-secret-redaction.js";
import { redactCurrentUserValue } from "../../log-redaction.js";
import { redactEventPayload } from "../../redaction.js";
import { logger } from "../../middleware/logger.js";
import { productWouldRedact } from "./trace-search-redaction.js";
import { encodedValueForms, hasUnsafeView, holdsEncodedValue, type EncodedForms } from "./trace-search-encoded-forms.js";
import { traceSearchDenyLocation, traceSearchDenyRuns } from "./trace-search-deny-list.js";

type TraceSearch = typeof TraceSearchPackage;

/** The tool's name. The package's definition must carry the same one, or the tool stays off. */
export const SEARCH_TRACES = "search_traces";

/**
 * One ranked query asks the index for up to this many candidates, the most one
 * QueryVectors query can rank (the package's LIMITS.maxCandidates, 10,000), and
 * reads them page by page with nextToken until the caller's limit of eligible
 * hits is met or the index has no more. The candidate budget is therefore
 * separate from the requested count: withheld or unreadable hits never end a
 * search early. At most this many pages are read, a guard against a
 * continuation that never ends; reaching it counts as incomplete coverage.
 */
const MAX_PAGES = 200;
/** How many withheld entries one search names in the server's log. The rest are only counted. */
const MAX_WITHHELD_NAMED = 50;
/**
 * Told to the agent when a search stopped at a bound (the candidate budget or
 * MAX_PAGES) before its limit was met. It says nothing of what was withheld.
 */
const INCOMPLETE_NOTE = "Not every match could be checked, so more results may exist. Narrow the search (a time range, a run or an agent) to see them.";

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
 * is true, PAPERCLIP_TRACE_SEARCH_COMPANY_IDS (comma-separated company
 * ids) lists the company, the company has a deny-list object location
 * configured in PAPERCLIP_TRACE_SEARCH_DENY_URIS, AND a query role is set in
 * PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN to read it with. An absent or empty
 * list admits no company; a company with no deny-list location, or a server
 * with no query role, has search disabled (never unfiltered search).
 */
export function traceSearchDefinition(companyId: string): Record<string, unknown> | null {
  if (!traceSearch?.traceSearchEnabled()) return null;
  const allowed = (process.env.PAPERCLIP_TRACE_SEARCH_COMPANY_IDS ?? "").split(",").map(id => id.trim().toLowerCase()).filter(Boolean);
  if (!allowed.includes(companyId.toLowerCase())) return null;
  // The deny list is read only with the query role, never with the host's own credentials.
  if (!traceSearch.traceSearchQueryIdentity().credentials) return null;
  try {
    if (!traceSearchDenyLocation(companyId)) return null;
  } catch {
    return null;
  }
  return traceSearch.SEARCH_TRACES_DEFINITION;
}

/** What the failure log may say of an error: a name from this fixed set (else "other"), and a code from this fixed set. */
const LOGGED_ERROR_NAMES = new Set(["Error", "TypeError", "RangeError", "AbortError", "TimeoutError", "AccessDeniedException",
  "ValidationException", "ThrottlingException", "ServiceUnavailableException", "InternalServerException",
  "ResourceNotFoundException", "NotFoundException", "ConflictException", "ServiceQuotaExceededException",
  "TooManyRequestsException", "KmsDisabledException", "CredentialsProviderError"]);
const LOGGED_ERROR_CODES = new Set(["trace_search_assume_role_empty", "trace_search_client_required",
  "trace_search_company_id_invalid", "trace_search_embedder_required", "trace_search_exclude_run_ids_too_many",
  "trace_search_mode_invalid", "trace_search_queries_invalid", "trace_search_top_k_invalid",
  "trace_search_secret_tool_catalog_invalid", "trace_search_secret_tool_catalog_unavailable",
  "trace_search_deny_uris_invalid", "trace_search_deny_location_unset", "trace_search_deny_query_role_unset", "trace_search_deny_list_unreadable",
  "trace_search_deny_list_timeout",
  "trace_search_deny_list_invalid", "trace_search_deny_list_company_mismatch",
  "trace_search_deny_list_sum_mismatch", "trace_search_deny_list_unchecked", "trace_search_deny_list_stale",
  "search_traces_unavailable", "run_secret_registry_unreadable"]);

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
  trace_search_query_too_long: "The query is over 1,024 characters, so it was not searched. Shorten it.",
  trace_search_query_too_many_tokens: "The query is over 512 tokens, more than hybrid search can embed, so it was not searched. Shorten it, or search with mode bm25, which has no token limit.",
  trace_search_query_word_too_long: "The query has a word over 255 bytes, which full-text search skips, so it was not searched. Search for part of it, or filter by run_id.",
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
 * Both registries are used, values of any length, in ONE pass. The run-events
 * read applies only paperclipSecretRedactions at read time, because the product
 * masked the output registry's values when it wrote that output. A raw trace
 * was never written that way. So a value shorter than the company-wide floor
 * is masked here in its own run's hits. A malformed registry fails the call.
 * A hit holding a value registered anywhere in the company never reaches this
 * text: it is withheld first (holdsRegisteredValue).
 */
async function redactHitTexts(db: Db, companyId: string, hits: Array<{ runId: string; text: string }>) {
  if (!hits.length) return [];
  const currentUser = { enabled: (await instanceSettingsService(db).getGeneral()).censorUsernameInLogs };
  const values = await registeredSecretValuesForRuns(db, companyId, hits.map(hit => hit.runId));
  return hits.map(hit => redactRegisteredSecretValues(redactCurrentUserValue({
    id: hit.runId,
    text: String(redactEventPayload({ text: hit.text })?.text ?? ""),
  }, currentUser).text, values.get(hit.runId) ?? []));
}

/**
 * The secret values registered for any run of the company, from both
 * registries, as the screen below uses them. A trace passage is raw text. One
 * run's passage can quote a value that another run registered, or a value from
 * a run's environment (paperclipOutputSecretRedactions), which the product
 * masks only where it captures that run's own output.
 *
 * Only values with an output form of at least MIN_SECRET_OUTPUT_VALUE_LENGTH
 * (8) characters are used, that is, secretOutputForms([value]) is not empty.
 * This is the product's own floor for masking a value in output. A shorter
 * value is not screened company-wide, including in encoded or projected fields.
 * Only its own run's plain text gets the shorter-value mask in redactHitTexts.
 *
 * The values are read once per search call into ONE array, so the product
 * memoizes its forms, and they are not kept. A failed or unreadable read
 * throws, and the call fails closed with no hits.
 */
async function companyScreenValues(db: Db, companyId: string): Promise<ScreenValues> {
  const values = (await companyRegisteredSecretValues(db, companyId)).filter(value => secretOutputForms([value]).length > 0);
  return { values, encoded: encodedValueForms(values) };
}

/** The company's registered values, and their base64 and percent-encoded forms (withheld for, never masked in place). */
type ScreenValues = { values: string[]; encoded: EncodedForms };

function unsafeField(field: string | null, screen: ScreenValues | null) {
  if (typeof field !== "string" || !screen) return false;
  // Apply the decoding bound even when the registry has no eligible values.
  return hasUnsafeView(field, view =>
    redactRegisteredSecretValues(view, screen.values) !== view || holdsEncodedValue(view, screen.encoded));
}

/**
 * Whether a hit's stored fields hold a value registered in the company. The
 * product's own redaction decides, with its forms, escapes and edge rule. The
 * check runs on the RAW stored text before any sanitizer, like
 * productWouldRedact. The text after the passage's "[seq …]" header line is
 * also checked on its own: the edge rule sees only the start of the whole
 * string, so without this a body that begins inside a value (a value split
 * across two pieces) would not be found.
 */
function holdsRegisteredValue(hit: { text: string; role: string | null; ts: string | null }, screen: ScreenValues | null) {
  const body = hit.text.startsWith("[seq ") && hit.text.includes("\n") ? hit.text.slice(hit.text.indexOf("\n") + 1) : null;
  return [hit.text, body, hit.role, hit.ts].some(field => unsafeField(field, screen));
}

/**
 * Runs search_traces for the company bound to the calling run, as the run's
 * own actor (its agent and the person it acts for). The agent's arguments
 * cannot name a company. Hits from runs the actor cannot read are dropped
 * before the agent sees anything; only the count can be smaller. Ranking and
 * the limit apply to the readable hits: ONE ranked query is read page by page
 * (MAX_PAGES) until the limit is met or the index runs out; if a bound stopped
 * it first, the result carries INCOMPLETE_NOTE.
 * Each kept hit's text is redacted as that run's events are, and a hit whose
 * final fields (redacted text, run link, agent name) carry a credential is
 * withheld whole. So is a hit whose stored fields hold a secret value
 * registered for ANY run of the company (both registries, read once per call;
 * a failed read fails the call). The company's deny list is read and validated
 * once per call; every listed run is in `denied` before any readability query or
 * page filter, and an unreadable, malformed, or foreign list fails the whole
 * call with the unavailable refusal (fail closed, never unfiltered results).
 * Every failure is a failed tool outcome with a fixed
 * message: an argument the agent can fix gets its own fixed message; anything
 * else, including the search service's error (its name, logged on
 * the server only), is "Trace search failed. Try again later."
 */
export async function callSearchTraces(db: Db, binding: { companyId: string; runId: string }, actor: AuthorizationActor, input: unknown) {
  const search = traceSearch;
  if (!search) return UNAVAILABLE;
  try {
    const args = search.parseSearchTracesArgs(input);
    const listedRuns = await traceSearchDenyRuns(binding.companyId, search.traceSearchQueryIdentity());
    const deps = search.defaultSearchTracesDeps();
    const budget = search.LIMITS.maxCandidates;
    // What was said to an agent that is or was a person's primary agent stays out of the query itself: it can end with the note
    // that only the two are shown (turn-sign-in-note.ts). Withholding such a hit afterwards is too late: the reader cuts long
    // entries anywhere, and a ranked hit moves the others. The index still counts how rare a word is over all entries, these
    // included; only a reader that leaves the note out of the index changes that.
    const excludeInputOfAgentIds = await agentsToldSignIns(db, binding.companyId);
    const runs = new Map<string, { link: string | null; agent: string }>();
    const denied = new Set<string>(listedRuns);
    const isDenied = (id: string) => denied.has(id) || denied.has(id.toLowerCase());
    const seen = new Set<string>();
    let withheld = 0, packageWithheld = 0, notes = 0, returned = 0, pages = 0;
    const packageWithheldKeys: string[] = [], examined: string[] = [];
    let registered: ScreenValues | null = null;
    let next: Awaited<ReturnType<TraceSearch["searchTracesPage"]>>["next"] = null;
    const results: Array<{ text: string; link: string | null; run_id: string | null; agent: string; role: string | null; ts: string | null; entry_id: string }> = [];
    do {
      let page: Awaited<ReturnType<TraceSearch["searchTracesPage"]>>;
      try {
        page = await search.searchTracesPage({
          companyId: binding.companyId, query: args.query, mode: args.mode, topK: budget,
          since: args.since, until: args.until, runId: args.run_id, agentId: args.agent_id, role: args.role, excludeInputOfAgentIds,
        }, deps, next ?? undefined);
      } catch (error) {
        if (pages === 0 && (error as { name?: string } | null)?.name === "NotFoundException") {
          return { mode: args.mode, results: [], note: "This company's traces are not indexed yet." };
        }
        throw error;
      }
      pages++;
      returned += page.returned;
      packageWithheld += page.withheld;
      packageWithheldKeys.push(...page.withheldKeys);
      next = page.next;
      const fresh = page.hits.filter(hit => !seen.has(hit.key));
      for (const hit of fresh) seen.add(hit.key);
      const unclassified = [...new Set(fresh.map(hit => hit.run_id).filter((id): id is string =>
        id !== null && !runs.has(id) && !isDenied(id)))];
      const readable = await readableRuns(db, actor, binding.companyId, unclassified);
      for (const id of unclassified) {
        const run = readable.get(id);
        if (run) runs.set(id, run);
        else if (UUID.test(id)) denied.add(id);
      }
      const kept = fresh.filter(hit => hit.run_id !== null && !isDenied(hit.run_id) && runs.has(hit.run_id));
      if (kept.length && registered === null) registered = await companyScreenValues(db, binding.companyId);
      const texts = await redactHitTexts(db, binding.companyId, kept.map(hit => ({ runId: hit.run_id!, text: hit.text })));
      kept.forEach((hit, index) => {
        const run = runs.get(hit.run_id!)!;
        const final = { ...hit, text: texts[index]!, link: run.link, agent: run.agent };
        // The resolved fields (redacted text, run link, agent name) are screened again:
        // a hit with a credential in any of them is withheld whole, with no marker.
        if (results.length >= args.limit) return;
        examined.push(hit.key);
        // A hit whose stored text the product's own redaction would change is withheld whole too.
        // So is a hit whose stored fields hold a secret value registered for any run of the company.
        if (productWouldRedact(hit.text) || holdsRegisteredValue(hit, registered) || !search.hitIsShowable(final)) { withheld++; return; }
        // Screen the exact returned shape too. The resolved agent name and link
        // come from the database, not from the stored passage.
        const result = { text: final.text, link: final.link, run_id: hit.run_id, agent: final.agent,
          role: hit.role, ts: hit.ts, entry_id: hit.key };
        if (Object.values(result).some(field => unsafeField(field, registered))) { withheld++; return; }
        // The sign-in note's own entry is not searched (agentsToldSignIns). A copy in what an agent wrote or read is withheld too, but
        // counted apart and not named below: that list is short, and tells which entries to take out of the index for a credential.
        // Asked last, so a hit that carries both is named.
        if (withoutSignInNote(hit.text) !== hit.text) { examined.pop(); notes++; return; }
        results.push(result);
      });
    } while (next && results.length < args.limit && pages < MAX_PAGES);
    // Short of the limit, the search covered every candidate only if the index ran out before the budget (or the
    // page guard) did: a ranked list that filled the budget may go on beyond it.
    const incomplete = results.length < args.limit && (next !== null || returned >= budget);
    // The counts and the entries go to the server log only; the agent's result never mentions them. The entries are for whoever looks
    // after the index, to take them out of it. Each is named by the hash the ingest's own reports use, never by its key or its text.
    if (withheld || packageWithheld) {
      const shown = new Set(results.map(result => result.entry_id));
      const entries = [...packageWithheldKeys, ...examined.filter(key => !shown.has(key))].slice(0, MAX_WITHHELD_NAMED)
        .map(id => search.passageIdHash({ id }));
      logger.warn({ companyId: binding.companyId, runId: binding.runId, withheld, packageWithheld, entries },
        "search_traces withheld hits whose resolved fields carry a credential");
    }
    if (notes) logger.info({ companyId: binding.companyId, runId: binding.runId, notes }, "search_traces withheld hits that hold a copy of a sign-in note");
    return { mode: args.mode, results, ...(incomplete ? { note: INCOMPLETE_NOTE } : {}) };
  } catch (error) {
    const code = (error instanceof Error ? error.message : "").split(":")[0]!;
    if (Object.hasOwn(AGENT_REFUSALS, code)) return { outcome: "failed", code, message: AGENT_REFUSALS[code] };
    // Bounded: the error's name and, only for this package's own codes, its code. Never its message, stack or fields:
    // the service's error text can quote the request, and a query may hold a registered secret value.
    const errorName = error instanceof Error && LOGGED_ERROR_NAMES.has(error.name) ? error.name : "other";
    logger.warn({ runId: binding.runId, errorName, ...(LOGGED_ERROR_CODES.has(code) ? { code } : {}) }, "search_traces failed");
    return UNAVAILABLE;
  }
}
