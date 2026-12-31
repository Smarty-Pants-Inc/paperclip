import { QueryVectorsCommand, type QueryVectorsCommandInput } from "@aws-sdk/client-s3vectors";
import type { Embedder } from "./embedder.js";
import type { VectorsClient } from "./ingest.js";
import { createHash } from "node:crypto";
import { credentialMatches } from "./credential-check.js";
import { isPassageKey, isRole, isToolName, isUuid } from "./passage.js";
import { LIMITS, TEXT_FIELD, traceIndexName, traceSearchBucket } from "./spec.js";

/** What reports may say about a query: a hash of it, never its text. */
export function queryHash(query: string): string {
  return createHash("sha256").update(query).digest("hex").slice(0, 16);
}

export type SearchMode = "bm25" | "vector" | "hybrid";

export type SearchRequest = {
  /** The caller's company, bound by the server. Never taken from the agent. */
  companyId: string;
  query: string;
  mode?: SearchMode;
  topK?: number;
  since?: string;
  until?: string;
  runId?: string;
  agentId?: string;
  role?: string;
  tool?: string;
  /**
   * Server only, never an agent argument: runs to leave out (UUIDs, at most 100), so a caller
   * that drops unreadable runs after a search can ask again for the next candidates
   * (S3 Vectors has no offset). Sent as run_id $nin (s3-vectors-metadata-filtering.html, read 2026-12-15).
   */
  excludeRunIds?: string[];
  /** Server only, never an agent argument: agents (UUIDs) whose input (role user) is left out of the search. */
  excludeInputOfAgentIds?: string[];
};

export type SearchHit = {
  run_id: string | null;
  agent_id: string | null;
  agent: string | null;
  role: string | null;
  ts: string | null;
  text: string;
  link: string | null;
  source: string | null;
  /** The vector key: <run_id>#<seq>, or <run_id>#<seq>.<k> for a sub-piece. */
  key: string;
  scores: { fused?: number; bm25?: number; distance?: number };
};

export type SearchDeps = { client: VectorsClient; embedder?: Embedder; bucket?: string };
/** The hits that passed the output check, and how many were withheld (fail closed). */
export type SearchResult = { hits: SearchHit[]; withheld: number };
/** Where a ranked query continues: the same request with this token, and the same query vector. */
export type SearchContinuation = { nextToken: string; queryVector: Float32Array | null };
/** One page of a ranked query: its hits, the withheld count and entries, how many it returned in all, and its continuation. */
export type SearchPage = SearchResult & { withheldKeys: string[]; returned: number; next: SearchContinuation | null };

const text = (value: unknown) => typeof value === "string" && value.length > 0 ? value : null;

/** The S3 Vectors metadata filter for the optional narrowing fields. */
export function searchFilter(request: Pick<SearchRequest, "since" | "until" | "runId" | "agentId" | "role" | "tool" | "excludeRunIds" | "excludeInputOfAgentIds">) {
  const clauses: Record<string, unknown>[] = [];
  const epoch = (value: string | undefined, name: string) => {
    if (value === undefined) return undefined;
    // Require an explicit zone: without one, Date.parse reads the server's local time and the cutoff shifts.
    if (!/(?:[zZ]|[+-]\d{2}:?\d{2})$/.test(value.trim())) throw new Error(`trace_search_${name}_needs_timezone`);
    const ms = Date.parse(value);
    if (!Number.isFinite(ms)) throw new Error(`trace_search_${name}_invalid`);
    return ms;
  };
  const since = epoch(request.since, "since"), until = epoch(request.until, "until");
  // A passage overlaps [since, until] when it ends at or after since and starts at or before until.
  if (since !== undefined) clauses.push({ ts_end: { $gte: since } });
  if (until !== undefined) clauses.push({ ts_start: { $lte: until } });
  // Each filter value must have its stored field's shape, and carry no credential, before it is sent.
  const shapes = { run_id: isUuid, agent_id: isUuid, role: isRole, tool: isToolName } as const;
  for (const [key, value] of [["run_id", request.runId], ["agent_id", request.agentId], ["role", request.role], ["tool", request.tool]] as const) {
    if (value === undefined) continue;
    if (!shapes[key](value) || credentialMatches(value).length) throw new Error(`trace_search_${key}_invalid`);
    clauses.push({ [key]: { $eq: value } });
  }
  if (request.excludeRunIds !== undefined) {
    if (!Array.isArray(request.excludeRunIds)) throw new Error("trace_search_run_id_invalid");
    const excluded = [...new Set(request.excludeRunIds)];
    if (excluded.some(value => !isUuid(value) || credentialMatches(value).length)) throw new Error("trace_search_run_id_invalid");
    if (excluded.length > 100) throw new Error("trace_search_exclude_run_ids_too_many");
    if (excluded.length) clauses.push({ run_id: { $nin: excluded } });
  }
  if (request.excludeInputOfAgentIds?.length) {
    if (request.excludeInputOfAgentIds.some(value => !isUuid(value))) throw new Error("trace_search_agent_id_invalid");
    const notInput = { role: { $ne: "user" } };
    // One query may compare at most 100 values (s3-vectors-metadata-filtering.html, Filter constraints per query, read
    // 2026-12-24). With more agents than fit beside the other clauses, no agent's input is searched.
    clauses.push(request.excludeInputOfAgentIds.length > 80 ? notInput
      : { $or: [notInput, { agent_id: { $nin: request.excludeInputOfAgentIds } }] });
  }
  return clauses.length === 0 ? undefined : clauses.length === 1 ? clauses[0] : { $and: clauses };
}

/** A query longer than the text side accepts is refused, never shortened. */
function withinCharBudget(query: string): string {
  if (query.length > LIMITS.queryTextChars) throw new Error("trace_search_query_too_long");
  return query;
}

/**
 * Full-text search skips any word over 255 bytes, in the index and in the query, at Unicode word boundaries
 * (s3-vectors-ingesting-full-text-data.html, Considerations; s3-vectors-configuring-full-text-search.html, standard
 * analyzer; read 2026-12-16). Such a query would search without that word, so it is refused instead.
 */
const MAX_TEXT_WORD_BYTES = 255;
const words = new Intl.Segmenter(undefined, { granularity: "word" });
function withinWordBudget(query: string): void {
  for (const { segment, isWordLike } of words.segment(query)) {
    if (isWordLike && Buffer.byteLength(segment) > MAX_TEXT_WORD_BYTES) throw new Error("trace_search_query_word_too_long");
  }
}

/** The QueryVectors input for one search; the query vector is supplied for vector and hybrid modes. */
export function queryInput(request: SearchRequest, queryVector: Float32Array | null, bucket: string,
  maxTopK: number = LIMITS.maxTopK): QueryVectorsCommandInput {
  const mode = request.mode ?? "hybrid";
  const topK = Math.min(Math.max(Math.trunc(request.topK ?? 10), 1), maxTopK);
  const filter = searchFilter(request);
  return {
    vectorBucketName: bucket,
    indexName: traceIndexName(request.companyId),
    topK,
    ...(mode !== "bm25" && queryVector ? { queryVector: { float32: Array.from(queryVector) } } : {}),
    // The whole query, never a cut of it: a query over the budget is refused before this (searchTracesPage).
    ...(mode !== "vector" ? { queryTexts: [{ text: withinCharBudget(request.query), metadataKey: TEXT_FIELD }] } : {}),
    ...(filter ? { filter: filter as QueryVectorsCommandInput["filter"] } : {}),
    returnMetadata: true,
    returnScores: mode !== "vector",
    returnDistance: mode !== "bm25",
  };
}

/** Map one QueryVectors result to the tool's hit shape. */
export function toHit(vector: { key?: string; distance?: number; scores?: { fused?: number; bm25Scores?: Array<{ score?: number }>; vectorDistance?: number }; metadata?: unknown }): SearchHit {
  const metadata = (vector.metadata && typeof vector.metadata === "object" ? vector.metadata : {}) as Record<string, unknown>;
  const bm25 = vector.scores?.bm25Scores?.reduce((sum, item) => sum + (item.score ?? 0), 0);
  const distance = vector.distance ?? vector.scores?.vectorDistance;
  return {
    run_id: text(metadata.run_id),
    agent_id: text(metadata.agent_id),
    agent: text(metadata.agent_name) ?? text(metadata.agent_id),
    role: text(metadata.role),
    ts: text(metadata.ts) ?? (typeof metadata.ts_start === "number" ? new Date(metadata.ts_start).toISOString() : null),
    text: text(metadata.text) ?? "",
    link: text(metadata.link),
    source: text(metadata.source),
    key: vector.key ?? "",
    scores: {
      ...(vector.scores?.fused !== undefined ? { fused: vector.scores.fused } : {}),
      ...(bm25 !== undefined ? { bm25 } : {}),
      ...(distance !== undefined ? { distance } : {}),
    },
  };
}

/** Whether a returned hit may be shown: every field in its stored shape and no credential in any of them. */
export function hitIsShowable(hit: SearchHit): boolean {
  if (!isPassageKey(hit.key)) return false;
  if (hit.run_id !== null && !isUuid(hit.run_id)) return false;
  if (hit.agent_id !== null && !isUuid(hit.agent_id)) return false;
  if (hit.role !== null && !isRole(hit.role)) return false;
  return [hit.text, hit.key, hit.run_id, hit.agent_id, hit.agent, hit.role, hit.ts, hit.link, hit.source]
    .every(value => value === null || credentialMatches(value).length === 0);
}

/**
 * Search one company's trace index: bm25 (full text), vector, or hybrid (RRF-fused by S3 Vectors).
 * The query and filters are checked before anything is embedded or sent; each hit is checked
 * before it is returned, and a hit that fails is withheld (fail closed).
 */
export async function searchTraces(request: SearchRequest, deps: SearchDeps): Promise<SearchHit[]> {
  return (await searchTracesCounted(request, deps)).hits;
}

/**
 * searchTraces, with the number of hits withheld by the output check, and whether this one page is incomplete:
 * something was withheld, the index has more candidates (a continuation), or the page filled the request's top K
 * (a ranked list that reached its cap can go on past it, with no continuation to say so). A passage the page did
 * not show is then not a measured miss.
 */
export async function searchTracesCounted(request: SearchRequest, deps: SearchDeps): Promise<SearchResult & { incomplete: boolean }> {
  const { hits, withheld, returned, next } = await searchTracesPage(request, deps, undefined, LIMITS.maxTopK);
  const topK = Math.min(Math.max(Math.trunc(request.topK ?? 10), 1), LIMITS.maxTopK);
  return { hits, withheld, incomplete: withheld > 0 || next !== null || returned >= topK };
}

/**
 * One page of a ranked query. The first call (no continuation) checks the query, embeds it and asks for up to
 * request.topK candidates (at most maxTopK, by default LIMITS.maxCandidates). A later call repeats the same request
 * with the page's continuation: its nextToken and the same query vector, so the ranking is the same one. The
 * output check applies to every page; next is null when the index has no further candidates for this query.
 */
export async function searchTracesPage(request: SearchRequest, deps: SearchDeps, continuation?: SearchContinuation,
  maxTopK: number = LIMITS.maxCandidates): Promise<SearchPage> {
  const mode = request.mode ?? "hybrid";
  if (!request.query.trim()) throw new Error("trace_search_query_empty");
  // A query that carries a credential, by the product's or the scanner's rules, is never embedded or sent.
  if (credentialMatches(request.query).length) throw new Error("trace_search_query_refused");
  // Both sides must search the same, whole query: over either budget it is refused, never cut.
  withinCharBudget(request.query);
  if (mode !== "vector") withinWordBudget(request.query);
  let queryVector: Float32Array | null = continuation ? continuation.queryVector : null;
  if (!continuation && mode !== "bm25") {
    if (!deps.embedder) throw new Error("trace_search_embedder_required");
    // The model reads at most maxTokens tokens, special tokens included; it would drop the rest.
    if (await deps.embedder.countTokens(request.query) > deps.embedder.maxTokens) throw new Error("trace_search_query_too_many_tokens");
    [queryVector] = await deps.embedder.embed([request.query]);
  }
  const input = queryInput(request, queryVector, deps.bucket ?? traceSearchBucket(), maxTopK);
  const output = await deps.client.send(new QueryVectorsCommand(continuation ? { ...input, nextToken: continuation.nextToken } : input)) as {
    vectors?: Parameters<typeof toHit>[0][];
    nextToken?: string;
  };
  const all = (output.vectors ?? []).map(toHit);
  const hits = all.filter(hitIsShowable);
  // For the server's log: which entries were withheld here. Only keys of the index's own form.
  const withheldKeys = all.filter(hit => !hits.includes(hit)).map(hit => hit.key).filter(isPassageKey);
  return { hits, withheld: all.length - hits.length, withheldKeys, returned: all.length,
    next: output.nextToken ? { nextToken: output.nextToken, queryVector } : null };
}
