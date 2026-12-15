import { QueryVectorsCommand, type QueryVectorsCommandInput } from "@aws-sdk/client-s3vectors";
import type { Embedder } from "./embedder.js";
import type { VectorsClient } from "./ingest.js";
import { createHash } from "node:crypto";
import { productPatternMatches } from "./product-patterns.js";
import { secretPatternMatches } from "./secret-patterns.js";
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

const text = (value: unknown) => typeof value === "string" && value.length > 0 ? value : null;

/** The S3 Vectors metadata filter for the optional narrowing fields. */
export function searchFilter(request: Pick<SearchRequest, "since" | "until" | "runId" | "agentId" | "role" | "tool">) {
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
  for (const [key, value] of [["run_id", request.runId], ["agent_id", request.agentId], ["role", request.role], ["tool", request.tool]] as const) {
    if (value !== undefined) clauses.push({ [key]: { $eq: value } });
  }
  return clauses.length === 0 ? undefined : clauses.length === 1 ? clauses[0] : { $and: clauses };
}

/** The QueryVectors input for one search; the query vector is supplied for vector and hybrid modes. */
export function queryInput(request: SearchRequest, queryVector: Float32Array | null, bucket: string): QueryVectorsCommandInput {
  const mode = request.mode ?? "hybrid";
  const topK = Math.min(Math.max(Math.trunc(request.topK ?? 10), 1), LIMITS.maxTopK);
  const filter = searchFilter(request);
  return {
    vectorBucketName: bucket,
    indexName: traceIndexName(request.companyId),
    topK,
    ...(mode !== "bm25" && queryVector ? { queryVector: { float32: Array.from(queryVector) } } : {}),
    ...(mode !== "vector" ? { queryTexts: [{ text: request.query.slice(0, LIMITS.queryTextChars), metadataKey: TEXT_FIELD }] } : {}),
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

/** Search one company's trace index: bm25 (full text), vector, or hybrid (RRF-fused by S3 Vectors). */
export async function searchTraces(request: SearchRequest, deps: SearchDeps): Promise<SearchHit[]> {
  const mode = request.mode ?? "hybrid";
  if (!request.query.trim()) throw new Error("trace_search_query_empty");
  // A query that carries a credential, by the reader's or the product's rules, is never embedded or sent.
  if (secretPatternMatches(request.query).length || productPatternMatches(request.query).length) {
    throw new Error("trace_search_query_refused");
  }
  let queryVector: Float32Array | null = null;
  if (mode !== "bm25") {
    if (!deps.embedder) throw new Error("trace_search_embedder_required");
    [queryVector] = await deps.embedder.embed([request.query]);
  }
  const output = await deps.client.send(new QueryVectorsCommand(queryInput(request, queryVector, deps.bucket ?? traceSearchBucket()))) as {
    vectors?: Parameters<typeof toHit>[0][];
  };
  return (output.vectors ?? []).map(toHit);
}
