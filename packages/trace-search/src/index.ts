/**
 * Trace search on Amazon S3 Vectors (ENHANCED index: BM25 full text, vector, and
 * hybrid fused by Reciprocal Rank Fusion). Fork-only.
 *
 * Library API (small on purpose):
 * - searchTraces(request, deps) -> SearchHit[]: one company's index; mode "bm25" | "vector" | "hybrid".
 *   bm25 embeds nothing; vector and hybrid embed the query with the local model.
 * - executeSearchTraces(binding, agentArgs, deps) -> SearchTracesResult: the agent-facing tool
 *   (argument validation, company from the server binding, per-hit link from deps.resolveLink,
 *   no S3 key or source in the result). SEARCH_TRACES_DEFINITION is its schema.
 * - defaultSearchTracesDeps(): S3VectorsClient (query role assumed from the host role when
 *   PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN is set) + lazy local embedder + the bucket from
 *   PAPERCLIP_TRACE_SEARCH_BUCKET (required; no default).
 * - ingestPassagesAllOrNothing(open, options) -> IngestReport: passage NDJSON -> batched PutVectors, all or
 *   nothing: every line is checked first and one refusal stops the whole input before any write.
 * - provisionTraceSearch(...): bucket and per-company index creation (dry run by default).
 * - buildRegisteredExport / parseRegisteredExport / registeredValueRefusal: the company's registered secret values,
 *   as an authenticated, fresh, complete export (registered-values.ts; the exporter is server/scripts/
 *   trace-search-registered-export.ts).
 */
export * from "./spec.js";
export * from "./passage.js";
export * from "./embedder.js";
export * from "./ingest.js";
export * from "./search.js";
export * from "./tool.js";
export * from "./provision.js";
export * from "./registered-values.js";
export { assumeRoleCredentials } from "./credentials.js";
