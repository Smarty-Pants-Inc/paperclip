import { S3VectorsClient } from "@aws-sdk/client-s3vectors";
import { assumeRoleCredentials, type RoleCredentials } from "./credentials.js";
import { createLocalEmbedder, type Embedder } from "./embedder.js";
import type { VectorsClient } from "./ingest.js";
import { credentialMatches } from "./credential-check.js";
import { isRole, isUuid, ROLES } from "./passage.js";
import { searchTracesCounted, type SearchHit, type SearchMode } from "./search.js";
import { LIMITS, TRACE_SEARCH_REGION, traceSearchBucket } from "./spec.js";

export const SEARCH_TRACES = "search_traces";

/** What the agent is told when its query is over a budget: it was refused whole, never shortened. */
export const QUERY_TOO_LONG_NOTE = "The query is over 1,024 characters, so it was not searched. Shorten it.";
export const QUERY_TOO_MANY_TOKENS_NOTE = "The query is over 512 tokens, more than hybrid search can embed, so it was not searched. "
  + "Shorten it, or search with mode bm25, which has no token limit.";
export const QUERY_WORD_TOO_LONG_NOTE = "The query has a word over 255 bytes, which full-text search skips, so it was not searched. "
  + "Search for part of it, or filter by run_id.";

/** Agent-facing definition, in the native tool authority's {name, description, inputSchema} shape. */
export const SEARCH_TRACES_DEFINITION = {
  name: SEARCH_TRACES,
  description: "Search this company's past agent session traces. mode 'hybrid' (default) matches both meaning (a "
    + "paraphrase) and exact words; 'bm25' matches only whole words and identifiers (error strings, box ids, file "
    + "names, full commit hashes); a prefix of an identifier does not match. Each result is a passage with its run_id "
    + "and a link to the run. Passages that carry a credential, or a secret value of 8 or more characters registered "
    + "in this company, are not shown; a shorter registered value is masked only in its own run's passages. What was "
    + "said to an agent that is or was a person's primary agent is not searched; its answers and tool calls are. A query "
    + "over 1,024 characters is refused in either mode; in hybrid mode a query over 512 tokens is refused too "
    + "(bm25 has no token limit), and a query with a word over 255 bytes is refused. A query is never shortened. An "
    + "empty or short result is not proof that nothing matching exists.",
  inputSchema: {
    type: "object",
    additionalProperties: false,
    required: ["query"],
    properties: {
      query: { type: "string", minLength: 1, maxLength: LIMITS.queryTextChars, description: "What to find." },
      mode: { type: "string", enum: ["hybrid", "bm25"], description: "Default hybrid." },
      limit: { type: "integer", minimum: 1, maximum: 25, description: "Results to return. Default 10." },
      since: { type: "string", description: "ISO-8601 time with Z or an offset; only passages at or after it." },
      until: { type: "string", description: "ISO-8601 time with Z or an offset; only passages at or before it." },
      run_id: { type: "string", description: "Only passages from this run (its UUID)." },
      agent_id: { type: "string", description: "Only passages from this agent (its UUID)." },
      role: { type: "string", enum: [...ROLES], description: "Only passages with this role." },
    },
  },
} as const;

export type SearchTracesArgs = {
  query: string; mode: SearchMode; limit: number;
  since?: string; until?: string; run_id?: string; agent_id?: string; role?: string;
};

/** Validate the agent's arguments. Unknown keys are refused: the company is never an argument. */
export function parseSearchTracesArgs(input: unknown): SearchTracesArgs {
  if (!input || typeof input !== "object" || Array.isArray(input)) throw new Error("search_traces_arguments_invalid");
  const args = input as Record<string, unknown>;
  const allowed = new Set(Object.keys(SEARCH_TRACES_DEFINITION.inputSchema.properties));
  for (const key of Object.keys(args)) if (!allowed.has(key)) throw new Error("search_traces_argument_unknown");
  const query = typeof args.query === "string" ? args.query.trim() : "";
  if (!query || query.length > LIMITS.queryTextChars) throw new Error("search_traces_query_invalid");
  const mode = args.mode === undefined ? "hybrid" : args.mode;
  // Agents get hybrid and bm25 only; vector-only stays a library and CLI mode for our own tests and evals.
  if (mode !== "hybrid" && mode !== "bm25") throw new Error("search_traces_mode_invalid");
  const limit = args.limit === undefined ? 10 : args.limit;
  if (typeof limit !== "number" || !Number.isInteger(limit) || limit < 1 || limit > 25) throw new Error("search_traces_limit_invalid");
  const optional = (key: string) => {
    const value = args[key];
    if (value === undefined) return undefined;
    if (typeof value !== "string" || !value.trim()) throw new Error(`search_traces_${key}_invalid`);
    return value.trim();
  };
  // Filters are sent to S3 as they are, so each must have its stored field's shape.
  const shaped = (key: string, valid: (value: string) => boolean) => {
    const value = optional(key);
    if (value !== undefined && !valid(value)) throw new Error(`search_traces_${key}_invalid`);
    return value;
  };
  return { query, mode, limit, since: optional("since"), until: optional("until"),
    run_id: shaped("run_id", isUuid), agent_id: shaped("agent_id", isUuid), role: shaped("role", isRole) };
}

export type SearchTracesResult = {
  mode: SearchMode;
  /** entry_id is the vector key (<run_id>#<seq>...), a citation; never an S3 key or source. */
  results: Array<{ text: string; link: string; run_id: string | null; agent: string | null; role: string | null; ts: string | null; entry_id: string }>;
  note?: string;
};

export type SearchTracesDeps = {
  client: VectorsClient;
  embedder?: Embedder;
  bucket?: string;
  /**
   * Resolves the product run link for a hit (authorized by the server). A hit whose link
   * resolves to null is withheld, text included. No S3 key or source reaches the agent.
   */
  resolveLink: (hit: Pick<SearchHit, "run_id" | "agent_id">) => Promise<string | null>;
  /** Resolves the agent's display name (the index stores only agent_id). Without it, the agent id is shown. */
  resolveAgentName?: (agentId: string) => Promise<string | null>;
};

/**
 * Execute search_traces for a company the server bound to this run. The agent's
 * arguments cannot name a company.
 */
export async function executeSearchTraces(binding: { companyId: string }, input: unknown, deps: SearchTracesDeps): Promise<SearchTracesResult> {
  const args = parseSearchTracesArgs(input);
  let found: { hits: SearchHit[]; withheld: number };
  try {
    found = await searchTracesCounted({
      companyId: binding.companyId, query: args.query, mode: args.mode, topK: args.limit,
      since: args.since, until: args.until, runId: args.run_id, agentId: args.agent_id, role: args.role,
    }, deps);
  } catch (error) {
    if (error && typeof error === "object" && (error as { name?: string }).name === "NotFoundException") {
      return { mode: args.mode, results: [], note: "This company's traces are not indexed yet." };
    }
    if (error instanceof Error && error.message === "trace_search_query_refused") {
      return { mode: args.mode, results: [], note: "The query looks like it contains a credential, so it was not searched." };
    }
    if (error instanceof Error && error.message === "trace_search_query_too_long") {
      return { mode: args.mode, results: [], note: QUERY_TOO_LONG_NOTE };
    }
    if (error instanceof Error && error.message === "trace_search_query_too_many_tokens") {
      return { mode: args.mode, results: [], note: QUERY_TOO_MANY_TOKENS_NOTE };
    }
    if (error instanceof Error && error.message === "trace_search_query_word_too_long") {
      return { mode: args.mode, results: [], note: QUERY_WORD_TOO_LONG_NOTE };
    }
    throw error;
  }
  // Fail closed: a hit is shown only when it passed the output check, the server resolves its run's link, and the
  // resolved link and agent name (any non-empty name is a valid agent name) carry no credential.
  const resolved = await Promise.all(found.hits.map(async hit => ({
    hit,
    link: hit.run_id ? await deps.resolveLink(hit) : null,
    agent: hit.agent_id && deps.resolveAgentName ? (await deps.resolveAgentName(hit.agent_id)) ?? hit.agent : hit.agent,
  })));
  const shown = resolved.filter((item): item is { hit: SearchHit; link: string; agent: string | null } =>
    typeof item.link === "string" && item.link.length > 0 && credentialMatches(item.link).length === 0
    && (item.agent === null || credentialMatches(item.agent).length === 0));
  const results = shown.map(({ hit, link, agent }) => ({
    text: hit.text,
    link,
    run_id: hit.run_id,
    agent,
    role: hit.role,
    ts: hit.ts,
    entry_id: hit.key,
  }));
  // Nothing tells the agent that hits were withheld, or how many.
  return { mode: args.mode, results };
}

let defaultDeps: Omit<SearchTracesDeps, "resolveLink"> | null = null;

/** The STS session name under which the server assumes the query role. */
export const QUERY_SESSION_NAME = "pi-trace-query-server";

export type TraceSearchQueryIdentity = {
  region: string;
  /** The assumed query-role provider, or undefined to use the default AWS chain. */
  credentials?: () => Promise<RoleCredentials>;
};

let sharedQueryIdentity: { roleArn: string; region: string; identity: TraceSearchQueryIdentity } | null = null;

/**
 * The query identity shared by every AWS request trace search makes (S3 Vectors queries and the
 * deny-list S3 GetObject). The query role is assumed from the host's own role (the role trusts it);
 * without one, the default chain is used. The session name starts with "pi-trace-query-": the role's
 * trust policy admits the host role only under that prefix (sts:RoleSessionName), so another name is
 * denied. One provider instance is reused so both clients share its cached credentials.
 */
export function traceSearchQueryIdentity(env: NodeJS.ProcessEnv = process.env): TraceSearchQueryIdentity {
  const region = env.PAPERCLIP_TRACE_SEARCH_REGION || TRACE_SEARCH_REGION;
  const roleArn = env.PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN?.trim();
  if (!roleArn) return { region };
  if (!sharedQueryIdentity || sharedQueryIdentity.roleArn !== roleArn || sharedQueryIdentity.region !== region) {
    sharedQueryIdentity = {
      roleArn,
      region,
      identity: { region, credentials: assumeRoleCredentials(roleArn, QUERY_SESSION_NAME, region) },
    };
  }
  return sharedQueryIdentity.identity;
}

/**
 * The server's search dependencies: the query role's credentials come from the
 * default AWS chain (the host role); the embedder loads on the first vector or
 * hybrid call, never for bm25.
 */
export function defaultSearchTracesDeps(): Omit<SearchTracesDeps, "resolveLink"> {
  const identity = traceSearchQueryIdentity();
  return defaultDeps ??= {
    client: new S3VectorsClient({ region: identity.region,
      ...(identity.credentials ? { credentials: identity.credentials } : {}) }),
    embedder: createLocalEmbedder({ threads: 1, cacheDir: process.env.PAPERCLIP_TRACE_SEARCH_MODEL_CACHE || undefined }),
    bucket: traceSearchBucket(),
  };
}

/** Whether this server is configured to offer search_traces. */
export function traceSearchEnabled(): boolean {
  return process.env.PAPERCLIP_TRACE_SEARCH_ENABLED === "true";
}
