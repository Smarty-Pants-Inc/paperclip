import { createHash, randomUUID } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createRequire } from "node:module";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import * as schema from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { callSearchTraces, traceSearchReady } from "../services/native-runtime/trace-search-tool.js";
import { turnSignInNote } from "../services/native-runtime/turn-sign-in-note.js";
import { ownCommentSignIns } from "../services/comment-sign-ins.js";
import { issueService } from "../services/issues.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// search_traces must never serve a passage of a run on the company's deny list, and must fail closed when the
// list cannot be read, is malformed, or belongs to another company. The company's object store and S3 Vectors
// ranker are real HTTP endpoints on loopback: they store what the test writes and compute every ranking from
// those stored vectors (no canned answers, no cloud calls). Postgres, authorization and the tool are real. Every
// search is called by a running native run of an agent that is no admin, through the agent's entry path
// (PaperclipRunnerToolAuthority.execute), with the server's own S3 Vectors, S3 and STS clients.

const packageRequire = createRequire(new URL("../../../packages/trace-search/package.json", import.meta.url));
const { S3VectorsClient, PutVectorsCommand } = packageRequire("@aws-sdk/client-s3vectors") as {
  S3VectorsClient: new (config: Record<string, unknown>) => S3VectorsClientLike;
  PutVectorsCommand: new (input: Record<string, unknown>) => object;
};
type S3VectorsClientLike = { send(command: object): Promise<unknown> };

const VECTOR_DIMENSION = 384;
const PAGE_SIZE = 100;
const DENY_FORMAT = "trace-search-deny/v2";
const DENY_BUCKET = "trace-deny-bucket";
const DENY_KEY = (companyId: string) => `trace-search/deny/${companyId}.json`;
const DENY_URI = (companyId: string) => `s3://${DENY_BUCKET}/${DENY_KEY(companyId)}`;
const QUERY_ROLE_ARN = "arn:aws:iam::123456789012:role/trace-query-test";
const QUERY_ACCESS_KEY = "ASIAQUERYTEMP000001";
const QUERY_SECRET_KEY = "query-temp-secret";
const QUERY_SESSION_TOKEN = "query-temp-token";
const QUERY = "harbor compass notes";

type StoredVector = {
  key: string;
  data: { float32: number[] };
  metadata: Record<string, string | number>;
};
type VectorMatch = { vector: StoredVector; bm25?: number; distance?: number; fused?: number };

const tokens = (text: string): string[] => text.toLowerCase().match(/[a-z0-9_]+/g) ?? [];

function deterministicEmbedding(text: string): Float32Array {
  const vector = new Float32Array(VECTOR_DIMENSION);
  for (const token of tokens(text)) {
    let hash = 2166136261;
    for (let i = 0; i < token.length; i++) {
      hash ^= token.charCodeAt(i);
      hash = Math.imul(hash, 16777619);
    }
    const slot = (hash >>> 0) % VECTOR_DIMENSION;
    vector[slot]! += hash & 1 ? 1 : -1;
  }
  let norm = 0;
  for (const value of vector) norm += value * value;
  norm = Math.sqrt(norm);
  if (norm === 0) vector[0] = 1;
  else for (let i = 0; i < vector.length; i++) vector[i] = vector[i]! / norm;
  return vector;
}

function cosineSimilarity(a: ArrayLike<number>, b: ArrayLike<number>): number {
  let dot = 0, na = 0, nb = 0;
  for (let i = 0; i < VECTOR_DIMENSION; i++) {
    const x = a[i] ?? 0, y = b[i] ?? 0;
    dot += x * y;
    na += x * x;
    nb += y * y;
  }
  return dot / (Math.sqrt(na) * Math.sqrt(nb) || 1);
}

/** Like S3 Vectors, it weighs a word by how rare it is in the whole index, whatever the filter leaves. */
function bm25Scores(documents: string[], query: string, wholeIndex: string[]): number[] {
  const queryTerms = [...new Set(tokens(query))];
  const terms = documents.map(tokens), all = wholeIndex.map(tokens);
  const avgLength = all.reduce((sum, doc) => sum + doc.length, 0) / Math.max(1, all.length);
  const k1 = 1.2, b = 0.75;
  return terms.map(doc => {
    let score = 0;
    for (const term of queryTerms) {
      const tf = doc.filter(token => token === term).length;
      if (!tf) continue;
      const df = all.filter(other => other.includes(term)).length;
      const idf = Math.log(1 + (all.length - df + 0.5) / (df + 0.5));
      score += idf * (tf * (k1 + 1)) / (tf + k1 * (1 - b + b * doc.length / Math.max(1, avgLength)));
    }
    return score;
  });
}

function matchesFilter(metadata: Record<string, string | number>, filter: unknown): boolean {
  if (!filter || typeof filter !== "object") return true;
  const clause = filter as Record<string, unknown>;
  if (Array.isArray(clause.$and)) return clause.$and.every(item => matchesFilter(metadata, item));
  if (Array.isArray(clause.$or)) return clause.$or.some(item => matchesFilter(metadata, item));
  for (const [field, condition] of Object.entries(clause)) {
    if (field.startsWith("$")) continue;
    const value = metadata[field];
    if (condition && typeof condition === "object" && !Array.isArray(condition)) {
      const ops = condition as Record<string, unknown>;
      if (Array.isArray(ops.$nin) && ops.$nin.includes(value)) return false;
      if (Array.isArray(ops.$in) && !ops.$in.includes(value)) return false;
      if ("$eq" in ops && value !== ops.$eq) return false;
      if ("$ne" in ops && value === ops.$ne) return false;
      if (typeof ops.$gte === "number" && (typeof value !== "number" || value < ops.$gte)) return false;
      if (typeof ops.$lte === "number" && (typeof value !== "number" || value > ops.$lte)) return false;
    } else if (value !== condition) return false;
  }
  return true;
}

/** The values a filter compares; S3 Vectors refuses more than 100 in one query. */
function constraints(filter: unknown): number {
  if (Array.isArray(filter)) return filter.reduce((sum: number, item) => sum + constraints(item), 0);
  return filter && typeof filter === "object" ? constraints(Object.values(filter)) : filter === undefined ? 0 : 1;
}

function header(request: IncomingMessage, name: string): string | undefined {
  const value = request.headers[name];
  return typeof value === "string" ? value : undefined;
}

async function readBody(request: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  return Buffer.concat(chunks);
}

function sendJson(response: ServerResponse, status: number, body: unknown) {
  const bytes = Buffer.from(JSON.stringify(body));
  response.writeHead(status, { "content-type": "application/json", "content-length": String(bytes.length) });
  response.end(bytes);
}

function listen(server: Server): Promise<string> {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as AddressInfo;
      resolve(`http://127.0.0.1:${port}`);
    });
  });
}

function close(server: Server): Promise<void> {
  return new Promise(resolve => server.close(() => resolve()));
}

/** Local S3 Vectors HTTP edge: stores PutVectors, applies filters, ranks BM25/vector/hybrid over stored data. */
function createLocalS3Vectors() {
  const indexes = new Map<string, Map<string, StoredVector>>();
  const queries: Array<{ authorization: string | undefined; securityToken: string | undefined }> = [];
  const indexKey = (bucket: string, index: string) => `${bucket}\u0000${index}`;
  const server = createServer(async (request, response) => {
    const url = new URL(request.url ?? "/", "http://127.0.0.1");
    const raw = await readBody(request);
    let body: Record<string, unknown>;
    try {
      body = raw.length ? JSON.parse(raw.toString("utf8")) as Record<string, unknown> : {};
    } catch {
      sendJson(response, 400, { message: "invalid json" });
      return;
    }
    if (request.method !== "POST" || (url.pathname !== "/PutVectors" && url.pathname !== "/QueryVectors")) {
      sendJson(response, 404, { message: "not found" });
      return;
    }
    const indexName = String(body.indexName ?? "");
    const bucket = String(body.vectorBucketName ?? "");
    const key = indexKey(bucket, indexName);
    if (url.pathname === "/PutVectors") {
      const incoming = Array.isArray(body.vectors) ? body.vectors as Array<Record<string, unknown>> : [];
      const index = indexes.get(key) ?? new Map<string, StoredVector>();
      for (const item of incoming) {
        const vectorKey = String(item.key ?? "");
        const float32 = (item.data as { float32?: number[] } | undefined)?.float32;
        const metadata = (item.metadata && typeof item.metadata === "object" ? item.metadata : {}) as Record<string, string | number>;
        if (!vectorKey || !Array.isArray(float32)) {
          sendJson(response, 400, { message: "invalid vector" });
          return;
        }
        index.set(vectorKey, { key: vectorKey, data: { float32 }, metadata });
      }
      indexes.set(key, index);
      sendJson(response, 200, {});
      return;
    }
    queries.push({ authorization: request.headers.authorization, securityToken: header(request, "x-amz-security-token") });
    if (constraints(body.filter) > 100) {
      sendJson(response, 400, { message: "too many filter constraints" });
      return;
    }
    const index = indexes.get(key) ?? new Map<string, StoredVector>();
    const topK = Math.max(1, Math.min(Number(body.topK ?? 10), 10_000));
    const filtered = [...index.values()].filter(vector => matchesFilter(vector.metadata, body.filter));
    const queryTexts = Array.isArray(body.queryTexts) ? body.queryTexts as Array<{ text?: string; metadataKey?: string }> : [];
    const queryVector = (body.queryVector as { float32?: number[] } | undefined)?.float32;
    const hasText = queryTexts.length > 0;
    const hasVector = Array.isArray(queryVector) && queryVector.length > 0;
    const metadataKey = queryTexts[0]?.metadataKey ?? "text";
    const queryText = queryTexts.map(item => item.text ?? "").join(" ");
    const texts = (vectors: StoredVector[]) => vectors.map(vector => String(vector.metadata[metadataKey] ?? ""));
    const bm25 = hasText
      ? bm25Scores(texts(filtered), queryText, texts([...index.values()]))
      : [];
    const bm25Order = filtered.map((vector, i) => ({ vector, score: bm25[i]! }))
      .sort((a, b) => b.score - a.score || a.vector.key.localeCompare(b.vector.key));
    const vectorOrder = hasVector
      ? filtered.map(vector => ({
          vector,
          distance: 1 - cosineSimilarity(queryVector!, vector.data.float32),
        })).sort((a, b) => a.distance - b.distance || a.vector.key.localeCompare(b.vector.key))
      : [];
    const bm25Rank = new Map(bm25Order.map((item, i) => [item.vector.key, i + 1]));
    const vectorRank = new Map(vectorOrder.map((item, i) => [item.vector.key, i + 1]));
    const distanceByKey = new Map(vectorOrder.map(item => [item.vector.key, item.distance]));
    const scoreByKey = new Map(bm25Order.map(item => [item.vector.key, item.score]));
    let matches: VectorMatch[];
    if (hasText && hasVector) {
      matches = filtered.map(vector => ({
        vector,
        bm25: scoreByKey.get(vector.key),
        distance: distanceByKey.get(vector.key),
        fused: 1 / (60 + bm25Rank.get(vector.key)!) + 1 / (60 + vectorRank.get(vector.key)!),
      })).sort((a, b) => b.fused! - a.fused! || a.vector.key.localeCompare(b.vector.key));
    } else if (hasText) {
      matches = bm25Order.map(item => ({ vector: item.vector, bm25: item.score }));
    } else if (hasVector) {
      matches = vectorOrder.map(item => ({ vector: item.vector, distance: item.distance }));
    } else {
      matches = [];
    }
    const last = Math.min(topK, matches.length);
    const start = Math.max(0, Number(body.nextToken ?? 0) || 0);
    const end = Math.min(start + PAGE_SIZE, last);
    const vectors = matches.slice(start, end).map(match => ({
      key: match.vector.key,
      metadata: match.vector.metadata,
      ...(match.distance !== undefined ? { distance: match.distance } : {}),
      ...(hasText || hasVector ? { scores: {
        ...(match.fused !== undefined ? { fused: match.fused } : {}),
        ...(match.bm25 !== undefined ? { bm25Scores: [{ score: match.bm25 }] } : {}),
        ...(match.distance !== undefined ? { vectorDistance: match.distance } : {}),
      } } : {}),
    }));
    sendJson(response, 200, { vectors, ...(end < last ? { nextToken: String(end) } : {}) });
  });
  return {
    server,
    queries,
    clear: () => indexes.clear(),
  };
}

type S3Request = { method: string; path: string; authorization: string | undefined; securityToken: string | undefined };

/** Local S3 HTTP edge: stores PutObject with its `x-amz-meta-*` headers and serves GetObject path-style. While `stall.on`, a GET sends half its body and then nothing. */
function createLocalS3() {
  const objects = new Map<string, { bytes: Buffer; metadata: Record<string, string> }>();
  const requests: S3Request[] = [];
  const stall = { on: false, open: 0, started: 0 };
  /** What the store answers for an object that is not there: 403 when the caller may not list the bucket. */
  const missing = { status: 404, code: "NoSuchKey" };
  const server = createServer(async (request, response) => {
    const url = new URL(request.url ?? "/", "http://127.0.0.1");
    requests.push({
      method: request.method ?? "",
      path: url.pathname,
      authorization: request.headers.authorization,
      securityToken: header(request, "x-amz-security-token"),
    });
    const parts = url.pathname.split("/").filter(Boolean).map(part => decodeURIComponent(part));
    const bucket = parts[0] ?? "";
    const key = parts.slice(1).join("/");
    const fullKey = `${bucket}/${key}`;
    if (request.method === "GET" || request.method === "HEAD") {
      const stored = objects.get(fullKey);
      if (!stored) {
        response.writeHead(missing.status, { "content-type": "application/xml" });
        response.end(`<Error><Code>${missing.code}</Code><Message>${missing.code}</Message></Error>`);
        return;
      }
      const { bytes, metadata } = stored;
      response.writeHead(200, {
        ...metadata,
        "content-type": "application/json",
        "content-length": String(bytes.length),
        etag: `"${createHash("md5").update(bytes).digest("hex")}"`,
      });
      if (stall.on && request.method === "GET") {
        stall.started += 1;
        stall.open += 1;
        response.on("close", () => { stall.open -= 1; });
        response.write(bytes.subarray(0, Math.floor(bytes.length / 2)));
        return;
      }
      response.end(request.method === "HEAD" ? undefined : bytes);
      return;
    }
    if (request.method === "PUT") {
      const bytes = await readBody(request);
      objects.set(fullKey, { bytes, metadata: Object.fromEntries(Object.entries(request.headers)
        .flatMap(([name, value]) => name.startsWith("x-amz-meta-") && typeof value === "string" ? [[name, value]] : [])) });
      response.writeHead(200, { etag: `"${createHash("md5").update(bytes).digest("hex")}"` });
      response.end();
      return;
    }
    if (request.method === "DELETE") {
      objects.delete(fullKey);
      response.writeHead(204);
      response.end();
      return;
    }
    response.writeHead(405);
    response.end();
  });
  return { server, objects, requests, stall, missing };
}

/**
 * Local STS HTTP edge: answers AssumeRole with made-up temporary query-role credentials.
 * `stall.at` makes it take the request and say nothing, or send half its answer and then nothing.
 */
function createLocalSts() {
  const assumeRoles: Array<{ roleArn: string; roleSessionName: string }> = [];
  const stall = { at: null as "answer" | "body" | null, open: 0, started: 0 };
  const server = createServer(async (request, response) => {
    const raw = await readBody(request);
    const form = new URLSearchParams(raw.toString("utf8"));
    const roleArn = form.get("RoleArn") ?? "";
    const roleSessionName = form.get("RoleSessionName") ?? "";
    if (request.method !== "POST" || form.get("Action") !== "AssumeRole" || !roleArn || !roleSessionName) {
      response.writeHead(400, { "content-type": "text/xml" });
      response.end("<ErrorResponse><Error><Code>InvalidParameterValue</Code><Message>bad request</Message></Error></ErrorResponse>");
      return;
    }
    if (stall.at) {
      stall.started += 1;
      stall.open += 1;
      response.on("close", () => { stall.open -= 1; });
      if (stall.at === "body") {
        response.writeHead(200, { "content-type": "text/xml", "content-length": "4096" });
        response.write("<AssumeRoleResponse><AssumeRoleResult>");
      }
      return;
    }
    assumeRoles.push({ roleArn, roleSessionName });
    response.writeHead(200, { "content-type": "text/xml" });
    response.end(
      `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>`
      + `<AccessKeyId>${QUERY_ACCESS_KEY}</AccessKeyId><SecretAccessKey>${QUERY_SECRET_KEY}</SecretAccessKey>`
      + `<SessionToken>${QUERY_SESSION_TOKEN}</SessionToken><Expiration>2030-01-01T00:00:00Z</Expiration>`
      + `</Credentials><AssumedRoleUser><Arn>${roleArn}/${roleSessionName}</Arn>`
      + `<AssumedRoleId>AROAQUERY:${roleSessionName}</AssumedRoleId></AssumedRoleUser></AssumeRoleResult>`
      + `<ResponseMetadata><RequestId>1</RequestId></ResponseMetadata></AssumeRoleResponse>`,
    );
  });
  return { server, assumeRoles, stall };
}

describe("search_traces honors the company deny list and fails closed", () => {
  let db: schema.Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let directory: string;
  let vectorsServer: Server;
  let s3Server: Server;
  let generalServer: Server;
  let vectorsUrl: string;
  let s3Url: string;
  let stsUrl: string;
  let generalUrl: string;
  let vectorStore: ReturnType<typeof createLocalS3Vectors>;
  let objectStore: ReturnType<typeof createLocalS3>;
  let sts: ReturnType<typeof createLocalSts>;
  const generalRequests: string[] = [];
  let assumedRoles: ReturnType<typeof createLocalSts>["assumeRoles"];
  let companyId: string;
  let agentId: string;
  let pkg: NonNullable<Awaited<ReturnType<typeof traceSearchReady>>>;
  let deps: ReturnType<NonNullable<Awaited<ReturnType<typeof traceSearchReady>>>["defaultSearchTracesDeps"]>;
  const runs: Record<"caller" | "listed" | "unlisted" | "secondUnlisted", string> = {} as never;
  const memberId = "trace-search-deny-member";
  let authority: PaperclipRunnerToolAuthority;
  let writer: S3VectorsClientLike;

  const passage = (run: string, seq: number, text: string): StoredVector => ({
    key: `${run}#${seq}`,
    data: { float32: Array.from(deterministicEmbedding(text)) },
    metadata: {
      run_id: run, agent_id: agentId, role: "assistant",
      ts_start: Date.UTC(2026, 11, 21, 12, 0, 0), ts_end: Date.UTC(2026, 11, 21, 12, 0, 1), text,
    },
  });
  const seed = async (passages: StoredVector[]) => {
    await writer.send(new PutVectorsCommand({ vectorBucketName: "trace-search-test-bucket",
      indexName: pkg.traceIndexName(companyId), vectors: passages }));
  };
  type SearchResult = {
    mode?: string; results?: Array<{ entry_id: string; text: string; run_id: string | null }>;
    outcome?: string; code?: string; message?: string; note?: string;
  };
  const search = (input: Record<string, unknown> = {}) => authority.execute({ tool: "search_traces", callId: randomUUID(),
    arguments: { query: QUERY, mode: "bm25", limit: 10, ...input } }) as Promise<SearchResult>;
  const offered = () => authority.definitions().some(definition => definition.name === "search_traces");
  /** The tool is not declared to the agent, its call is refused, and the function behind it refuses too. */
  const expectHidden = async (setting: string) => {
    expect.soft(offered(), `the tool is hidden: ${setting}`).toBe(false);
    const called = await search().then(result => ({ result }), (error: Error) => ({ error: error.message }));
    expect.soft(called, `the agent's call is refused: ${setting}`).toEqual({ error: "Tool is not available to this run" });
    expect.soft(await callSearchTraces(db, { companyId, runId: runs.caller },
      { type: "agent", agentId, companyId } as never, { query: QUERY, mode: "bm25", limit: 10 }))
      .toEqual({ outcome: "failed", code: "search_traces_unavailable", message: "Trace search failed. Try again later." });
  };
  const expectUnavailable = async () => {
    const result = await search();
    expect(result).toEqual({ outcome: "failed", code: "search_traces_unavailable", message: "Trace search failed. Try again later." });
    expect(JSON.stringify(result)).not.toContain("harbor");
  };
  const denyList = (runsListed: string[], overrides: Record<string, unknown> = {}) => ({
    format: DENY_FORMAT,
    company_id: companyId,
    runs: Object.fromEntries(runsListed.map(runId => [runId, {
      conversation: "conversation-1", reason: "client_data", minute: "2026-12-21T12:00:00.000Z", pass: "ingest-1",
    }])),
    unknown: {},
    ...overrides,
  });
  /** The hour as the ingest job writes it, this many seconds from now. */
  const checkedAt = (secondsFromNow: number) => new Date(Date.now() + secondsFromNow * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
  /** Puts the list the way the ingest job does: the hour of its last whole pass and the sum of the bytes go along as metadata. */
  const writeDenyObject = async (value: unknown, metadata: { "checked-at"?: string; sha256?: string } = {}) => {
    const body = typeof value === "string" ? value : JSON.stringify(value);
    const sent = { "checked-at": checkedAt(-60), sha256: createHash("sha256").update(body).digest("hex"), ...metadata };
    const url = `${s3Url}/${DENY_BUCKET}/${DENY_KEY(companyId).split("/").map(encodeURIComponent).join("/")}`;
    const response = await fetch(url, {
      method: "PUT",
      headers: { "content-type": "application/json", ...Object.fromEntries(Object.entries(sent)
        .flatMap(([name, text]) => text === undefined ? [] : [[`x-amz-meta-${name}`, text]])) },
      body,
    });
    expect(response.ok).toBe(true);
  };
  const removeDenyObject = async () => {
    const url = `${s3Url}/${DENY_BUCKET}/${DENY_KEY(companyId).split("/").map(encodeURIComponent).join("/")}`;
    const response = await fetch(url, { method: "DELETE" });
    expect(response.status).toBe(204);
  };

  beforeAll(async () => {
    vectorStore = createLocalS3Vectors();
    objectStore = createLocalS3();
    sts = createLocalSts();
    assumedRoles = sts.assumeRoles;
    vectorsServer = vectorStore.server;
    s3Server = objectStore.server;
    generalServer = createServer((request, response) => {
      generalRequests.push(`${request.method} ${request.url}`);
      response.writeHead(500);
      response.end();
    });
    [vectorsUrl, s3Url, stsUrl, generalUrl] = await Promise.all([
      listen(vectorsServer), listen(s3Server), listen(sts.server), listen(generalServer),
    ]);
    directory = await mkdtemp(join(tmpdir(), "trace-search-deny-"));
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(directory, "master.key"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_ENABLED", "true");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_BUCKET", "trace-search-test-bucket");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_REGION", "eu-central-1");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN", QUERY_ROLE_ARN);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "general-storage-bucket");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", generalUrl);
    vi.stubEnv("PAPERCLIP_STORAGE_S3_PREFIX", "");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("AWS_ENDPOINT_URL_S3", s3Url);
    vi.stubEnv("AWS_ENDPOINT_URL_STS", stsUrl);
    vi.stubEnv("AWS_ENDPOINT_URL_S3VECTORS", vectorsUrl);
    vi.stubEnv("AWS_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "test-secret-key");
    vi.stubEnv("AWS_REGION", "eu-central-1");
    database = await startEmbeddedPostgresTestDatabase("trace-search-deny-");
    db = schema.createDb(database.connectionString);
    pkg = (await traceSearchReady())!;
    if (!pkg) throw new Error("the trace-search package did not load");
    // The server's own clients; only the embedding model is replaced, so the hybrid case needs no model file.
    deps = pkg.defaultSearchTracesDeps();
    writer = new S3VectorsClient({
      region: process.env.PAPERCLIP_TRACE_SEARCH_REGION,
      endpoint: vectorsUrl,
      credentials: { accessKeyId: "test-access-key", secretAccessKey: "test-secret-key" },
    });
    deps.embedder = {
      dimension: VECTOR_DIMENSION,
      maxTokens: 512,
      countTokens: async (text: string) => tokens(text).length + 2,
      embed: async (texts: string[]) => texts.map(text => deterministicEmbedding(text)),
    };

    const [company] = await db.insert(schema.companies).values({ name: "TraceDenyCo", issuePrefix: "TDC" }).returning();
    companyId = company.id;
    await db.insert(schema.authUsers).values({ id: memberId, name: "Member", email: `${memberId}@example.invalid`,
      emailVerified: true, image: null, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(schema.companyMemberships).values({
      companyId, principalType: "user", principalId: memberId, status: "active", membershipRole: "operator" });
    const [agent] = await db.insert(schema.agents)
      .values({ companyId, name: "Deny Trace Agent", adapterType: "paperclip_runner", status: "active" }).returning();
    agentId = agent.id;
    const taskId = randomUUID();
    await db.insert(schema.issues).values({ id: taskId, companyId, title: "Search the past", status: "in_progress",
      priority: "medium", visibility: "open", responsibleUserId: memberId, assigneeAgentId: agentId });
    const rows = await db.insert(schema.heartbeatRuns).values([
      { companyId, agentId, status: "running", runtimeMode: "native" as const, scopeKind: "issue" as const, issueId: taskId,
        nativeIssueId: taskId, responsibleUserId: memberId },
      ...["listed", "unlisted", "secondUnlisted"].map(() => ({
        companyId, agentId, status: "succeeded", scopeKind: "company" as const,
      })),
    ]).returning();
    [runs.caller, runs.listed, runs.unlisted, runs.secondUnlisted] = rows.map(row => row.id);
    await db.update(schema.issues).set({ executionRunId: runs.caller }).where(eq(schema.issues.id, taskId));
    authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId: taskId, runId: runs.caller,
      enqueueWakeup: vi.fn() } as never);
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_COMPANY_IDS", companyId);
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_DENY_URIS", `${companyId}=${DENY_URI(companyId)}`);
  });

  beforeEach(async () => {
    vectorStore.clear();
    vectorStore.queries.length = 0;
    objectStore.stall.on = false;
    sts.stall.at = null;
    generalRequests.length = 0;
    objectStore.requests.length = 0;
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN", QUERY_ROLE_ARN);
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_DENY_URIS", `${companyId}=${DENY_URI(companyId)}`);
    await writeDenyObject(denyList([]));
  });

  afterEach(() => {
    vi.unstubAllEnvs();
    // Restore the shared environment for the next case.
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(directory, "master.key"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_ENABLED", "true");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_BUCKET", "trace-search-test-bucket");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_REGION", "eu-central-1");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN", QUERY_ROLE_ARN);
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "general-storage-bucket");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", generalUrl);
    vi.stubEnv("PAPERCLIP_STORAGE_S3_PREFIX", "");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("AWS_ENDPOINT_URL_S3", s3Url);
    vi.stubEnv("AWS_ENDPOINT_URL_STS", stsUrl);
    vi.stubEnv("AWS_ENDPOINT_URL_S3VECTORS", vectorsUrl);
    vi.stubEnv("AWS_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "test-secret-key");
    vi.stubEnv("AWS_REGION", "eu-central-1");
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_COMPANY_IDS", companyId);
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_DENY_URIS", `${companyId}=${DENY_URI(companyId)}`);
  });

  afterAll(async () => {
    vi.unstubAllEnvs();
    await database?.cleanup();
    await close(vectorsServer);
    await close(s3Server);
    await close(sts.server);
    await close(generalServer);
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  const listedPassage = () => passage(runs.listed, 1,
    "[seq 1 · assistant · 2026-12-21T12:00:00.000Z]\nharbor compass notes harbor compass notes listed passage");
  const unlistedPassage = () => passage(runs.unlisted, 2,
    "[seq 2 · assistant · 2026-12-21T12:00:01.000Z]\nharbor compass notes unlisted passage");

  it("never returns a listed run's passage in bm25 mode", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    await writeDenyObject(denyList([runs.listed]));
    const result = await search({ mode: "bm25", limit: 1 });
    console.log("bm25 result", JSON.stringify(result));
    expect(result.results?.map(hit => hit.entry_id)).toEqual([`${runs.unlisted}#2`]);
    expect(JSON.stringify(result)).not.toContain(runs.listed);
  });

  it("never returns a listed run's passage in hybrid mode", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    await writeDenyObject(denyList([runs.listed]));
    const result = await search({ mode: "hybrid", limit: 1 });
    console.log("hybrid result", JSON.stringify(result));
    expect(result.results?.map(hit => hit.entry_id)).toEqual([`${runs.unlisted}#2`]);
    expect(JSON.stringify(result)).not.toContain(runs.listed);
  });

  it("keeps paging past a page full of denied passages and still fills the limit from unlisted runs", async () => {
    const listed = Array.from({ length: PAGE_SIZE + 25 }, (_, i) => passage(runs.listed, i + 1,
      `harbor harbor harbor harbor listed passage ${i + 1}`));
    const clean = passage(runs.unlisted, 1000, "harbor unlisted clean passage behind the denied page");
    await seed([...listed, clean]);
    await writeDenyObject(denyList([runs.listed]));
    const result = await search({ query: "harbor", mode: "bm25", limit: 1 });
    expect(Object.keys(result).sort()).toEqual(["mode", "results"]);
    expect(result.results?.map(hit => hit.entry_id)).toEqual([`${runs.unlisted}#1000`]);
    const served = JSON.stringify(result);
    for (const item of listed) expect(served).not.toContain(item.key);
  });

  const chatWith = async (name: string) => {
    const [agent] = await db.insert(schema.agents).values({ companyId, name, adapterType: "paperclip_runner", status: "active" }).returning();
    const [chat] = await db.insert(schema.issues).values({ companyId, title: "Chat", status: "in_progress", priority: "medium", visibility: "open",
      responsibleUserId: memberId, assigneeAgentId: agent.id, conversationAgentId: agent.id, conversationUserId: memberId, conversationState: "active" }).returning();
    return { agentId: agent.id, chatId: chat.id };
  };
  const said = (seq: number, by: string, role: string, text: string) => {
    const hit = passage(runs.unlisted, seq, `[seq ${seq} · ${role} · 2026-12-21T12:00:01.000Z]\n${text}`);
    return { ...hit, metadata: { ...hit.metadata, agent_id: by, role } };
  };
  /** Whose primary agent an agent is belongs to one case. */
  afterEach(async () => { await db.delete(schema.userCompanyPreferences); });
  const makePrimary = (primaryAgentId: string, userId = memberId) => db.insert(schema.userCompanyPreferences).values({ companyId, userId, primaryAgentId,
    primaryAgentInitialized: true }).onConflictDoUpdate({ target: [schema.userCompanyPreferences.companyId, schema.userCompanyPreferences.userId], set: { primaryAgentId } });

  it("never serves what was said to a person's primary agent, which can hold a note for two", async () => {
    const { agentId: chatAgentId } = await chatWith("Chat Agent");
    await makePrimary(chatAgentId);
    const others = [
      said(1, chatAgentId, "assistant", "The harbor compass is on the iPhone page"), said(2, agentId, "user", "harbor notes for Chrome and macOS"),
      ...Array.from({ length: 12 }, (_, n) => said(10 + n, agentId, "assistant",
        `${"harbor ".repeat(n % 4 + 1)}${"iPhone ".repeat(n % 3)}${"macOS ".repeat((n + 1) % 3)}${"compass page notes ".repeat(n % 5)}`)),
    ];
    const ids = Array.from({ length: 17 }, () => randomUUID());
    await seed([...others, said(3, chatAgentId, "user", `harbor compass\n\n- Safari on iPhone, since 2026-12-21 06:00:00 UTC: message ${ids[0]}`),
      said(4, chatAgentId, "user", ` ${ids.join(", ")},`)]);
    for (const mode of ["bm25", "hybrid"]) for (const query of ["harbor iPhone", "Safari iPhone page", ids[0]!]) {
      const found = (await search({ query, mode, limit: 25 })).results?.map(hit => hit.entry_id.split("#")[1]);
      expect.soft(found, `${mode}: ${query}`).toEqual(expect.arrayContaining(["1", "2"]));
      expect.soft(found?.filter(seq => seq === "3" || seq === "4"), `${mode}: ${query}`).toEqual([]);
    }
    expect.soft((await search({ query: "message", role: "user", agent_id: chatAgentId })).results).toEqual([]);
    // More such agents than one query can name: the search still answers, without anyone's input.
    for (let n = 0; n < 100; n++) await makePrimary((await chatWith(`Chat Agent ${n}`)).agentId, `member-${n}`);
    expect.soft((await search({ query: "harbor", limit: 25 })).results?.map(hit => hit.entry_id.split("#")[1]).sort())
      .toEqual(["1", ...Array.from({ length: 12 }, (_, n) => String(10 + n))].sort());
  });

  it("leaves out what was said to a former primary agent, and finds what was said to one that never was", async () => {
    const former = await chatWith("Former Agent"), never = await chatWith("Never Agent"), successor = await chatWith("Successor");
    const write = (chat: typeof former, body: string) => issueService(db).addComment(chat.chatId, body, { userId: memberId },
      { authorType: "user", signIn: { kind: "browser", device: "Safari on iPhone", signedInAt: new Date("2026-12-21T06:00:00Z") } });
    const open = async (chat: typeof former, wakeCommentIds: string[]) => {
      const [run] = await db.insert(schema.heartbeatRuns).values({ companyId, agentId: chat.agentId, status: "running", scopeKind: "issue", issueId: chat.chatId,
        nativeIssueId: chat.chatId, responsibleUserId: memberId, contextSnapshot: { issueId: chat.chatId, wakeCommentIds } }).returning();
      return run!.id;
    };
    const found = async () => (await search({ query: "harbor", limit: 25 })).results?.map(hit => hit.entry_id.split("#")[1]).sort();
    await seed([said(1, former.agentId, "user", "harbor, first"), said(2, never.agentId, "user", "harbor, second"), said(3, former.agentId, "assistant", "harbor, third")]);
    expect(await found(), "nobody was told anything").toEqual(["1", "2", "3"]);

    // A real turn of each chat, opened by a message with a known sign-in. The person has only one of the two as their primary agent.
    await makePrimary(former.agentId);
    const [asked, other] = [await write(former, "Which one?"), await write(never, "Which one?")];
    const runId = await open(former, [asked.id]), joined = await write(former, "And this?");
    expect(await turnSignInNote(db, { companyId, runId, messageId: joined.id }), "a message that joins, before the agent is on the list").toBeNull();
    expect(await turnSignInNote(db, { companyId, runId })).toContain(`message ${asked.id}`);
    expect(await turnSignInNote(db, { companyId, runId, messageId: joined.id })).toContain(`message ${joined.id}`);
    expect(await turnSignInNote(db, { companyId, runId: await open(never, [other.id]) })).toBeNull();

    // The person takes another one. What the former one was told stays in the index.
    await makePrimary(successor.agentId);
    expect(await found()).toEqual(["2", "3"]);
    expect((await search({ query: "harbor", role: "user", agent_id: former.agentId })).results).toEqual([]);
    // The list itself shows nowhere: the person's own read knows only their messages.
    expect((await ownCommentSignIns(db, { companyId, issueId: former.chatId, userId: memberId })).map(row => row.commentId).sort()).toEqual([asked.id, joined.id].sort());
  });

  it("answers the unavailable refusal when the deny list cannot be read", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    await removeDenyObject();
    await expectUnavailable();
    // The query role may read this one object and not list its bucket, so a missing one answers like a forbidden one.
    Object.assign(objectStore.missing, { status: 403, code: "AccessDenied" });
    try {
      await expectUnavailable();
    } finally {
      Object.assign(objectStore.missing, { status: 404, code: "NoSuchKey" });
    }
  });

  it("answers the unavailable refusal when the deny list is malformed", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    const cases: unknown[] = [
      "",
      "{ not json",
      denyList([runs.listed], { format: "trace-search-deny/v3" }),
      // The older form had no map of unsettled runs: a job set back to it would leave them off the list.
      denyList([runs.listed], { format: "trace-search-deny/v1", unknown: undefined }),
      denyList([runs.listed], { format: "trace-search-deny/v1" }),
      denyList([runs.listed], { unknown: undefined }),
      denyList([runs.listed], { unknown: [] }),
      denyList([runs.listed], { unknown: { "not-a-uuid": "2026-12-21T12:00:00.000Z" } }),
      denyList([runs.listed], { unknown: { [runs.unlisted]: "" } }),
      denyList([runs.listed], { runs: [] }),
      { ...denyList([runs.listed]), runs: { "not-a-uuid": { conversation: "c", reason: "r", minute: "m", pass: "p" } } },
      { ...denyList([runs.listed]), runs: { [runs.listed]: { conversation: "c", reason: "r", minute: "m" } } },
    ];
    for (const malformed of cases) {
      await writeDenyObject(malformed);
      await expectUnavailable();
    }
  });

  it("answers the unavailable refusal when the deny list names another company", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    await writeDenyObject(denyList([runs.listed], { company_id: randomUUID() }));
    await expectUnavailable();
  });

  it("refuses when the list was last checked more than three hours ago, or does not say when", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    const list = denyList([runs.listed]);
    const fresh = checkedAt(-60);
    const refused: Array<[string, string | undefined]> = [
      ["no hour", undefined],
      ["empty", ""],
      ["three hours and a minute old", checkedAt(-(3 * 60 + 1) * 60)],
      ["a day old", checkedAt(-24 * 60 * 60)],
      ["six minutes ahead", checkedAt(6 * 60)],
      ["no time zone", fresh.replace("Z", "")],
      ["another time zone", fresh.replace("Z", "+00:00")],
      ["fractions of a second", fresh.replace("Z", ".000Z")],
      ["a day the calendar does not have", "2026-02-30T10:20:00Z"],
      ["words", "just now"],
    ];
    for (const [says, value] of refused) {
      await writeDenyObject(list, { "checked-at": value });
      const result = await search();
      expect.soft(result, `checked-at: ${says}`)
        .toEqual({ outcome: "failed", code: "search_traces_unavailable", message: "Trace search failed. Try again later." });
    }
    for (const seconds of [0, -(2 * 60 + 58) * 60, 4 * 60]) {
      await writeDenyObject(list, { "checked-at": checkedAt(seconds) });
      expect.soft((await search()).results?.map(hit => hit.entry_id), `checked ${seconds} seconds from now`).toEqual([`${runs.unlisted}#2`]);
    }
  });

  it("refuses when the list is not the one its sum was taken of", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    const list = JSON.stringify(denyList([runs.listed]));
    const sum = createHash("sha256").update(list).digest("hex");
    const refused: Array<[string, string, string | undefined]> = [
      ["no sum", list, undefined],
      ["an empty sum", list, ""],
      ["the sum of an older list", JSON.stringify(denyList([])), sum],
      ["a shortened sum", list, sum.slice(0, 16)],
      ["a sum in capitals", list, sum.toUpperCase()],
    ];
    for (const [says, body, sha256] of refused) {
      await writeDenyObject(body, { sha256 });
      const result = await search();
      expect.soft(result, `sha256: ${says}`)
        .toEqual({ outcome: "failed", code: "search_traces_unavailable", message: "Trace search failed. Try again later." });
    }
    await writeDenyObject(list, { sha256: sum });
    expect((await search()).results?.map(hit => hit.entry_id)).toEqual([`${runs.unlisted}#2`]);
  });

  it("hides a run added in the middle of a pass at once, without the check looking any fresher", async () => {
    await seed([listedPassage(), unlistedPassage(), passage(runs.secondUnlisted, 3,
      "[seq 3 · assistant · 2026-12-21T12:00:02.000Z]\nharbor compass notes third passage")]);
    const found = async () => (await search({ mode: "bm25", limit: 10 })).results?.map(hit => hit.entry_id).sort();
    const lastWholePass = checkedAt(-(2 * 60 + 50) * 60);

    await writeDenyObject(denyList([runs.listed]), { "checked-at": lastWholePass });
    expect(await found()).toEqual([`${runs.unlisted}#2`, `${runs.secondUnlisted}#3`].sort());
    await writeDenyObject(denyList([runs.listed, runs.unlisted]), { "checked-at": lastWholePass });
    expect(await found()).toEqual([`${runs.secondUnlisted}#3`]);
    // The pass never got through, and none has since: the grown list alone does not keep the search open.
    await writeDenyObject(denyList([runs.listed, runs.unlisted]), { "checked-at": checkedAt(-(3 * 60 + 1) * 60) });
    await expectUnavailable();
  });

  it("withholds a run the job cannot settle yet like a listed one, and returns it once it is off the list", async () => {
    await seed([listedPassage(), unlistedPassage(), passage(runs.secondUnlisted, 3,
      "[seq 3 · assistant · 2026-12-21T12:00:02.000Z]\nharbor compass notes third passage")]);
    const minute = "2026-12-21T12:00:00.000Z";
    const found = async () => (await search({ mode: "bm25", limit: 10 })).results?.map(hit => hit.entry_id).sort();

    await writeDenyObject(denyList([runs.listed], { unknown: { [runs.unlisted.toUpperCase()]: minute } }));
    expect(await found()).toEqual([`${runs.secondUnlisted}#3`]);
    await writeDenyObject(denyList([runs.listed]));
    expect(await found()).toEqual([`${runs.unlisted}#2`, `${runs.secondUnlisted}#3`].sort());
    await writeDenyObject(denyList([]));
    expect(await found()).toEqual([`${runs.listed}#1`, `${runs.unlisted}#2`, `${runs.secondUnlisted}#3`].sort());
  });

  it("reads the list in the very form the ingest job writes it", async () => {
    await seed([listedPassage(), unlistedPassage(), passage(runs.secondUnlisted, 3,
      "[seq 3 · assistant · 2026-12-21T12:00:02.000Z]\nharbor compass notes third passage")]);
    // The job's own output for made-up runs, byte for byte except the ids: two runs of two conversations, one it cannot settle.
    const written = (settled: string, other: string, unknown: string) => `{"company_id": "${companyId}", "format": "trace-search-deny/v2", "runs": {`
      + `"${settled}": {"conversation": "00000000-0000-4000-8000-0000000000c1", "minute": "2026-12-22T07:12Z", "pass": "hot-20261222T071200Z", "reason": "client"}, `
      + `"${other}": {"conversation": "00000000-0000-4000-8000-0000000000c2", "minute": "2026-12-22T07:12Z", "pass": "hot-20261222T071200Z", "reason": "client_project"}}, `
      + `"unknown": {${unknown}}}`;
    const elsewhere = randomUUID();

    await writeDenyObject(written(runs.listed, elsewhere, `"${runs.unlisted}": "2026-12-22T07:12Z"`));
    expect((await search({ limit: 10 })).results?.map(hit => hit.entry_id)).toEqual([`${runs.secondUnlisted}#3`]);
    await writeDenyObject(written(runs.listed, elsewhere, ""));
    expect((await search({ limit: 10 })).results?.map(hit => hit.entry_id).sort()).toEqual([`${runs.unlisted}#2`, `${runs.secondUnlisted}#3`].sort());
  });

  it("serves results as today when the deny list is valid and empty", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    await writeDenyObject(denyList([]));
    const result = await search({ mode: "bm25", limit: 10 });
    expect(result.outcome).toBeUndefined();
    expect(result.results?.map(hit => hit.entry_id).sort()).toEqual([`${runs.unlisted}#2`, `${runs.listed}#1`].sort());
  });

  it("reads the deny list with the trace search query identity, not through the general storage provider", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    await writeDenyObject(denyList([runs.listed]));
    objectStore.requests.length = 0;
    generalRequests.length = 0;
    const result = await search({ mode: "bm25", limit: 1 });
    expect(result.results?.map(hit => hit.entry_id)).toEqual([`${runs.unlisted}#2`]);
    expect(generalRequests).toEqual([]);
    // The assumed credentials are cached for the process, so the role may have been assumed in an earlier case.
    expect(assumedRoles.length).toBeGreaterThan(0);
    expect(assumedRoles.every(call => call.roleArn === QUERY_ROLE_ARN && call.roleSessionName.startsWith("pi-trace-query-"))).toBe(true);
    const get = objectStore.requests.find(request => request.method === "GET"
      && request.path === `/${DENY_BUCKET}/${DENY_KEY(companyId)}`);
    expect(get).toBeDefined();
    expect(get?.authorization).toContain(`Credential=${QUERY_ACCESS_KEY}/`);
    expect(get?.securityToken).toBe(QUERY_SESSION_TOKEN);
    // The search itself is signed the same way.
    expect(vectorStore.queries.length).toBeGreaterThan(0);
    for (const query of vectorStore.queries) {
      expect(query.authorization).toContain(`Credential=${QUERY_ACCESS_KEY}/`);
      expect(query.securityToken).toBe(QUERY_SESSION_TOKEN);
    }
  });

  it("disables search for a company whose deny list location is unset or malformed", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    // Populate this authority's offer before withdrawing its deny-list location.
    expect(offered()).toBe(true);
    const unsetOrMalformed = [
      "",
      `${companyId}=trace-search/deny.json`,
      `${companyId}=s3://${DENY_BUCKET}`,
      `${companyId}=s3://${DENY_BUCKET}/`,
      `not-a-uuid=s3://${DENY_BUCKET}/${DENY_KEY(companyId)}`,
      `s3://${DENY_BUCKET}/${DENY_KEY(companyId)}`,
      `${companyId}=s3://${DENY_BUCKET}/${DENY_KEY(companyId)},`,
    ];
    for (const value of unsetOrMalformed) {
      vi.stubEnv("PAPERCLIP_TRACE_SEARCH_DENY_URIS", value);
      await expectHidden(value || "unset");
    }
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_DENY_URIS", `${companyId}=${DENY_URI(companyId)}`);
    expect(offered()).toBe(true);
  });

  it("refuses without a query role instead of reading the deny list with the host's own credentials", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    await writeDenyObject(denyList([runs.listed]));
    for (const role of ["", "   "]) {
      vi.stubEnv("PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN", role);
      objectStore.requests.length = 0;
      vectorStore.queries.length = 0;
      await expectHidden(role ? "blank role" : "no role");
      expect.soft(vectorStore.queries, "no search with other credentials").toEqual([]);
      expect.soft(objectStore.requests.map(request => `${request.method} ${request.path}`), "no read with other credentials").toEqual([]);
    }
    // Control: with the role set again, the list is read and honored.
    vi.stubEnv("PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN", QUERY_ROLE_ARN);
    expect(offered()).toBe(true);
    const result = await search({ mode: "bm25", limit: 1 });
    expect(result.results?.map(hit => hit.entry_id)).toEqual([`${runs.unlisted}#2`]);
  });

  it("refuses when the deny list stops arriving, and lets go of the connection", async () => {
    await seed([listedPassage(), unlistedPassage()]);
    await writeDenyObject(denyList([runs.listed]));
    objectStore.stall.on = true;
    objectStore.stall.started = 0;
    const started = Date.now();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const waiting = new Promise<string>(resolve => { timer = setTimeout(() => resolve("still waiting after 20 s"), 20_000); });
    const result = await Promise.race([search(), waiting]);
    clearTimeout(timer);
    console.log("stalled list", JSON.stringify({ ms: Date.now() - started, reads: objectStore.stall.started, result }));
    expect.soft(objectStore.stall.started, "the list was asked for").toBeGreaterThan(0);
    expect.soft(result).toEqual({ outcome: "failed", code: "search_traces_unavailable", message: "Trace search failed. Try again later." });
    expect.soft(vectorStore.queries, "no search without the list").toEqual([]);
    await expect.poll(() => objectStore.stall.open, { timeout: 5_000 }).toBe(0);
    // The next search, with the list arriving again, is answered.
    objectStore.stall.on = false;
    expect((await search({ limit: 1 })).results?.map(hit => hit.entry_id)).toEqual([`${runs.unlisted}#2`]);
  }, 60_000);

  // A role this process has not assumed yet, so the search has to ask for it first.
  for (const [at, says] of [["answer", "never answers"], ["body", "stops half way through its answer"]] as const) {
    it(`refuses when the role request ${says}, lets go of the connection, and asks again for the next search`, async () => {
      await seed([listedPassage(), unlistedPassage()]);
      await writeDenyObject(denyList([runs.listed]));
      vi.stubEnv("PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN", `${QUERY_ROLE_ARN}-cold-${at}`);
      sts.stall.at = at;
      sts.stall.started = 0;
      objectStore.requests.length = 0;
      const started = Date.now();
      const result = await search();
      const ms = Date.now() - started;
      expect.soft(result).toEqual({ outcome: "failed", code: "search_traces_unavailable", message: "Trace search failed. Try again later." });
      expect.soft(ms, "the refusal does not wait for the role").toBeLessThan(11_000);
      expect.soft(sts.stall.started, "the role was asked for").toBeGreaterThan(0);
      expect.soft(objectStore.requests, "no list read without the role").toEqual([]);
      expect.soft(vectorStore.queries, "no search without the role").toEqual([]);
      const closed = await expect.poll(() => sts.stall.open, { timeout: 3_000 }).toBe(0).then(() => true, () => false);
      // The endpoint answers again: the next search does not wait on the old request.
      sts.stall.at = null;
      const again = await search({ limit: 1 });
      console.log("stalled role", JSON.stringify({ at, ms, asked: sts.stall.started, open: sts.stall.open, result, again }));
      expect.soft(closed, "its connection is closed").toBe(true);
      expect(again.results?.map(hit => hit.entry_id)).toEqual([`${runs.unlisted}#2`]);
    }, 60_000);
  }
});
