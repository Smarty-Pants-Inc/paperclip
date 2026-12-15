import { beforeAll, describe, expect, it } from "vitest";
import { createLocalEmbedder, type Embedder } from "./embedder.js";
import { ingestPassageLines } from "./ingest.js";
import { parsePassageLine, passageKey, passageMetadata, truncateUtf8, type Passage } from "./passage.js";
import { provisionTraceSearch } from "./provision.js";
import { queryInput, searchTraces } from "./search.js";
import { LIMITS, MIN_BILLED_PUT_BYTES, NON_FILTERABLE_KEYS, iamPolicies, traceIndexName } from "./spec.js";
import { executeSearchTraces, parseSearchTracesArgs } from "./tool.js";

// The only double is the AWS boundary: it records each command and answers like S3 Vectors.
class RecordingVectorsClient {
  sent: Array<{ name: string; input: Record<string, any> }> = [];
  constructor(private readonly answer: (name: string, input: Record<string, any>) => unknown = () => ({})) {}
  async send(command: object) {
    const name = command.constructor.name.replace(/Command$/, "");
    const input = (command as { input: Record<string, any> }).input;
    this.sent.push({ name, input });
    return this.answer(name, input);
  }
}

const COMPANY = "0b7e2c1a-4d3f-4a8e-9c21-5f6a7b8c9d0e";
const BUCKET = "example-trace-search";
const RUN = "6f1d2e3c-8a9b-4c5d-9e0f-1a2b3c4d5e6f";
const passage = (seq: number, text: string, extra: Partial<Passage> = {}): Passage => ({
  id: `${RUN}#${seq}`, run_id: RUN, session_id: "s1", company_id: COMPANY, agent_id: "agent-1", agent_name: "A1", seq,
  entry_type: "message", ts: new Date(Date.UTC(2026, 11, 14, 21, 29, seq)).toISOString(), role: "assistant", tool: null,
  text, link: `/TST/agents/agent-1/runs/${RUN}`, source: `s3://bucket/prefix/${RUN}/receipt.json#${seq * 100}-${seq * 100 + 99}`,
  sealed: true, ...extra,
});
const line = (value: unknown) => JSON.stringify(value);

let embedder: Embedder;
beforeAll(async () => {
  embedder = createLocalEmbedder({ threads: 2, cacheDir: process.env.PAPERCLIP_TRACE_SEARCH_MODEL_CACHE || undefined });
  await embedder.countTokens("warm up");
}, 300_000);

describe("passages", () => {
  it("drops client lines, refuses malformed lines and keeps the reader's id", () => {
    expect(parsePassageLine(line({ ...passage(1, "x"), client: { kind: "browser" } }))).toEqual({ kind: "client" });
    expect(parsePassageLine("{not json")).toEqual({ kind: "invalid", reason: "json" });
    expect(parsePassageLine(line({ ...passage(1, "x"), seq: -1 }))).toEqual({ kind: "invalid", reason: "seq" });
    // No reader id: refused, never derived (split pieces of one seq would overwrite each other).
    const { id: _id, ...noId } = passage(1, "x");
    expect(parsePassageLine(line(noId))).toEqual({ kind: "invalid", reason: "id" });
    expect(parsePassageLine(line(passage(1, "   ")))).toEqual({ kind: "empty" });
    expect(parsePassageLine(line(passage(7, "hello")))).toMatchObject({ kind: "passage", passage: { seq: 7, run_id: RUN } });
  });

  it("maps filterable and non-filterable metadata, with numeric ts_start and ts_end", () => {
    const metadata = passageMetadata(passage(3, "the lease expired"));
    expect(metadata).toMatchObject({ run_id: RUN, agent_id: "agent-1", role: "assistant", text: "the lease expired",
      ts_start: Date.UTC(2026, 11, 14, 21, 29, 3), ts_end: Date.UTC(2026, 11, 14, 21, 29, 3) });
    for (const derived of ["link", "ts", "agent_name", "seq", "seq_end", "part_index"]) expect(metadata[derived]).toBeUndefined();
    expect(passageMetadata({ ...passage(3, "packed"), ts_start: "2026-12-14T21:00:00Z", ts_end: "2026-12-14T21:05:00Z" }))
      .toMatchObject({ ts_start: Date.parse("2026-12-14T21:00:00Z"), ts_end: Date.parse("2026-12-14T21:05:00Z") });
    expect(metadata.source).toBe("receipt.json#300-399");
    expect(metadata.link).toBeUndefined();
    for (const key of Object.keys(metadata)) {
      if (!(NON_FILTERABLE_KEYS as readonly string[]).includes(key)) expect(Buffer.byteLength(String(metadata[key]))).toBeLessThanOrEqual(LIMITS.filterableStringBytes);
    }
  });

  it("cuts UTF-8 without breaking a character", () => {
    expect(truncateUtf8("aé€😀", 6)).toBe("aé");
    expect(Buffer.byteLength(truncateUtf8("€".repeat(50_000), LIMITS.fullTextFieldBytes))).toBeLessThanOrEqual(LIMITS.fullTextFieldBytes);
  });
});

describe("local bge-small embedder", () => {
  it("returns 384-dim unit vectors that place a paraphrase nearer than an unrelated text", async () => {
    const [a, b, c] = await embedder.embed([
      "The sandbox lease ran out before the warm reply could reuse it.",
      "The box's rental period had already expired when the quick answer tried to use it again.",
      "Bake the bread at 220 degrees for forty minutes.",
    ]);
    const dot = (x: Float32Array, y: Float32Array) => x.reduce((sum, value, i) => sum + value * y[i]!, 0);
    expect(a!.length).toBe(384);
    expect(Math.abs(dot(a!, a!) - 1)).toBeLessThan(1e-3);
    expect(dot(a!, b!)).toBeGreaterThan(dot(a!, c!));
  });

  it("counts tokens with the pinned tokenizer, special tokens included", async () => {
    expect(await embedder.countTokens("hello")).toBe(3); // [CLS] hello [SEP]
  });
});

describe("ingest", () => {
  it("indexes the reader's passages under the reader's keys and refuses, loudly, any over 512 tokens", async () => {
    const long = Array.from({ length: 150 }, (_, i) => `step ${i} wrote /srv/ci/box-${i}.log and saw error E${2000 + i};`).join(" ");
    const lines = [
      line({ ...passage(1, "Starting the review of PR 1709.\nReading the stamp module now."), seq_end: 2 }),
      line(passage(3, "tool output", { role: "tool", tool: "bash", id: `${RUN}#3.0`, part_index: 0 })),
      line(passage(3, "more output", { role: "tool", tool: "bash", id: `${RUN}#3.1`, part_index: 1 })),
      line(passage(4, long)),                                          // the reader failed to split: refused
      line({ ...passage(6, "typing"), client: { kind: "browser" } }),  // client: dropped
      line(passage(7, "still streaming", { sealed: false })),
    ];
    const refused: unknown[] = [];
    const client = new RecordingVectorsClient();
    const report = await ingestPassageLines(lines, { client, embedder, bucket: BUCKET, onRefused: refusal => refused.push(refusal) });
    const vectors = client.sent.flatMap(call => call.input.vectors as Array<{ key: string; metadata: Record<string, any>; data: { float32: number[] } }>);
    expect(vectors.map(vector => vector.key)).toEqual([`${RUN}#1`, `${RUN}#3.0`, `${RUN}#3.1`, `${RUN}#7`]);
    expect(vectors[0]!.metadata).toMatchObject({ run_id: RUN, text: "Starting the review of PR 1709.\nReading the stamp module now." });
    expect(report).toMatchObject({ passages: 5, vectors: 4, overTokenLimit: 1, droppedClientLines: 1 });
    expect(refused).toEqual([{ key: `${RUN}#4`, reason: "over_token_limit", tokens: expect.any(Number) }]);
    for (const vector of vectors) expect(vector.data.float32.length).toBe(384);
    for (const call of client.sent) {
      expect(call.name).toBe("PutVectors");
      expect(call.input).toMatchObject({ vectorBucketName: BUCKET, indexName: traceIndexName(COMPANY) });
    }
  });

  it("batches at most 500 vectors and at least the 128 KiB billing minimum except the final flush", async () => {
    const lines = Array.from({ length: 1100 }, (_, i) => line(passage(i, `entry ${i}: ${"x".repeat(180)}`)));
    const client = new RecordingVectorsClient();
    const report = await ingestPassageLines(lines, { client, embedder, bucket: BUCKET, batchBytes: MIN_BILLED_PUT_BYTES });
    const sizes = client.sent.map(call => (call.input.vectors as unknown[]).length);
    expect(Math.max(...sizes)).toBeLessThanOrEqual(LIMITS.vectorsPerPut);
    expect(report.vectors).toBe(1100);
    expect(report.putsBelowMinimum).toBeLessThanOrEqual(1);
  }, 300_000);

  it("sends nothing in a dry run", async () => {
    const client = new RecordingVectorsClient();
    const report = await ingestPassageLines([line(passage(1, "dry"))], { client, embedder, bucket: BUCKET, dryRun: true });
    expect(client.sent).toEqual([]);
    expect(report).toMatchObject({ dryRun: true, vectors: 1, puts: 1 });
  });

  it("keys are the reader's id, verbatim, split suffix included", () => {
    expect(passageKey({ id: `${RUN}#5.2` })).toBe(`${RUN}#5.2`);
    expect(parsePassageLine(line(passage(5, "x", { id: `other#5` })))).toEqual({ kind: "invalid", reason: "id" });
  });
});

describe("search", () => {
  const answer = (name: string) => name === "QueryVectors" ? { vectors: [{
    key: `${RUN}#4.1`, distance: 0.12, scores: { fused: 0.03, bm25Scores: [{ metadataKey: "text", score: 7.5 }] },
    metadata: { run_id: RUN, agent_id: "agent-1", role: "tool", ts_start: Date.parse("2026-12-14T21:29:04.000Z"), text: "error E2042", source: "receipt.json#1-2" },
  }], distanceMetric: "cosine" } : {};

  it("builds bm25, vector and hybrid requests for the bound company's index", async () => {
    const [vector] = await embedder.embed(["lease expired"]);
    const bm25 = queryInput({ companyId: COMPANY, query: "E2042", mode: "bm25" }, null, BUCKET);
    expect(bm25).toMatchObject({ indexName: traceIndexName(COMPANY), queryTexts: [{ text: "E2042", metadataKey: "text" }], returnMetadata: true });
    expect(bm25.queryVector).toBeUndefined();
    const onlyVector = queryInput({ companyId: COMPANY, query: "lease expired", mode: "vector" }, vector!, BUCKET);
    expect(onlyVector.queryTexts).toBeUndefined();
    expect(onlyVector.queryVector?.float32?.length).toBe(384);
    const hybrid = queryInput({ companyId: COMPANY, query: "lease expired", mode: "hybrid", since: "2026-12-14T00:00:00Z", runId: RUN, topK: 500 }, vector!, BUCKET);
    expect(hybrid).toMatchObject({ topK: LIMITS.maxTopK, filter: { $and: [{ ts_end: { $gte: Date.parse("2026-12-14T00:00:00Z") } }, { run_id: { $eq: RUN } }] } });
    expect(hybrid.queryVector && hybrid.queryTexts).toBeTruthy();
    // A time without a zone would be read as server-local time, so it is refused.
    expect(() => queryInput({ companyId: COMPANY, query: "x", mode: "bm25", since: "2026-12-15T03:00:00" }, null, BUCKET)).toThrow(/needs_timezone/);
    expect(queryInput({ companyId: COMPANY, query: "x", mode: "bm25", until: "2026-12-15T03:00:00+01:00" }, null, BUCKET).filter)
      .toEqual({ ts_start: { $lte: Date.parse("2026-12-15T02:00:00Z") } });
  });

  it("returns passage, run id, agent and scores; bm25 embeds nothing", async () => {
    const client = new RecordingVectorsClient(answer);
    const noModel = { ...embedder, embed: async () => { throw new Error("bm25 must not embed"); } };
    const hits = await searchTraces({ companyId: COMPANY, query: "E2042", mode: "bm25" }, { client, embedder: noModel, bucket: BUCKET });
    expect(hits).toEqual([expect.objectContaining({ run_id: RUN, agent: "agent-1", ts: "2026-12-14T21:29:04.000Z", text: "error E2042", key: `${RUN}#4.1`, scores: { fused: 0.03, bm25: 7.5, distance: 0.12 } })]);
  });

  it("the tool binds the company server-side, resolves the link per hit and returns no S3 source", async () => {
    const client = new RecordingVectorsClient(answer);
    expect(() => parseSearchTracesArgs({ query: "x", company_id: "other" })).toThrow(/argument_unknown/);
    const result = await executeSearchTraces({ companyId: COMPANY }, { query: "E2042", mode: "bm25" },
      { client, embedder, bucket: BUCKET, resolveLink: async hit => `/TST/agents/${hit.agent_id}/runs/${hit.run_id}`,
        resolveAgentName: async id => id === "agent-1" ? "A1" : null });
    expect(client.sent[0]!.input.indexName).toBe(traceIndexName(COMPANY));
    expect(result.results).toEqual([{ text: "error E2042", link: `/TST/agents/agent-1/runs/${RUN}`, run_id: RUN, agent: "A1", role: "tool", ts: "2026-12-14T21:29:04.000Z", entry_id: `${RUN}#4.1` }]);
    const missing = new RecordingVectorsClient(() => { throw Object.assign(new Error("no index"), { name: "NotFoundException" }); });
    expect(await executeSearchTraces({ companyId: COMPANY }, { query: "x", mode: "bm25" }, { client: missing, bucket: BUCKET, resolveLink: async () => null }))
      .toMatchObject({ results: [], note: expect.stringMatching(/not indexed/) });
  });
});

describe("provisioning", () => {
  it("plans the bucket and per-company index exactly as the spec says, without sending", async () => {
    const steps = await provisionTraceSearch({ companyIds: [COMPANY], createBucket: true, bucket: BUCKET });
    expect(steps).toEqual([
      { operation: "CreateVectorBucket", input: { vectorBucketName: BUCKET, encryptionConfiguration: { sseType: "AES256" } }, outcome: "planned" },
      { operation: "CreateIndex", outcome: "planned", input: { vectorBucketName: BUCKET, indexName: `traces-${COMPANY}`,
        dataType: "float32", dimension: 384, distanceMetric: "cosine",
        metadataConfiguration: { nonFilterableMetadataKeys: [...NON_FILTERABLE_KEYS], textSearchConfigurations: [{ metadataKey: "text" }] } } },
    ]);
    const policies = iamPolicies("123456789012", BUCKET);
    expect(policies.indexer.Statement[0]!.Action).toEqual(["s3vectors:PutVectors", "s3vectors:GetIndex", "s3vectors:ListIndexes"]);
    expect(policies.searcher.Statement[0]!.Action).toEqual(["s3vectors:QueryVectors", "s3vectors:GetVectors"]);
  });
});
