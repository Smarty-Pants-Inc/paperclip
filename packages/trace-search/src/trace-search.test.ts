import { beforeAll, describe, expect, it } from "vitest";
import { createLocalEmbedder, type Embedder } from "./embedder.js";
import { ingestPassageLines } from "./ingest.js";
import { parsePassageLine, type Passage } from "./passage.js";
import { secretPatternMatches, SECRET_PATTERN_NAMES } from "./secret-patterns.js";
import { LIMITS, MIN_BILLED_PUT_BYTES, traceIndexName } from "./spec.js";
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

  it("never writes a passage that still carries a credential or PEM block, and names it by key only", async () => {
    // Planted values are assembled at run time, so no literal credential sits in this file.
    const alnum = (n: number) => "Ab1".repeat(Math.ceil(n / 3)).slice(0, n);
    const planted: Array<[string, string]> = [
      ["pem", ["-----BEGIN", "CERTIFICATE-----"].join(" ") + "\nMIIB" + alnum(20)],
      ["aws_access_key", "key " + "AK" + "IA" + "ABCDEFGHIJKLMNOP"],
      ["private_key_header", ["-----BEGIN", "RSA", "PRIVATE", "KEY-----"].join(" ")],
      ["github_token", "gh" + "p_" + alnum(36)],
      ["github_pat", "github" + "_pat_" + alnum(40)],
      ["gitlab_pat", "gl" + "pat-" + alnum(24)],
      ["sk_key", "s" + "k-" + alnum(24)],
      ["slack_token", "xo" + "xb-" + "1234567890-abcdef"],
      ["google_api_key", "AI" + "za" + alnum(35)],
      ["npm_token", "np" + "m_" + alnum(36)],
      ["jwt", ["ey" + "J" + alnum(12), "ey" + "J" + alnum(12), alnum(12)].join(".")],
      ["bearer", "Authorization: BEARER " + alnum(24)],
      ["assignment", "api" + "_key = '" + alnum(20) + "'"],
    ];
    expect(planted.map(([name]) => name).sort()).toEqual([...SECRET_PATTERN_NAMES].sort());
    // Case mirrors the reader exactly: only the keyword group is case-insensitive, so an upper-case plural s is not.
    expect(secretPatternMatches("TOKENS: " + alnum(20))).toEqual([]);
    const lines = [line(passage(1, "a clean passage")), ...planted.map(([, value], i) => line(passage(10 + i, `before\n${value}\nafter`)))];
    const refused: Array<{ key: string; reason: string }> = [];
    const client = new RecordingVectorsClient();
    const report = await ingestPassageLines(lines, { client, embedder, bucket: BUCKET, onRefused: refusal => refused.push(refusal) });
    const written = client.sent.flatMap(call => (call.input.vectors as Array<{ key: string }>).map(vector => vector.key));
    expect(written).toEqual([`${RUN}#1`]);
    expect(report).toMatchObject({ vectors: 1, refusedSecret: planted.length });
    for (const [i, [name, value]] of planted.entries()) {
      const refusal = refused.find(item => item.key === `${RUN}#${10 + i}`)!;
      expect(refusal.reason).toContain(name);
      expect(JSON.stringify(refusal)).not.toContain(value.split("\n").at(-1)!.slice(-12));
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

});

describe("search", () => {
  const answer = (name: string) => name === "QueryVectors" ? { vectors: [{
    key: `${RUN}#4.1`, distance: 0.12, scores: { fused: 0.03, bm25Scores: [{ metadataKey: "text", score: 7.5 }] },
    metadata: { run_id: RUN, agent_id: "agent-1", role: "tool", ts_start: Date.parse("2026-12-14T21:29:04.000Z"), text: "error E2042", source: "receipt.json#1-2" },
  }], distanceMetric: "cosine" } : {};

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
