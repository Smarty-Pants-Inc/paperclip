import { beforeAll, describe, expect, it } from "vitest";
import { createLocalEmbedder, type Embedder } from "./embedder.js";
import { ingestPassageLines, type Notice, type PutRecord } from "./ingest.js";
import { passageIdHash, type Passage } from "./passage.js";
import { secretPatternMatches, SECRET_PATTERN_NAMES } from "./secret-patterns.js";
import { parseSearchTracesArgs, SEARCH_TRACES_DEFINITION } from "./tool.js";

const COMPANY = "0b7e2c1a-4d3f-4a8e-9c21-5f6a7b8c9d0e";
const RUN = "6f1d2e3c-8a9b-4c5d-9e0f-1a2b3c4d5e6f";
const passage = (seq: number, text: string, extra: Record<string, unknown> = {}): Passage => ({
  id: `${RUN}#${seq}`, run_id: RUN, session_id: "5d0f8a52-7c1e-4b6a-9e2d-3f4a5b6c7d8e", company_id: COMPANY,
  agent_id: "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d", agent_name: "A1", seq, entry_type: "message",
  ts: new Date(Date.UTC(2026, 11, 14, 21, 29, seq % 60)).toISOString(), role: "assistant", tool: null, text,
  link: `/TST/agents/a1/runs/${RUN}`, source: `s3://bucket/prefix/${RUN}/receipt.json#${seq * 100}-${seq * 100 + 99}`,
  sealed: true, ...extra,
} as Passage);
const line = (value: unknown) => JSON.stringify(value);

let embedder: Embedder;
beforeAll(async () => {
  embedder = createLocalEmbedder({ threads: 2, cacheDir: process.env.PAPERCLIP_TRACE_SEARCH_MODEL_CACHE || undefined });
  await embedder.countTokens("warm up");
}, 300_000);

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

describe("ingest guards", () => {
  it("stores no client line and no credential, in the text or in any stored field, and logs no value", async () => {
    // Planted values are assembled at run time, so no literal credential sits in this file.
    const alnum = (n: number) => "Ab1".repeat(Math.ceil(n / 3)).slice(0, n);
    const token = (i: number) => "gh" + "p_" + alnum(34) + String(i).padStart(2, "0");
    const inText: Array<[string, string]> = [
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
    expect(inText.map(([name]) => name).sort()).toEqual([...SECRET_PATTERN_NAMES].sort());
    // Case mirrors the reader exactly: only the keyword group is case-insensitive, so an upper-case plural s is not.
    expect(secretPatternMatches("TOKENS: " + alnum(20))).toEqual([]);
    // One planted credential per stored field, with clean text; and in fields that are never stored.
    const inField: Array<[string, Record<string, unknown>]> = [
      ["session_id", { session_id: token(1) }], ["agent_id", { agent_id: token(2) }], ["role", { role: token(3) }],
      ["tool", { tool: token(4) }], ["entry_type", { entry_type: token(5) }], ["ts", { ts: token(6) }],
      ["ts_start", { ts_start: token(7) }], ["ts_end", { ts_end: token(8) }],
      ["source", { source: `s3://bucket/prefix/${RUN}/${token(9)}.json#1-2` }], ["source", { source: { uri: token(10) } }],
    ];
    const invalidLines = [line(passage(40, "clean", { id: `${RUN}#40 ${token(11)}` })), line(passage(41, "clean", { run_id: token(12) }))];
    const unstored = [line(passage(50, "clean words", { agent_name: token(13), link: token(14), entries: [{ note: token(15) }] }))];
    const lines = [
      line(passage(1, "a clean passage")),
      line({ ...passage(2, `typing ${token(16)}`), client: { kind: "browser" } }),
      ...inText.map(([, value], i) => line(passage(10 + i, `before\n${value}\nafter`))),
      ...inField.map(([, extra], i) => line(passage(30 + i, "clean words", extra))),
      ...invalidLines, ...unstored,
    ];
    const puts: PutRecord[] = [];
    const notices: Notice[] = [];
    // A dry run builds the same PutVectors batches as a write and hands each to onPut before the
    // send it skips, so the batches below are exactly what a write would store.
    const report = await ingestPassageLines(lines, { embedder, bucket: "example-trace-search", dryRun: true,
      onPut: put => puts.push(put), onRefused: notice => notices.push(notice), onWarning: notice => notices.push(notice) });
    const stored = puts.flatMap(put => put.vectors.map(({ key, metadata }) => ({ key, metadata })));
    expect(stored.map(vector => vector.key)).toEqual([`${RUN}#1`, `${RUN}#50`]);
    expect(report).toMatchObject({ vectors: 2, refusedSecret: inText.length + inField.length, refusedMetadata: 0,
      droppedClientLines: 1, invalid: { id: 1, run_id: 1 } });
    const everything = JSON.stringify({ stored, notices, report });
    for (let i = 1; i <= 16; i++) expect(everything).not.toContain(token(i));
    for (const [, value] of inText) expect(everything).not.toContain(value.split("\n").at(-1)!.slice(-12));
    // Refusals name the passage by a hash of its id and the reason by field and pattern names only.
    for (const [i, [name]] of inText.entries()) {
      expect(notices).toContainEqual({ idHash: passageIdHash({ id: `${RUN}#${10 + i}` }), reason: expect.stringContaining(`text:`) });
      expect(notices.find(notice => notice.idHash === passageIdHash({ id: `${RUN}#${10 + i}` }))!.reason).toContain(name);
    }
    for (const [i, [field]] of inField.entries()) {
      const notice = notices.find(item => item.idHash === passageIdHash({ id: `${RUN}#${30 + i}` }))!;
      expect(notice.reason).toBe(`secret_pattern:${field}:github_token`);
    }
    expect(JSON.stringify(notices)).not.toContain(RUN);
  });

  it("refuses a stored field outside its shape even without a credential in it", async () => {
    const puts: PutRecord[] = [];
    const report = await ingestPassageLines([
      line(passage(1, "clean", { role: "narrator" })),
      line(passage(2, "clean", { source: "https://example.com/a b" })),
      line(passage(3, "clean", { tool: "bash" })),
    ], { embedder, bucket: "example-trace-search", dryRun: true, onPut: put => puts.push(put) });
    expect(puts.flatMap(put => put.vectors.map(vector => vector.key))).toEqual([`${RUN}#3`]);
    expect(report).toMatchObject({ refusedMetadata: 2, vectors: 1 });
  });
});

describe("search tool", () => {
  it("binds the company server-side: agents cannot pass or name one", () => {
    expect(() => parseSearchTracesArgs({ query: "x", company_id: "other" })).toThrow(/argument_unknown/);
    expect(() => parseSearchTracesArgs({ query: "x", companyId: "other" })).toThrow(/argument_unknown/);
    expect(JSON.stringify(SEARCH_TRACES_DEFINITION).toLowerCase()).not.toContain("company_id");
  });
});
