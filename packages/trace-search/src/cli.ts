#!/usr/bin/env -S npx tsx
/**
 * paperclip-trace-search: provision | ingest | search | measure.
 *
 *   provision --company <uuid>... [--create-bucket] [--execute]   (dry run unless --execute)
 *   ingest [--execute] [--threads N] [--batch-bytes N] < passages.ndjson
 *   search --company <uuid> --query "..." [--mode hybrid|bm25|vector] [--top-k N] [--json]
 *   measure < passages.ndjson    (token lengths, over-limit count, bytes per vector; no AWS)
 *
 * PAPERCLIP_TRACE_SEARCH_BUCKET names the vector bucket (required). AWS credentials
 * come from the default chain (for example AWS_PROFILE with a role_arn chained from
 * the instance role). Nothing secret is printed. Reports go to stdout as JSON.
 */
import { statfs } from "node:fs/promises";
import { createInterface } from "node:readline";
import { S3VectorsClient } from "@aws-sdk/client-s3vectors";
import { createLocalEmbedder } from "./embedder.js";
import { ingestPassageLines } from "./ingest.js";
import { parsePassageLine, passageKey, passageMetadata } from "./passage.js";
import { provisionTraceSearch } from "./provision.js";
import { searchTraces, type SearchMode } from "./search.js";
import { EMBEDDING_DIMENSION, EMBEDDING_MAX_TOKENS, TRACE_SEARCH_REGION, traceSearchBucket } from "./spec.js";

function flags(argv: string[]) {
  const values = new Map<string, string[]>();
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (!arg.startsWith("--")) continue;
    const next = argv[i + 1];
    const value = next !== undefined && !next.startsWith("--") ? (i++, next) : "true";
    values.set(arg.slice(2), [...(values.get(arg.slice(2)) ?? []), value]);
  }
  return { one: (name: string) => values.get(name)?.at(-1), all: (name: string) => values.get(name) ?? [], has: (name: string) => values.has(name) };
}

const stdinLines = () => createInterface({ input: process.stdin, crlfDelay: Infinity });
const region = () => process.env.PAPERCLIP_TRACE_SEARCH_REGION || TRACE_SEARCH_REGION;
const bucket = () => traceSearchBucket();
const print = (value: unknown) => process.stdout.write(`${JSON.stringify(value, null, 2)}\n`);

async function main() {
  const [command, ...rest] = process.argv.slice(2);
  const f = flags(rest);
  const threads = f.one("threads") ? Number(f.one("threads")) : 1;
  const cacheDir = process.env.PAPERCLIP_TRACE_SEARCH_MODEL_CACHE || undefined;
  if (command === "provision") {
    const execute = f.has("execute");
    print(await provisionTraceSearch({ companyIds: f.all("company"), bucket: bucket(), createBucket: f.has("create-bucket"),
      dryRun: !execute, client: execute ? new S3VectorsClient({ region: region() }) : undefined }));
    return;
  }
  if (command === "ingest") {
    // Disk guard: ingest streams stdin and keeps no large local state, and refuses to start on a nearly full disk.
    const minFreeBytes = Number(process.env.PAPERCLIP_TRACE_SEARCH_MIN_FREE_BYTES || 10 * 1024 ** 3);
    const disk = await statfs(cacheDir ?? process.cwd());
    if (disk.bavail * disk.bsize < minFreeBytes) throw new Error(`trace_search_disk_low: ${Math.floor(disk.bavail * disk.bsize / 1024 ** 3)} GiB free, need ${Math.ceil(minFreeBytes / 1024 ** 3)} GiB`);
    const execute = f.has("execute");
    const report = await ingestPassageLines(stdinLines(), {
      embedder: createLocalEmbedder({ threads, cacheDir }), bucket: bucket(), dryRun: !execute,
      batchBytes: f.one("batch-bytes") ? Number(f.one("batch-bytes")) : undefined,
      client: execute ? new S3VectorsClient({ region: region() }) : undefined,
      onPut: put => process.stderr.write(`put ${put.indexName} vectors=${put.vectors} bytes=${put.logicalBytes} sent=${put.sent}\n`),
      onRefused: refusal => process.stderr.write(`REFUSED ${refusal.key} ${refusal.reason} tokens=${refusal.tokens ?? "?"}\n`),
    });
    print(report);
    // Loud: a passage the reader did not fit is an error for the job runner, never a silent truncation.
    if (report.overTokenLimit > 0) process.exitCode = 3;
    return;
  }
  if (command === "search") {
    const company = f.one("company");
    const query = f.one("query");
    if (!company || !query) throw new Error("search needs --company and --query");
    const mode = (f.one("mode") ?? "hybrid") as SearchMode;
    const started = performance.now();
    const hits = await searchTraces({ companyId: company, query, mode, topK: f.one("top-k") ? Number(f.one("top-k")) : 5 },
      { client: new S3VectorsClient({ region: region() }), embedder: createLocalEmbedder({ threads, cacheDir }), bucket: bucket() });
    print({ mode, query, ms: Math.round(performance.now() - started), hits });
    return;
  }
  if (command === "measure") {
    // Local only: how the reader's passages tokenize and what each vector weighs, before any PUT.
    const embedder = createLocalEmbedder({ threads, cacheDir });
    let passages = 0, over = 0, textBytes = 0, metadataBytes = 0, keyBytes = 0;
    const tokens: number[] = [];
    for await (const line of stdinLines()) {
      const parsed = parsePassageLine(line);
      if (parsed.kind !== "passage") continue;
      passages += 1;
      const metadata = passageMetadata(parsed.passage);
      const count = await embedder.countTokens(String(metadata.text));
      tokens.push(count);
      if (count > EMBEDDING_MAX_TOKENS) over += 1;
      textBytes += Buffer.byteLength(String(metadata.text));
      metadataBytes += Buffer.byteLength(JSON.stringify(metadata));
      keyBytes += Buffer.byteLength(passageKey(parsed.passage));
    }
    tokens.sort((a, b) => a - b);
    const at = (q: number) => tokens.length ? tokens[Math.min(tokens.length - 1, Math.floor(q * tokens.length))] : 0;
    const perVector = passages ? Math.round((passages * EMBEDDING_DIMENSION * 4 + keyBytes + metadataBytes) / passages) : 0;
    print({ passages, overTokenLimit: over, tokens: { p50: at(0.5), p90: at(0.9), p99: at(0.99), max: tokens.at(-1) ?? 0 },
      bytesPerVector: perVector, keyBytesPerVector: passages ? Math.round(keyBytes / passages) : 0,
      metadataBytesPerVector: passages ? Math.round(metadataBytes / passages) : 0,
      searchableBytesPerVector: passages ? Math.round(textBytes / passages) : 0,
      searchableFraction: perVector ? +((textBytes / passages) / perVector).toFixed(3) : 0 });
    return;
  }
  throw new Error("usage: paperclip-trace-search provision|ingest|search|measure (see the file header)");
}

main().catch(error => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
});
