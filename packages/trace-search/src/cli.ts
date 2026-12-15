#!/usr/bin/env -S npx tsx
/**
 * paperclip-trace-search: provision | ingest | search | measure.
 *
 *   provision --company <uuid>... [--create-bucket] [--execute]   (dry run unless --execute)
 *   ingest [--execute] [--threads N] [--batch-bytes N] < passages.ndjson
 *     exit 3: disk guard (nothing read or written); exit 4: a passage was refused (over 512 tokens)
 *   search --company <uuid> --query "..." [--mode hybrid|bm25|vector] [--top-k N] [--json]
 *   measure [--session-prefix p]... < passages.ndjson   (tokens, over-limit, bytes per vector; no AWS)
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
import { EMBEDDING_DIMENSION, EMBEDDING_MAX_TOKENS, NON_FILTERABLE_KEYS, TRACE_SEARCH_REGION, traceSearchBucket } from "./spec.js";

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
    if (disk.bavail * disk.bsize < minFreeBytes) {
      // Exit 3 before reading any input: nothing of the run is written.
      process.stderr.write(`trace_search_disk_low: ${Math.floor(disk.bavail * disk.bsize / 1024 ** 3)} GiB free, need ${Math.ceil(minFreeBytes / 1024 ** 3)} GiB\n`);
      process.exitCode = 3;
      return;
    }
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
    if (report.overTokenLimit > 0) process.exitCode = 4;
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
    // --session-prefix <p> (repeatable) adds a subtotal for sessions whose id starts with any prefix.
    const embedder = createLocalEmbedder({ threads, cacheDir });
    const prefixes = f.all("session-prefix");
    const nonFilterable = new Set<string>(NON_FILTERABLE_KEYS);
    const empty = () => ({ passages: 0, over: 0, mismatch: 0, textBytes: 0, filterableBytes: 0, nonFilterableBytes: 0, keyBytes: 0, tokens: [] as number[], sessions: new Set<string>() });
    const all = empty(), subset = empty();
    for await (const line of stdinLines()) {
      const parsed = parsePassageLine(line);
      if (parsed.kind !== "passage") continue;
      const metadata = passageMetadata(parsed.passage);
      const count = await embedder.countTokens(String(metadata.text));
      const session = String(parsed.passage.session_id ?? "");
      const targets = prefixes.some(prefix => session.startsWith(prefix)) ? [all, subset] : [all];
      for (const t of targets) {
        t.passages += 1;
        t.tokens.push(count);
        if (count > EMBEDDING_MAX_TOKENS) t.over += 1;
        if (typeof parsed.passage.tokens === "number" && parsed.passage.tokens !== count) t.mismatch += 1;
        t.textBytes += Buffer.byteLength(String(metadata.text));
        t.keyBytes += Buffer.byteLength(passageKey(parsed.passage));
        t.sessions.add(session);
        for (const [key, value] of Object.entries(metadata)) {
          // Logical size of one metadata entry: key plus value bytes.
          const bytes = Buffer.byteLength(key) + Buffer.byteLength(typeof value === "string" ? value : String(value));
          if (nonFilterable.has(key)) t.nonFilterableBytes += bytes; else t.filterableBytes += bytes;
        }
      }
    }
    const summary = (t: ReturnType<typeof empty>) => {
      const tokens = [...t.tokens].sort((a, b) => a - b);
      const at = (q: number) => tokens.length ? tokens[Math.min(tokens.length - 1, Math.floor(q * tokens.length))] : 0;
      const n = t.passages || 1;
      const vectorBytes = EMBEDDING_DIMENSION * 4;
      const perVector = Math.round(vectorBytes + (t.keyBytes + t.filterableBytes + t.nonFilterableBytes) / n);
      return { sessions: t.sessions.size, passages: t.passages, overTokenLimit: t.over, readerTokenCountMismatch: t.mismatch,
        tokens: { p50: at(0.5), p90: at(0.9), p99: at(0.99), max: tokens.at(-1) ?? 0 },
        totals: { textBytes: t.textBytes, keyBytes: t.keyBytes, filterableBytes: t.filterableBytes, nonFilterableBytes: t.nonFilterableBytes,
          vectorDataBytes: t.passages * vectorBytes },
        perVector: { logicalBytes: t.passages ? perVector : 0, keyBytes: Math.round(t.keyBytes / n),
          filterableBytes: Math.round(t.filterableBytes / n), nonFilterableBytes: Math.round(t.nonFilterableBytes / n),
          searchableTextBytes: Math.round(t.textBytes / n) },
        searchableFraction: t.passages ? +((t.textBytes / n) / perVector).toFixed(3) : 0 };
    };
    print({ all: summary(all), ...(prefixes.length ? { subset: { prefixes, ...summary(subset) } } : {}) });
    return;
  }
  throw new Error("usage: paperclip-trace-search provision|ingest|search|measure (see the file header)");
}

main().catch(error => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
});
