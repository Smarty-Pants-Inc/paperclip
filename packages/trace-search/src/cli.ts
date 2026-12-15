#!/usr/bin/env -S npx tsx
/**
 * paperclip-trace-search: provision | ingest | search | measure.
 *
 *   provision --company <uuid>... [--create-bucket] [--execute]   (dry run unless --execute)
 *   ingest [--execute] [--threads N] [--batch-bytes N] [--company <uuid> --registered-forms FILE --registered-key-pipe FIFO] < passages.ndjson
 *     --execute needs the company's verified export of registered secret values (server/scripts/trace-search-registered-export.ts)
 *     and its one-time key on a named pipe (exit 6 without them);
 *     exit 3: disk guard (nothing read or written); exit 4: a passage was refused (over 512 tokens);
 *     exit 5: a passage had a credential pattern in a stored field, a stored field outside its shape,
 *     or a line was not a valid passage (never written). Logs name a refusal only by a hash.
 *   search --company <uuid> --query "..." [--mode hybrid|bm25|vector] [--top-k N] [--json]
 *   measure [--session-prefix p]... < passages.ndjson   (tokens, over-limit, bytes per vector; no AWS)
 *   eval --company <uuid> --queries queries.json [--passages passages.ndjson] [--top-k 10]
 *
 * PAPERCLIP_TRACE_SEARCH_BUCKET names the vector bucket (required). AWS credentials
 * come from the default chain (for example AWS_PROFILE with a role_arn chained from
 * the instance role). Nothing secret is printed. Reports go to stdout as JSON.
 */
import { createHash } from "node:crypto";
import { closeSync, createReadStream, createWriteStream, fstatSync, openSync, readFileSync } from "node:fs";
import { mkdtemp, rm, statfs } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { S3VectorsClient } from "@aws-sdk/client-s3vectors";
import { createLocalEmbedder } from "./embedder.js";
import { ingestPassagesAllOrNothing, type IngestReport } from "./ingest.js";
import { isPassageKey, isUuid, metadataLogicalBytes, parsePassageLine, passageKey, storedRecord } from "./passage.js";
import { loadProductSecretToolCatalog } from "./secret-tools.js";
import { provisionTraceSearch } from "./provision.js";
import { parseRegisteredExport, type RegisteredExport } from "./registered-values.js";
import { credentialMatches } from "./credential-check.js";
import { queryHash, searchTraces, type SearchMode } from "./search.js";
import { EMBEDDING_DIMENSION, EMBEDDING_MAX_TOKENS, NON_FILTERABLE_KEYS, TEXT_FIELD, TRACE_SEARCH_REGION, traceSearchBucket } from "./spec.js";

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
/** Copy stdin byte for byte to a file and return the sha256 of exactly those bytes (line feeds included). */
const spoolStdin = async (path: string) => {
  const hash = createHash("sha256");
  await pipeline(process.stdin, new Transform({ transform(chunk, _encoding, done) { hash.update(chunk); done(null, chunk); } }),
    createWriteStream(path, { mode: 0o600 }));
  return hash.digest("hex");
};
const region = () => process.env.PAPERCLIP_TRACE_SEARCH_REGION || TRACE_SEARCH_REGION;
const bucket = () => traceSearchBucket();
const print = (value: unknown) => process.stdout.write(`${JSON.stringify(value, null, 2)}\n`);
/** --top-k as an integer from 1 to 100, or the default; anything else is refused before anything is printed. */
const topKFlag = (value: string | undefined, fallback: number) => {
  const topK = value === undefined ? fallback : Number(value);
  if (!Number.isInteger(topK) || topK < 1 || topK > 100) throw new Error("trace_search_top_k_invalid");
  return topK;
};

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
    // Disk guard: ingest spools its input to a local file (below) and refuses to start on a nearly full disk,
    // both where the model cache is and where the spool goes.
    const minFreeBytes = Number(process.env.PAPERCLIP_TRACE_SEARCH_MIN_FREE_BYTES || 10 * 1024 ** 3);
    const spoolRoot = process.env.PAPERCLIP_TRACE_SEARCH_SPOOL_DIR || tmpdir();
    for (const where of [cacheDir ?? process.cwd(), spoolRoot]) {
      const disk = await statfs(where);
      if (disk.bavail * disk.bsize < minFreeBytes) {
        // Exit 3 before reading any input: nothing of the run is written.
        process.stderr.write(`trace_search_disk_low: ${Math.floor(disk.bavail * disk.bsize / 1024 ** 3)} GiB free, need ${Math.ceil(minFreeBytes / 1024 ** 3)} GiB\n`);
        process.exitCode = 3;
        return;
      }
    }
    const execute = f.has("execute");
    // The company's registered secret values (registered-values.ts): an --execute needs the exporter's verified export
    // (--registered-forms FILE, mode 0600) for the expected --company, and the one-time key on a named pipe
    // (--registered-key-pipe FIFO; the opened handle must be a pipe), never on disk or argv. Without them nothing is
    // read or written (exit 6). Errors are fixed codes only, never content. A dry run may check with them too.
    let registered: RegisteredExport | undefined;
    const formsFile = f.one("registered-forms");
    const keyPipe = f.one("registered-key-pipe");
    const company = f.one("company");
    const refuse = (code: string) => { process.stderr.write(`${code}\n`); process.exitCode = 6; };
    if (execute && (!formsFile || !keyPipe || !company)) return refuse("trace_search_registered_forms_required");
    if (formsFile || keyPipe || company) {
      if (!formsFile || !keyPipe || !company || !isUuid(company)) return refuse("trace_search_registered_forms_invalid");
      let keyHex = "";
      try {
        const fd = openSync(keyPipe, "r");
        try {
          if (!fstatSync(fd).isFIFO()) return refuse("trace_search_registered_key_not_a_pipe");
          keyHex = readFileSync(fd, "utf8").split("\n")[0] ?? "";
        } finally { closeSync(fd); }
      } catch { return refuse("trace_search_registered_key_unreadable"); }
      let text = "";
      try {
        const fd = openSync(formsFile, "r");
        try {
          const st = fstatSync(fd);
          if (!st.isFile() || (st.mode & 0o077) !== 0 || (typeof process.getuid === "function" && st.uid !== process.getuid())) {
            return refuse("trace_search_registered_forms_permissions");
          }
          text = readFileSync(fd, "utf8");
        } finally { closeSync(fd); }
      } catch { return refuse("trace_search_registered_forms_unreadable"); }
      try {
        registered = parseRegisteredExport(text, keyHex, { companyId: company });
      } catch (error) {
        const code = error instanceof Error ? error.message : "";
        return refuse(/^trace_search_registered_[a-z_]+$/.test(code) ? code : "trace_search_registered_forms_invalid");
      } finally { keyHex = ""; text = ""; }
    }
    // All or nothing: stdin is copied to a private file, every line is checked first, and only an input with no
    // refused line is embedded and written. A refusal therefore stops the whole input before any PutVectors.
    const spoolDir = await mkdtemp(join(spoolRoot, "trace-search-ingest-"));
    let report: IngestReport;
    let inputSha256: string;
    try {
      const spool = join(spoolDir, "input.ndjson");
      inputSha256 = await spoolStdin(spool);
      const open = () => createInterface({ input: createReadStream(spool), crlfDelay: Infinity });
      report = await ingestPassagesAllOrNothing(open, {
      embedder: createLocalEmbedder({ threads, cacheDir }), bucket: bucket(), dryRun: !execute, registered,
      batchBytes: f.one("batch-bytes") ? Number(f.one("batch-bytes")) : undefined,
      client: execute ? new S3VectorsClient({ region: region() }) : undefined,
      onPut: put => process.stderr.write(`put ${put.indexName} vectors=${put.vectors.length} bytes=${put.logicalBytes} sent=${put.sent} putMs=${put.putMs}\n`),
      onRefused: refusal => process.stderr.write(`REFUSED id_sha256=${refusal.idHash} ${refusal.reason} tokens=${refusal.tokens ?? "?"}\n`),
      onWarning: warning => process.stderr.write(`WARN id_sha256=${warning.idHash} ${warning.reason} tokens=${warning.tokens ?? "?"}\n`),
      });
    } finally {
      await rm(spoolDir, { recursive: true, force: true });
    }
    // Binds this report to its input: the sha256 of exactly the bytes read from stdin.
    report.inputSha256 = inputSha256;
    print(report);
    // Loud: a passage that does not fit is an error for the job runner, never a silent truncation.
    if (report.overTokenLimit > 0) process.exitCode = 4;
    // A passage with a credential in, or a malformed, stored field is never written, and fails the batch.
    if (report.refusedSecret > 0 || report.refusedMetadata > 0 || report.refusedInvalid > 0 || report.refusedRegistered > 0) process.exitCode = 5;
    return;
  }
  if (command === "search") {
    const company = f.one("company");
    const query = f.one("query");
    if (!company || !query) throw new Error("trace_search_usage: search needs --company and --query");
    if (!isUuid(company)) throw new Error("trace_search_company_id_invalid");
    const mode = (f.one("mode") ?? "hybrid") as SearchMode;
    if (!["hybrid", "bm25", "vector"].includes(mode)) throw new Error("trace_search_mode_invalid");
    const started = performance.now();
    const hits = await searchTraces({ companyId: company, query, mode, topK: topKFlag(f.one("top-k"), 5) },
      { client: new S3VectorsClient({ region: region() }), embedder: createLocalEmbedder({ threads, cacheDir }), bucket: bucket() });
    print({ mode, query_sha256: queryHash(query), ms: Math.round(performance.now() - started), hits });
    return;
  }
  if (command === "eval") {
    // The cross-route proof: each query in each mode, the expected passage's rank in the top K (or miss),
    // the top-3 keys, and a time-window check cutting between two adjacent entries of one run.
    const company = f.one("company");
    const queriesFile = f.one("queries");
    if (!company || !queriesFile) throw new Error("trace_search_usage: eval needs --company and --queries (and optionally --passages for the window check)");
    // Only checked values reach the report: the company as a UUID, top-k as an integer in range.
    if (!isUuid(company)) throw new Error("trace_search_company_id_invalid");
    const { readFile } = await import("node:fs/promises");
    let spec: { queries: Array<{ n: unknown; kind: unknown; query: string; expect: string }> };
    // A parse error can quote the file; report only that it failed.
    try { spec = JSON.parse(await readFile(queriesFile, "utf8")); }
    catch { throw new Error("trace_search_queries_invalid"); }
    if (!Array.isArray(spec?.queries) || !spec.queries.every(q => typeof q?.query === "string" && typeof q?.expect === "string")) {
      throw new Error("trace_search_queries_invalid");
    }
    // Only checked values are printed: n as an integer, kind in a plain-words shape, expected ids in the key shape;
    // anything else is shown by its hash.
    const shown = (value: unknown, valid: (value: string) => boolean) =>
      typeof value === "string" && valid(value) && credentialMatches(value).length === 0 ? value : `sha256:${queryHash(String(value))}`;
    const deps = { client: new S3VectorsClient({ region: region() }), embedder: createLocalEmbedder({ threads, cacheDir }), bucket: bucket() };
    const topK = topKFlag(f.one("top-k"), 10);
    const rows = [];
    for (const query of spec.queries) {
      const expected = query.expect.split(/\s+or\s+/).map(value => value.trim());
      const modes: Record<string, unknown> = {};
      for (const mode of ["bm25", "vector", "hybrid"] as const) {
        const started = performance.now();
        let hits;
        try { hits = await searchTraces({ companyId: company, query: query.query, mode, topK }, deps); }
        catch (error) {
          // A query that carries a credential is never sent; the row says so, by hash only.
          if (error instanceof Error && error.message === "trace_search_query_refused") { modes[mode] = { refused: true }; continue; }
          throw error;
        }
        const rank = hits.findIndex(hit => expected.includes(hit.key));
        modes[mode] = { rank: rank < 0 ? "miss" : rank + 1, top3: hits.slice(0, 3).map(hit => hit.key), ms: Math.round(performance.now() - started) };
      }
      rows.push({ n: Number.isInteger(query.n) ? query.n : `sha256:${queryHash(String(query.n))}`,
        kind: shown(query.kind, value => /^[A-Za-z0-9 ,.()'-]{1,80}$/.test(value)), query_sha256: queryHash(query.query),
        expect: expected.map(id => shown(id, isPassageKey)), ...modes });
    }
    let window: unknown = null;
    const passagesFile = f.one("passages");
    if (passagesFile) {
      // Only this company's passages that the ingest would store may become a query.
      const secretTools = await loadProductSecretToolCatalog();
      const passages = (await readFile(passagesFile, "utf8")).split("\n").flatMap(line => {
        const parsed = parsePassageLine(line);
        return parsed.kind === "passage" && parsed.passage.company_id === company && storedRecord(parsed.passage, secretTools).ok ? [parsed.passage] : [];
      });
      // Two adjacent entries of one run, more than a second apart; cut halfway between them.
      const pair = passages.flatMap((p, i) => {
        const next = passages[i + 1];
        if (!next || next.run_id !== p.run_id || !p.ts || !next.ts) return [];
        const a = Date.parse(p.ts_end ?? p.ts), b = Date.parse(next.ts);
        return b - a > 1000 && next.text.length > 40 && p.text.length > 40 ? [{ before: p, after: next, cut: new Date(Math.floor((a + b) / 2)).toISOString() }] : [];
      })[0];
      if (pair && isUuid(pair.before.run_id)) {
        const probe = async (args: { since?: string; until?: string }, text: string) =>
          (await searchTraces({ companyId: company, query: text.slice(0, 200), mode: "hybrid", topK: 10, runId: pair.before.run_id, ...args }, deps)).map(hit => hit.key);
        let since: string[], until: string[];
        try {
          since = await probe({ since: pair.cut }, pair.after.text);
          until = await probe({ until: pair.cut }, pair.before.text);
        } catch (error) {
          if (!(error instanceof Error) || error.message !== "trace_search_query_refused") throw error;
          since = until = [];
        }
        window = { run_id: pair.before.run_id, before: pair.before.id, after: pair.after.id, cut: pair.cut,
          since: { afterPresent: since.includes(pair.after.id), beforeAbsent: !since.includes(pair.before.id), top3: since.slice(0, 3) },
          until: { beforePresent: until.includes(pair.before.id), afterAbsent: !until.includes(pair.after.id), top3: until.slice(0, 3) } };
      }
    }
    print({ company, topK, queries: rows, window });
    return;
  }
  if (command === "measure") {
    // Local only: how the input's passages tokenize and what each vector weighs, before any PUT.
    // --session-prefix <p> (repeatable) adds a subtotal for sessions whose id starts with any prefix.
    const embedder = createLocalEmbedder({ threads, cacheDir });
    const secretTools = await loadProductSecretToolCatalog();
    const prefixes = f.all("session-prefix");
    const nonFilterable = new Set<string>(NON_FILTERABLE_KEYS);
    const empty = () => ({ passages: 0, over: 0, mismatch: 0, textBytes: 0, filterableBytes: 0, nonFilterableBytes: 0, keyBytes: 0, tokens: [] as number[], sessions: new Set<string>() });
    const all = empty(), subset = empty();
    for await (const line of stdinLines()) {
      const parsed = parsePassageLine(line);
      if (parsed.kind !== "passage") continue;
      const built = storedRecord(parsed.passage, secretTools);
      if (!built.ok) continue;
      const { metadata } = built.record;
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
          // The same per-entry model as the ingest's batching and report (metadataLogicalBytes).
          const bytes = metadataLogicalBytes({ [key]: value });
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
      return { sessions: t.sessions.size, passages: t.passages, overTokenLimit: t.over, tokenCountMismatch: t.mismatch,
        tokens: { p50: at(0.5), p90: at(0.9), p99: at(0.99), max: tokens.at(-1) ?? 0 },
        totals: { textBytes: t.textBytes, keyBytes: t.keyBytes, filterableBytes: t.filterableBytes, nonFilterableBytes: t.nonFilterableBytes,
          vectorDataBytes: t.passages * vectorBytes },
        perVector: { logicalBytes: t.passages ? perVector : 0, keyBytes: Math.round(t.keyBytes / n),
          filterableBytes: Math.round(t.filterableBytes / n), nonFilterableBytes: Math.round(t.nonFilterableBytes / n),
          searchableTextBytes: Math.round(t.textBytes / n) },
        // Pricing inputs (mean bytes per vector): K = key + filterable; U = other
        // non-filterable metadata, excluding the searchable text value and its 4-byte "text" key name.
        pricingInputs: { K: +((t.keyBytes + t.filterableBytes) / n).toFixed(2),
          U: +((t.nonFilterableBytes - t.textBytes - Buffer.byteLength(TEXT_FIELD) * t.passages) / n).toFixed(2),
          textKeyNameBytesPerVector: Buffer.byteLength(TEXT_FIELD), searchableTextBytes: +(t.textBytes / n).toFixed(2),
          note: "metadata bytes are key-name + value UTF-8 bytes; numbers counted as their decimal digits" },
        // Text bytes as a share of the logical vector size (not text as a share of the source).
        textShareOfLogicalBytes: t.passages ? +((t.textBytes / n) / perVector).toFixed(3) : 0 };
    };
    // A prefix is printed only as a lower-case id prefix; anything else by its hash.
    const shownPrefixes = prefixes.map(prefix => /^[0-9a-f-]{1,36}$/.test(prefix) ? prefix : `sha256:${queryHash(prefix)}`);
    print({ all: summary(all), ...(prefixes.length ? { subset: { prefixes: shownPrefixes, ...summary(subset) } } : {}) });
    return;
  }
  throw new Error("trace_search_usage: paperclip-trace-search provision|ingest|search|measure|eval (see the file header)");
}

main().catch(error => {
  // Only this package's own codes and AWS error names are printed: other messages can quote input.
  const message = !(error instanceof Error) ? "error"
    : error.message.startsWith("trace_search_usage: ") ? error.message
    : /^(?:trace_search|search_traces)_[a-z0-9_]+(?::|$)/.test(error.message) ? error.message.split(":")[0]
    : `error: ${error.name}`;
  process.stderr.write(`${message}\n`);
  process.exit(1);
});
