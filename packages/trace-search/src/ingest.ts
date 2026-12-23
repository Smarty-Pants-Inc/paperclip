import { createHash } from "node:crypto";
import { PutVectorsCommand } from "@aws-sdk/client-s3vectors";
import type { Embedder } from "./embedder.js";
import { fitsTextField, lineHash, metadataLogicalBytes, parsePassageLine, passageIdHash, storedRecord, type Passage } from "./passage.js";
import { MIRRORED_PRODUCT_SOURCES_SHA256, PRODUCT_PATTERNS_SHA256 } from "./product-patterns.js";
import { SCANNER_PATTERNS_SHA256 } from "./scanner-patterns.js";
import { loadProductSecretToolCatalog, type SecretToolCatalog } from "./secret-tools.js";
import { registeredValueRefusal, type RegisteredExport } from "./registered-values.js";
import { EMBEDDING_DIMENSION, EMBEDDING_MAX_TOKENS, LIMITS, MIN_BILLED_PUT_BYTES, traceIndexName, traceSearchBucket } from "./spec.js";

/** The AWS boundary: an S3VectorsClient, or a recording double in tests. */
export type VectorsClient = { send(command: object): Promise<unknown> };

export type IngestOptions = {
  client?: VectorsClient;
  bucket?: string;
  embedder: Embedder;
  /** Record the requests without sending them. */
  dryRun?: boolean;
  /** Check every line (parse, stored fields, credentials, token count, field size) without embedding or writing. */
  checkOnly?: boolean;
  /** Flush a batch once its logical size reaches this many bytes (at least the 128 KiB PUT minimum). */
  batchBytes?: number;
  onPut?: (put: PutRecord) => void;
  /**
   * Called for every passage that is refused and not written. It names the passage only by
   * a hash of its id (passageIdHash), and the reason only by field and pattern names.
   */
  onRefused?: (refusal: Notice) => void;
  /** Called for a passage that is written but differs from its input (its token count). */
  onWarning?: (warning: Notice) => void;
  /** The product's secret-store tool catalog (secret-tools.ts); read from the product's own sources when absent. */
  secretTools?: SecretToolCatalog;
  /** The company's registered secret values, as a verified export (registered-values.ts): a passage holding one is
   * refused, and so is a passage of another company or of a run the export does not list. REQUIRED for a write: an
   * ingest that would write without it throws before reading its input. */
  registered?: RegisteredExport;
};

/** idHash is a hash of the passage id, or of the whole line when the line is not a valid passage. */
export type Notice = { idHash: string; reason: string; tokens?: number };
export type StoredVector = { key: string; data: { float32: number[] }; metadata: Record<string, string | number> };
/** One PutVectors request: in a dry run, exactly what would have been sent. */
export type PutRecord = { indexName: string; vectors: StoredVector[]; logicalBytes: number; sent: boolean; putMs: number };

export type IngestReport = {
  lines: number;
  passages: number;
  vectors: number;
  /** Passages over the model's 512-token limit. The input must split them; they are never truncated here. */
  overTokenLimit: number;
  /** Passages whose input token count differs from this tokenizer's count (indexed, but reported). */
  tokenCountMismatch: number;
  /** Passages with a credential or PEM pattern in any stored field (text, key or metadata): never written. */
  refusedSecret: number;
  /** Passages with a stored field outside its fixed shape: never written. */
  refusedMetadata: number;
  /** Lines that are not a valid passage (bad JSON, id, run_id, company_id, seq or text): never written. */
  refusedInvalid: number;
  /** Passages holding a secret value registered for any run of the company, or of another company or a run the
   * export does not list (registered-values.ts): never written. */
  refusedRegistered: number;
  /** Whether the registered-values check ran: the export's company and how many runs it lists. */
  registeredForms: { companyId: string; runs: number } | null;
  /** Which rules checked this input: the product's mirrored rules and their pinned sources (product-patterns.ts), the
   * scanner rules (scanner-patterns.ts) and the product's secret-store tool catalog (secret-tools.ts), by sha256. */
  rules: { productSha256: string; productSourcesSha256: string; scannerSha256: string; secretToolCatalogSha256: string };
  droppedClientLines: number;
  emptyLines: number;
  invalid: Record<string, number>;
  puts: number;
  logicalBytes: number;
  textBytes: number;
  putsBelowMinimum: number;
  batchBytes: { min: number; mean: number; max: number };
  perIndex: Record<string, number>;
  /** Embedding calls only (inner timer). */
  embedSeconds: number;
  vectorsPerSecond: number;
  /** PutVectors round trips (0 in a dry run). */
  putSeconds: { total: number; min: number; mean: number; max: number };
  /** The whole call, input read to last PUT, and vectors per second over it. */
  wallSeconds: number;
  wallVectorsPerSecond: number;
  dryRun: boolean;
  /** The CLI's sha256 of exactly the bytes it read from stdin (set after the whole input is read). */
  inputSha256?: string;
  /** Set when a check of the whole input found a refusal, so nothing of it was embedded or written. */
  stoppedBeforeWrite?: boolean;
};

type Pending = { key: string; text: string; metadata: Record<string, string | number> };

/** Logical bytes of one vector: vector data, key and metadata (same model as the measure command). */
function logicalBytes(item: Pending): number {
  return EMBEDDING_DIMENSION * 4 + Buffer.byteLength(item.key) + metadataLogicalBytes(item.metadata);
}

/**
 * One pass over the passage NDJSON into one S3 Vectors index per company (private: every
 * write goes through ingestPassagesAllOrNothing, which checks the whole input first). The
 * input is split before it arrives: each passage must fit
 * the model's 512 tokens, special tokens included. This verifies that with the
 * same tokenizer and refuses, counts and reports any passage that does not; it
 * never truncates or splits. Same keys overwrite, so a re-ingest is idempotent.
 */
async function ingestPass(lines: AsyncIterable<string> | Iterable<string>, options: IngestOptions & { secretTools: SecretToolCatalog }): Promise<IngestReport> {
  const bucket = options.bucket ?? traceSearchBucket();
  const target = Math.max(options.batchBytes ?? 1024 * 1024, MIN_BILLED_PUT_BYTES);
  if (!options.dryRun && !options.checkOnly && !options.client) throw new Error("trace_search_client_required");
  const report: IngestReport = {
    lines: 0, passages: 0, vectors: 0, overTokenLimit: 0, tokenCountMismatch: 0, refusedSecret: 0, refusedMetadata: 0, refusedInvalid: 0,
    refusedRegistered: 0, registeredForms: options.registered ? { companyId: options.registered.companyId, runs: options.registered.runs.size } : null,
    rules: { productSha256: PRODUCT_PATTERNS_SHA256, productSourcesSha256: MIRRORED_PRODUCT_SOURCES_SHA256,
      scannerSha256: SCANNER_PATTERNS_SHA256, secretToolCatalogSha256: options.secretTools.sha256 },
    droppedClientLines: 0, emptyLines: 0, invalid: {},
    puts: 0, logicalBytes: 0, textBytes: 0, putsBelowMinimum: 0, batchBytes: { min: 0, mean: 0, max: 0 }, perIndex: {},
    embedSeconds: 0, vectorsPerSecond: 0, putSeconds: { total: 0, min: 0, mean: 0, max: 0 },
    wallSeconds: 0, wallVectorsPerSecond: 0, dryRun: options.dryRun === true,
  };
  const startedAt = performance.now();
  const putTimes: number[] = [];
  const buffers = new Map<string, { items: Pending[]; bytes: number }>();
  const sizes: number[] = [];
  // Each (index, key) of this input, with a digest of what it would store. Two different passages under one key
  // would overwrite each other across a flush, so the second is refused; the same passage again is written once.
  const stored = new Map<string, string>();

  const flush = async (indexName: string) => {
    const buffer = buffers.get(indexName);
    if (!buffer || buffer.items.length === 0) return;
    buffers.delete(indexName);
    const started = performance.now();
    const embeddings = await options.embedder.embed(buffer.items.map(item => item.text));
    report.embedSeconds += (performance.now() - started) / 1000;
    const vectors: StoredVector[] = buffer.items.map((item, index) => ({
      key: item.key,
      data: { float32: Array.from(embeddings[index]!) },
      metadata: item.metadata,
    }));
    const putStarted = performance.now();
    if (!options.dryRun) {
      await options.client!.send(new PutVectorsCommand({ vectorBucketName: bucket, indexName, vectors }));
    }
    const putMs = options.dryRun ? 0 : performance.now() - putStarted;
    if (!options.dryRun) putTimes.push(putMs / 1000);
    report.puts += 1;
    report.logicalBytes += buffer.bytes;
    if (buffer.bytes < MIN_BILLED_PUT_BYTES) report.putsBelowMinimum += 1;
    sizes.push(buffer.bytes);
    options.onPut?.({ indexName, vectors, logicalBytes: buffer.bytes, sent: !options.dryRun, putMs: Math.round(putMs) });
  };

  const addPassage = async (passage: Passage) => {
    const indexName = traceIndexName(passage.company_id);
    const idHash = passageIdHash(passage);
    report.passages += 1;
    // Masked-only and strict: credentials are masked before the input arrives; a passage with a credential in any
    // stored field, or a stored field outside its shape, is never written.
    const built = storedRecord(passage, options.secretTools);
    if (!built.ok) {
      if (built.secret) report.refusedSecret += 1; else report.refusedMetadata += 1;
      options.onRefused?.({ idHash, reason: built.reason });
      return;
    }
    const { key, metadata } = built.record;
    const text = passage.text;
    if (options.registered) {
      // A secret value the product registered for any run of the company: masked by the product, so never stored here.
      const reason = registeredValueRefusal(options.registered, passage,
        [text, key, ...Object.values(metadata).filter((v): v is string => typeof v === "string")]);
      if (reason) {
        report.refusedRegistered += 1;
        options.onRefused?.({ idHash, reason });
        return;
      }
    }
    const tokens = await options.embedder.countTokens(text);
    if (typeof passage.tokens === "number" && passage.tokens !== tokens) {
      report.tokenCountMismatch += 1;
      options.onWarning?.({ idHash, reason: "token_count_mismatch", tokens });
    }
    if (tokens > EMBEDDING_MAX_TOKENS || !fitsTextField(text)) {
      report.overTokenLimit += 1;
      options.onRefused?.({ idHash, reason: tokens > EMBEDDING_MAX_TOKENS ? "over_token_limit" : "over_field_size", tokens });
      return;
    }
    const slot = JSON.stringify([indexName, key]);
    const digest = createHash("sha256").update(JSON.stringify([text, metadata])).digest("hex");
    const earlier = stored.get(slot);
    if (earlier !== undefined && earlier !== digest) {
      report.invalid.key_conflict = (report.invalid.key_conflict ?? 0) + 1;
      report.refusedInvalid += 1;
      options.onRefused?.({ idHash, reason: "invalid:key_conflict" });
      return;
    }
    stored.set(slot, digest);
    if (earlier !== undefined) {
      options.onWarning?.({ idHash, reason: "duplicate_identical" });
      return;
    }
    if (options.checkOnly) return;
    const item = { key, text, metadata };
    const buffer = buffers.get(indexName) ?? { items: [], bytes: 0 };
    buffers.set(indexName, buffer);
    buffer.items.push(item);
    buffer.bytes += logicalBytes(item);
    report.vectors += 1;
    report.textBytes += Buffer.byteLength(text);
    report.perIndex[indexName] = (report.perIndex[indexName] ?? 0) + 1;
    if (buffer.items.length >= LIMITS.vectorsPerPut || buffer.bytes >= target) await flush(indexName);
  };

  // A line that is not a valid passage is a refusal like any other: counted, named by a hash, and it fails the batch.
  const refuseInvalid = (line: string, reason: string) => {
    report.invalid[reason] = (report.invalid[reason] ?? 0) + 1;
    report.refusedInvalid += 1;
    options.onRefused?.({ idHash: lineHash(line), reason: `invalid:${reason}` });
  };

  for await (const line of lines) {
    report.lines += 1;
    const parsed = parsePassageLine(line);
    if (parsed.kind === "client") report.droppedClientLines += 1;
    else if (parsed.kind === "empty") report.emptyLines += 1;
    else if (parsed.kind === "invalid") refuseInvalid(line, parsed.reason);
    else {
      try { await addPassage(parsed.passage); }
      catch (error) {
        if (!(error instanceof Error) || !error.message.startsWith("trace_search_company_id_invalid")) throw error;
        refuseInvalid(line, "company_id");
      }
    }
  }
  for (const indexName of [...buffers.keys()]) await flush(indexName);
  if (sizes.length) {
    report.batchBytes = { min: Math.min(...sizes), mean: Math.round(sizes.reduce((a, b) => a + b, 0) / sizes.length), max: Math.max(...sizes) };
  }
  report.vectorsPerSecond = report.embedSeconds > 0 ? Math.round(report.vectors / report.embedSeconds * 10) / 10 : 0;
  if (putTimes.length) {
    const total = putTimes.reduce((a, b) => a + b, 0);
    const round = (value: number) => Math.round(value * 1000) / 1000;
    report.putSeconds = { total: round(total), min: round(Math.min(...putTimes)), mean: round(total / putTimes.length), max: round(Math.max(...putTimes)) };
  }
  report.wallSeconds = Math.round((performance.now() - startedAt) / 10) / 100;
  report.wallVectorsPerSecond = report.wallSeconds > 0 ? Math.round(report.vectors / report.wallSeconds * 10) / 10 : 0;
  return report;
}

/**
 * All or nothing for one input, and the ONLY way this package writes: check every line first
 * (parse, stored fields, credentials and secret tools, token count and field size, with refusal
 * notices), and only when none is refused, index the input. A refused
 * line therefore stops the whole input before any PutVectors of it. `open` is called once per
 * pass and must yield the same lines both times (the CLI spools stdin to a file for this).
 */
export async function ingestPassagesAllOrNothing(
  open: () => AsyncIterable<string> | Iterable<string>,
  options: IngestOptions,
): Promise<IngestReport> {
  // A write needs the verified export of the company's registered secret values (registered-values.ts): without it,
  // nothing is read or written.
  if (!options.dryRun && !options.checkOnly && !options.registered) throw new Error("trace_search_registered_forms_required");
  const secretTools = options.secretTools ?? await loadProductSecretToolCatalog();
  const check = await ingestPass(open(), { ...options, secretTools, checkOnly: true, onPut: undefined, onWarning: undefined });
  if (check.refusedSecret > 0 || check.refusedMetadata > 0 || check.refusedInvalid > 0 || check.overTokenLimit > 0
      || check.refusedRegistered > 0) {
    return { ...check, dryRun: options.dryRun === true, stoppedBeforeWrite: true };
  }
  return ingestPass(open(), { ...options, secretTools });
}

