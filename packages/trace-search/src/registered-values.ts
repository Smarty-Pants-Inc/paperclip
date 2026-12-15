import { createHmac } from "node:crypto";

/**
 * The secret values the product registers for a run (heartbeat_runs.context_snapshot.paperclipSecretRedactions, and
 * the values the run's environment secrets resolved to, paperclipOutputSecretRedactions; both in
 * server/src/services/run-secret-redaction.ts) are masked in that run's events, logs and served search hits, but
 * have no credential shape, so the mirror cannot see them. The ingest refuses a passage that holds one, from a
 * file the operator exports on the host that holds the product's secrets: per run, over BOTH registries, the keyed digests
 * HMAC-SHA256(one-time key, UTF-8 bytes of form) of each registered value's redaction forms (the product's
 * redactionForms: the value, its secretOutputForms lines, each JSON-escaped up to twice), with each form's length in
 * JavaScript string units, and the same for every prefix and suffix of 8 or more units (the product masks a value cut
 * at a string's edge from 8 units). The one-time key arrives on a pipe, never on disk or argv; neither it nor any
 * digest is printed. Every run of the input must be listed (a run with no registered value with empty lists): a
 * passage of a run the file does not list is refused, so a missing export fails closed.
 *
 * File: {"format": "trace-search-registered-forms/v1", "company_id": "<uuid>",
 *        "runs": {"<run uuid>": {"forms": [{"length": n, "hmac": "<hex>"}], "prefixes": [...], "suffixes": [...]}}}
 */
export type RegisteredForms = {
  key: Buffer;
  runs: Map<string, { forms: Map<number, Set<string>>; prefixes: Map<number, Set<string>>; suffixes: Map<number, Set<string>> }>;
};

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const HEX64 = /^[0-9a-f]{64}$/;
const MIN_EDGE = 8;

function byLength(list: unknown, what: string): Map<number, Set<string>> {
  if (!Array.isArray(list)) throw new Error(`trace_search_registered_forms_invalid: ${what}`);
  const out = new Map<number, Set<string>>();
  for (const item of list) {
    const entry = item as { length?: unknown; hmac?: unknown };
    if (!Number.isInteger(entry?.length) || (entry.length as number) < 1 || typeof entry.hmac !== "string"
        || !HEX64.test(entry.hmac.toLowerCase())) throw new Error(`trace_search_registered_forms_invalid: ${what}`);
    const length = entry.length as number;
    if (!out.has(length)) out.set(length, new Set());
    out.get(length)!.add(entry.hmac.toLowerCase());
  }
  return out;
}

/** Parse the operator's export; the one-time key (hex, 32 bytes) comes separately, from a pipe. */
export function parseRegisteredForms(fileText: string, keyHex: string, companyId?: string): RegisteredForms {
  if (!/^[0-9a-fA-F]{64}$/.test(keyHex.trim())) throw new Error("trace_search_registered_key_invalid");
  const data = JSON.parse(fileText) as { format?: unknown; company_id?: unknown; runs?: unknown };
  if (data?.format !== "trace-search-registered-forms/v1" || typeof data.company_id !== "string" || !UUID.test(data.company_id)
      || (companyId && data.company_id !== companyId) || !data.runs || typeof data.runs !== "object" || Array.isArray(data.runs)) {
    throw new Error("trace_search_registered_forms_invalid: header");
  }
  const runs: RegisteredForms["runs"] = new Map();
  for (const [run, value] of Object.entries(data.runs as Record<string, unknown>)) {
    if (!UUID.test(run)) throw new Error("trace_search_registered_forms_invalid: run");
    const v = value as { forms?: unknown; prefixes?: unknown; suffixes?: unknown };
    runs.set(run, { forms: byLength(v?.forms, "forms"), prefixes: byLength(v?.prefixes ?? [], "prefixes"),
      suffixes: byLength(v?.suffixes ?? [], "suffixes") });
  }
  return { key: Buffer.from(keyHex.trim(), "hex"), runs };
}

/**
 * Why a passage may not be stored, by name only (never the text or a digest), or null. Checks every string field it
 * would store: a whole registered form anywhere (a sliding window per form length), and a form cut at an edge (a
 * suffix of a form at the start of the text after its "[seq …]" header line or of any other field, a prefix of a
 * form at the end).
 */
export function registeredValueRefusal(registered: RegisteredForms, runId: string, fields: readonly string[]): string | null {
  const run = registered.runs.get(runId);
  if (!run) return "registered_forms_missing_run";
  if (!run.forms.size && !run.prefixes.size && !run.suffixes.size) return null;
  const digest = (s: string) => createHmac("sha256", registered.key).update(s, "utf8").digest("hex");
  for (const field of fields) {
    for (const [length, set] of run.forms) {
      for (let at = 0; at + length <= field.length; at++) if (set.has(digest(field.slice(at, at + length)))) return "registered_secret_value";
    }
    const bodyStart = field.startsWith("[seq ") && field.includes("\n") ? field.indexOf("\n") + 1 : 0;
    for (const start of new Set([0, bodyStart])) {
      for (const [length, set] of run.suffixes) {
        if (length >= MIN_EDGE && start + length <= field.length && set.has(digest(field.slice(start, start + length)))) return "registered_secret_value_edge";
      }
    }
    for (const [length, set] of run.prefixes) {
      if (length >= MIN_EDGE && length <= field.length && set.has(digest(field.slice(field.length - length)))) return "registered_secret_value_edge";
    }
  }
  return null;
}
