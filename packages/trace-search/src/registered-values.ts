import { createHash, createHmac, timingSafeEqual } from "node:crypto";

/**
 * The secret values the product registered for the runs of a company (heartbeat_runs.context_snapshot's
 * paperclipSecretRedactions and paperclipOutputSecretRedactions, server/src/services/run-secret-redaction.ts) are
 * masked wherever the product shows a run, but they have no credential shape, so the credential check cannot see them.
 * The ingest refuses a passage that holds one, of ANY run of the company (a value registered on one run and quoted in
 * another run's trace too), from an export the operator makes on the host that holds the product's secrets
 * (server/scripts/trace-search-registered-export.ts).
 *
 * The export is authenticated, fresh and complete:
 * - It carries, under a one-time key that reaches both the exporter and the ingest on a pipe (never on disk or argv),
 *   only keyed digests: HMAC-SHA256(form key, UTF-8 form) of every product redaction form of every registered value
 *   (the product's redactionForms: the values and their secretOutputForms lines, each JSON-escaped up to twice), of
 *   every prefix and suffix of 8 or more characters (the product masks a value cut at a string's edge from 8), of each
 *   form's first 8 characters (with the form lengths, to find a whole form) and of every 8 characters of a form (to
 *   find a string that begins, or lies wholly, inside one). Digests under a one-time key that is never stored cannot be
 *   checked against a guess once the ingest exits.
 * - Its header names the company, the time it was made, the run count, the registries read, and the sha256 of its
 *   content; a MAC under a second key derived from the one-time key covers all of them. The ingest refuses an export
 *   whose MAC, company, content digest, registries or run count does not verify, or one made more than an hour ago.
 * - It lists EVERY run of the company. A passage of a run it does not list is refused, so an export that is missing a
 *   run, or made before the run existed, fails closed.
 *
 * File: {"header": {"format": "trace-search-registered-forms/v2", "company_id", "created_at", "run_count",
 *        "registries": [...], "content_sha256", "mac"}, "content": "<JSON text>"}; content: {"runs": [...],
 *        "start_grams": {"<hmac>": [lengths]}, "forms": {"<length>": [hmac]}, "prefixes": {...}, "suffixes": {...},
 *        "any_grams": [hmac]}. Lengths are JavaScript string lengths.
 * Bound named here: a string wholly inside a registered value is refused when its first and last 8 characters both
 * lie inside registered values, which may refuse more than the product would mask, never less.
 */
export const REGISTERED_FORMAT = "trace-search-registered-forms/v2";
export const REGISTRIES = ["paperclipSecretRedactions", "paperclipOutputSecretRedactions"] as const;
export const REGISTERED_MAX_AGE_MS = 60 * 60 * 1000;
const MIN = 8;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const HEX64 = /^[0-9a-f]{64}$/;

export type RegisteredExport = {
  companyId: string;
  formKey: Buffer;
  runs: Set<string>;
  startGrams: Map<string, number[]>;
  forms: Map<number, Set<string>>;
  prefixes: Map<number, Set<string>>;
  suffixes: Map<number, Set<string>>;
  anyGrams: Set<string>;
};

const derive = (oneTime: Buffer, purpose: string) => createHmac("sha256", oneTime).update(`${REGISTERED_FORMAT}:${purpose}`).digest();
const digest = (key: Buffer, s: string) => createHmac("sha256", key).update(s, "utf8").digest("hex");
const macInput = (h: { format: string; company_id: string; created_at: string; run_count: number; registries: readonly string[]; content_sha256: string }) =>
  [h.format, h.company_id, h.created_at, String(h.run_count), h.registries.join(","), h.content_sha256].join("\n");

function oneTimeKey(keyHex: string): Buffer {
  if (!/^[0-9a-fA-F]{64}$/.test(keyHex.trim())) throw new Error("trace_search_registered_key_invalid");
  return Buffer.from(keyHex.trim(), "hex");
}

/**
 * The exporter's side: an export of every run of the company and the product redaction forms of all their registered
 * values (the caller passes the product's forms; server/scripts/trace-search-registered-export.ts).
 */
export function buildRegisteredExport(input: { companyId: string; runIds: readonly string[]; forms: readonly string[];
  oneTimeKeyHex: string; now?: Date }): string {
  if (!UUID.test(input.companyId) || !input.runIds.every(r => UUID.test(r))) throw new Error("trace_search_registered_export_invalid");
  const key = oneTimeKey(input.oneTimeKeyHex);
  const formKey = derive(key, "forms");
  const startGrams: Record<string, Set<number>> = {}, forms: Record<string, Set<string>> = {};
  const prefixes: Record<string, Set<string>> = {}, suffixes: Record<string, Set<string>> = {};
  const anyGrams = new Set<string>();
  const add = (map: Record<string, Set<string>>, n: number, h: string) => (map[n] ??= new Set()).add(h);
  for (const form of new Set(input.forms)) {
    if (form.length < MIN) continue;
    add(forms, form.length, digest(formKey, form));
    (startGrams[digest(formKey, form.slice(0, MIN))] ??= new Set()).add(form.length);
    for (let i = 0; i + MIN <= form.length; i++) anyGrams.add(digest(formKey, form.slice(i, i + MIN)));
    for (let n = MIN; n < form.length; n++) {
      add(prefixes, n, digest(formKey, form.slice(0, n)));
      add(suffixes, n, digest(formKey, form.slice(-n)));
    }
  }
  const sorted = (map: Record<string, Set<string>>) => Object.fromEntries(Object.entries(map).map(([n, s]) => [n, [...s].sort()]));
  const content = JSON.stringify({ runs: [...new Set(input.runIds)].sort(),
    start_grams: Object.fromEntries(Object.entries(startGrams).map(([g, s]) => [g, [...s].sort((a, b) => a - b)])),
    forms: sorted(forms), prefixes: sorted(prefixes), suffixes: sorted(suffixes), any_grams: [...anyGrams].sort() });
  const header = { format: REGISTERED_FORMAT, company_id: input.companyId, created_at: (input.now ?? new Date()).toISOString(),
    run_count: new Set(input.runIds).size, registries: [...REGISTRIES], content_sha256: createHash("sha256").update(content).digest("hex") };
  return JSON.stringify({ header: { ...header, mac: digest(derive(key, "mac"), macInput(header)) }, content });
}

/**
 * The ingest's side: verify and load an export. Every failure throws an error whose message is a fixed code only
 * (never the file's or the key's content).
 */
export function parseRegisteredExport(fileText: string, keyHex: string, expect: { companyId: string; now?: Date; maxAgeMs?: number }): RegisteredExport {
  const fail = (code: string): never => { throw new Error(`trace_search_registered_forms_${code}`); };
  const key = oneTimeKey(keyHex);
  let file: { header?: Record<string, unknown>; content?: unknown };
  try { file = JSON.parse(fileText); } catch { return fail("unreadable"); }
  const h = file?.header;
  if (!h || typeof file.content !== "string" || h.format !== REGISTERED_FORMAT) return fail("format");
  if (typeof h.company_id !== "string" || h.company_id !== expect.companyId) return fail("company");
  if (typeof h.created_at !== "string" || typeof h.run_count !== "number" || !Array.isArray(h.registries)
      || typeof h.content_sha256 !== "string" || typeof h.mac !== "string" || !HEX64.test(h.mac)) return fail("format");
  const header = { format: REGISTERED_FORMAT, company_id: h.company_id, created_at: h.created_at, run_count: h.run_count,
    registries: h.registries as string[], content_sha256: h.content_sha256 };
  const want = Buffer.from(digest(derive(key, "mac"), macInput(header)), "hex");
  if (!timingSafeEqual(want, Buffer.from(h.mac, "hex"))) return fail("mac");
  if (createHash("sha256").update(file.content).digest("hex") !== h.content_sha256) return fail("content");
  if (REGISTRIES.some(r => !header.registries.includes(r))) return fail("registries");
  const made = Date.parse(header.created_at), now = (expect.now ?? new Date()).getTime();
  if (!Number.isFinite(made) || made > now + 5 * 60 * 1000 || now - made > (expect.maxAgeMs ?? REGISTERED_MAX_AGE_MS)) return fail("stale");
  let c: Record<string, unknown>;
  try { c = JSON.parse(file.content); } catch { return fail("content"); }
  const runs = c.runs;
  if (!Array.isArray(runs) || !runs.every(r => typeof r === "string" && UUID.test(r)) || new Set(runs).size !== header.run_count) return fail("runs");
  const lengths = (v: unknown) => {
    const out = new Map<number, Set<string>>();
    if (!v || typeof v !== "object") fail("content");
    for (const [n, list] of Object.entries(v as Record<string, unknown>)) {
      if (!/^[0-9]+$/.test(n) || Number(n) < MIN || !Array.isArray(list) || !list.every(x => typeof x === "string" && HEX64.test(x))) fail("content");
      out.set(Number(n), new Set(list as string[]));
    }
    return out;
  };
  const sg = c.start_grams;
  if (!sg || typeof sg !== "object" || !Array.isArray(c.any_grams) || !c.any_grams.every(x => typeof x === "string" && HEX64.test(x))) return fail("content");
  const startGrams = new Map<string, number[]>();
  for (const [g, ns] of Object.entries(sg as Record<string, unknown>)) {
    if (!HEX64.test(g) || !Array.isArray(ns) || !ns.every(n => Number.isInteger(n) && n >= MIN)) fail("content");
    startGrams.set(g, ns as number[]);
  }
  return { companyId: header.company_id, formKey: derive(key, "forms"), runs: new Set(runs as string[]), startGrams,
    forms: lengths(c.forms), prefixes: lengths(c.prefixes), suffixes: lengths(c.suffixes), anyGrams: new Set(c.any_grams as string[]) };
}

/**
 * Why a passage may not be stored, by name only (never the text or a digest), or null. Company-wide: a value
 * registered for ANY run of the company. Every string field is checked: a whole form anywhere, a form cut at the end,
 * a form cut at the start (of the field, and of its body after a "[seq …]" header line), and a field (or body) lying
 * wholly inside a form.
 */
export function registeredValueRefusal(reg: RegisteredExport, passage: { company_id: string; run_id: string }, fields: readonly string[]): string | null {
  if (passage.company_id !== reg.companyId) return "registered_forms_company_mismatch";
  if (!reg.runs.has(passage.run_id)) return "registered_forms_missing_run";
  if (!reg.forms.size) return null;
  const h = (s: string) => digest(reg.formKey, s);
  for (const field of fields) {
    for (let i = 0; i + MIN <= field.length; i++) {
      const lens = reg.startGrams.get(h(field.slice(i, i + MIN)));
      if (lens) for (const n of lens) if (i + n <= field.length && reg.forms.get(n)?.has(h(field.slice(i, i + n)))) return "registered_secret_value";
    }
    for (const [n, set] of reg.prefixes) if (n <= field.length && set.has(h(field.slice(field.length - n)))) return "registered_secret_value_edge";
    const starts = [0];
    if (field.startsWith("[seq ") && field.includes("\n")) starts.push(field.indexOf("\n") + 1);
    for (const s of starts) {
      for (const [n, set] of reg.suffixes) if (s + n <= field.length && set.has(h(field.slice(s, s + n)))) return "registered_secret_value_edge";
      const part = field.slice(s);
      if (part.length >= MIN && reg.anyGrams.has(h(part.slice(0, MIN))) && reg.anyGrams.has(h(part.slice(-MIN)))) return "registered_secret_value_inside";
    }
  }
  return null;
}
