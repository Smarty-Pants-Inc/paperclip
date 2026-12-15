import { COMMAND_SECRET_HINTS } from "@paperclipai/adapter-utils";
import { REDACTED_EVENT_VALUE, redactSensitiveText } from "../redaction.js";
import { redactRegisteredSecretValues } from "./run-secret-redaction.js";
import { protocolEnumValues } from "../vendor/paperclip-runner/index.js";

export const MIN_SECRET_OUTPUT_VALUE_LENGTH = 8;
/** The longest trailing run of non-space characters a delta holds back for the pattern masker (a name=value assignment or a
 * token). Longer runs (base64 blobs, long paths) are released at once. */
export const SHAPE_HOLD_MAX_CHARS = 512;
/** The longest line a sensitive start (a secret name's assignment, a token prefix) holds back to its end. */
export const SHAPE_LINE_HOLD_MAX_CHARS = 16 * 1024;
/** The maskers' hints (adapter-utils, shared with the server's masker), in lower case. */
const SECRET_HINTS: readonly string[] = COMMAND_SECRET_HINTS.map(hint => hint.toLowerCase());
/** The hints that begin a token ("sk-", "ghp_", "AKIA", "AIza"): the prefixes, and the four-letter cloud key prefixes. */
const TOKEN_HINTS = SECRET_HINTS.filter(hint => /[-_]$/.test(hint) || /^(?:akia|asia|aiza)$/.test(hint));
/** The hints that make a name sensitive ("api", "token", "secret", "private", ...). */
const NAME_HINTS = SECRET_HINTS.filter(hint => /^[a-z]+$/.test(hint) && !TOKEN_HINTS.includes(hint));
const escapeSource = (text: string) => text.replace(/[.*+?^\${}()|[\]\\-]/g, "\\$&");
/** A sensitive name's assignment or header: the name, an optional closing quote, then ":" or "=". */
const SENSITIVE_NAME_SOURCE = String.raw`[A-Za-z0-9_.-]*(?:${NAME_HINTS.map(escapeSource).join("|")})[A-Za-z0-9_.-]*\\?["']?\s*[:=]`;
const SENSITIVE_NAME_RE = new RegExp(SENSITIVE_NAME_SOURCE, "i");
/**
 * A sensitive assignment whose quoted value is cut off: no closing quote before the end. The maskers need the closing
 * quote (`password="abc`, `{"api_key": "abc`), so a stopped stream's last line has its value masked here.
 */
const UNTERMINATED_SENSITIVE_VALUE_RE = new RegExp(String.raw`(${SENSITIVE_NAME_SOURCE}\s*\\?["'])((?:(?!\\?["'])[^\r\n])+)$`, "i");
/** "Bearer" (one of the hints) and a credential still being written after it. */
const SENSITIVE_BEARER_RE = new RegExp(String.raw`(?<![A-Za-z0-9_-])${escapeSource(SECRET_HINTS.find(hint => hint === "bearer")!)}[ \t]+\S*$`, "i");
/**
 * A token at a word boundary that runs to the end of the text, so it may still grow: a lower-case prefix ("sk-",
 * "ghp_"), an upper-case cloud key prefix ("AKIA", "AIza"), or a JWT ("eyJ").
 */
const SENSITIVE_TOKEN_RE = new RegExp(String.raw`(?<![A-Za-z0-9_-])(?:${[
  ...TOKEN_HINTS.filter(hint => /[-_]$/.test(hint)).map(escapeSource),
  // "AKIA", "ASIA", "AIza": two upper-case letters, then either case.
  ...TOKEN_HINTS.filter(hint => !/[-_]$/.test(hint))
    .map(hint => hint.slice(0, 2).toUpperCase() + [...hint.slice(2)].map(letter => `[${letter}${letter.toUpperCase()}]`).join("")),
  "eyJ",
].join("|")})\S*$`);

/**
 * Where a not yet finished line starts to hold sensitive text that may still grow, and how far it runs: a sensitive
 * name's assignment (its value can run to the line's end), or a token or bearer credential still being written (no
 * space after it yet: it runs to the next whitespace).
 */
function sensitiveStart(line: string): { index: number; name: number; runsTo: "line" | "space" } | null {
  const name = SENSITIVE_NAME_RE.exec(line);
  const token = SENSITIVE_TOKEN_RE.exec(line) ?? SENSITIVE_BEARER_RE.exec(line);
  if (name && (!token || name.index <= token.index)) return { index: name.index, name: name[0].length, runsTo: "line" };
  return token ? { index: token.index, name: 0, runsTo: "space" } : null;
}

/**
 * A trailing run worth holding back one more delta: one that could still grow into what the pattern masker matches only
 * whole. An assignment or header (`=`, `:` or a quote), an identifier-like name (`_`, or an upper-case word such as
 * `PASSW`), or a hint's start or prefix (`AI`, `sk-`, `ghp_1`), also after leading punctuation (a backtick, a bracket).
 * Ordinary words are emitted at once.
 */
function holdsTrailingRun(run: string): boolean {
  if (/[=:"'_`]/.test(run) || /^[A-Z0-9]{3,}\s*$/.test(run)) return true;
  const word = run.replace(/^[^A-Za-z0-9]+/, "");
  const lower = word.trimEnd().toLowerCase();
  if (!lower) return false;
  const open = word === word.trimEnd();
  return [...SECRET_HINTS, "eyj"].some(hint => lower.startsWith(hint) || (open && hint.startsWith(lower)));
}
/** Emitted text kept per stream as context for rules that span a boundary ("Bearer <token>", a header line). */
const SHAPE_CONTEXT_CHARS = 256;
const MIN_RESUMED_SUFFIX_LENGTH = 4;

const PROTOCOL_KEY = /^(?:id|ids|ref|refs|schema|type|kind|status|state|outcome|phase|stream|channel|role|level|color|transport|operation|namespace|provider|model|biller|disposition|priority|mode|method)$|(?:Id|Ids|Ref|Refs|Type|Kind|State|Status|Code|Disposition|Revision|Version|Mode|Schema|Digest|Sha256|At)$|_(?:id|ids|type|kind|state|status|code)$/;

export function secretEnvironmentValues(env: unknown, secretKeys: Iterable<string>): string[] {
  if (!env || typeof env !== "object" || Array.isArray(env)) return [];
  const record = env as Record<string, unknown>;
  return [...new Set([...secretKeys].map(key => record[key]).filter((value): value is string => typeof value === "string" && value.length > 0))];
}

export function secretOutputForms(secrets: readonly string[]): string[] {
  const forms = new Set<string>();
  for (const value of secrets) {
    const lines = /[\r\n]/.test(value) ? value.split(/\r?\n|\r/).map(line => line.trim()).filter(line => !line.startsWith("-----")) : [];
    for (const form of [value, value.trim(), ...lines]) {
      if (form.trim().length < MIN_SECRET_OUTPUT_VALUE_LENGTH) continue;
      forms.add(form);
      forms.add(JSON.stringify(form).slice(1, -1));
    }
  }
  return [...forms].sort((a, b) => b.length - a.length);
}

function replaceValues(text: string, values: readonly string[]): string {
  return values.reduce((result, value) => result.split(value).join(REDACTED_EVENT_VALUE), text);
}

function resumedSuffixLength(text: string, candidates: readonly string[]): number {
  let longest = 0;
  for (const value of candidates) {
    for (let size = value.length - 1; size >= MIN_RESUMED_SUFFIX_LENGTH && size > longest; size--) {
      const suffix = value.slice(-size);
      if (text.startsWith(suffix)) { longest = size; break; }
      if (text.length >= MIN_RESUMED_SUFFIX_LENGTH && text.length > longest && suffix.startsWith(text)) { longest = text.length; break; }
    }
  }
  return longest;
}

/** Content-bearing references can repeat free text, so protected text is masked in them. */
const CONTENT_REF_KEY = /^(?:ref|refs)$|(?:Ref|Refs)$/;
/** A single identifier token, the shape of a discriminator value. */
const IDENTIFIER_TOKEN = /^[A-Za-z][A-Za-z0-9_]*$/;
/** Path segment for any array element. A symbol, so no object key (not even "[]") can equal it. */
export const ARRAY_ITEM: unique symbol = Symbol("array item");
export type ProtectedPathSegment = string | typeof ARRAY_ITEM;

/**
 * A trusted position where a value keeps its value. The caller passes these only for values whose
 * shape it knows (a structured result, a checkpoint, a typed event), as full paths from the
 * redacted value's root; ARRAY_ITEM stands for any array element. `anyShape` keeps any string;
 * otherwise only a single identifier token is kept.
 */
export type ProtectedExemption = { readonly path: readonly ProtectedPathSegment[]; readonly anyShape?: boolean };

/**
 * Positions in a structured run result that routing reads:
 * - `blocker.owner.name`, any shape, only when the result reports `blocked`: the blocker owner that
 *   finalization resolves to a member. A blocker in a result with another disposition does not route;
 * - `attentionRequests[].requestedCapability`: a legacy attention-request kind (result normalization).
 */
export function protectedResultExemptions(root: readonly ProtectedPathSegment[], result: unknown): ProtectedExemption[] {
  const blocked = (result as { reportedWorkDisposition?: unknown } | null)?.reportedWorkDisposition === "blocked";
  return [
    ...(blocked ? [{ path: [...root, "blocker", "owner", "name"], anyShape: true }] : []),
    { path: [...root, "attentionRequests", ARRAY_ITEM, "requestedCapability"] },
  ];
}

/**
 * Positions in a typed event's payload:
 * - `run.result.proposed`: the payload is a structured result;
 * - `provider.notice.recorded`: the notice `category` and its `details[].name`, which the native port compares.
 */
export function protectedEventExemptions(eventType: unknown, payloadRoot: readonly ProtectedPathSegment[], payload: unknown): ProtectedExemption[] {
  if (eventType === "run.result.proposed") return protectedResultExemptions(payloadRoot, payload);
  if (eventType === "provider.notice.recorded") {
    return [{ path: [...payloadRoot, "category"] }, { path: [...payloadRoot, "details", ARRAY_ITEM, "name"] }];
  }
  return [];
}

/** Positions in a native session checkpoint: its semantic result, and a governed wait's result and source event. */
export function protectedCheckpointExemptions(snapshot: unknown): ProtectedExemption[] {
  const checkpoint = snapshot as { semanticResult?: unknown;
    governedWait?: { result?: unknown; sourceEvent?: { eventType?: unknown; payload?: unknown } } } | null;
  const sourceEvent = checkpoint?.governedWait?.sourceEvent;
  return [
    ...protectedResultExemptions(["semanticResult"], checkpoint?.semanticResult),
    ...protectedResultExemptions(["governedWait", "result"], checkpoint?.governedWait?.result),
    ...protectedEventExemptions(sourceEvent?.eventType, ["governedWait", "sourceEvent", "payload"], sourceEvent?.payload),
  ];
}

function samePath(left: readonly ProtectedPathSegment[], right: readonly ProtectedPathSegment[]) {
  return left.length === right.length && left.every((part, index) => part === right[index]);
}

/**
 * Protected text is masked as whole values only: prose is never split into lines, so ordinary
 * lines are not masks. A form that is protocol vocabulary (a schema enum or const) is never a mask.
 */
export function protectedOutputForms(texts: readonly string[]): string[] {
  const forms = new Set<string>();
  for (const text of texts) {
    for (const form of [text, text.trim()]) {
      const trimmed = form.trim();
      if (trimmed.length < MIN_SECRET_OUTPUT_VALUE_LENGTH || protocolEnumValues.has(trimmed)) continue;
      forms.add(form);
      forms.add(JSON.stringify(form).slice(1, -1));
    }
  }
  return [...forms].sort((a, b) => b.length - a.length);
}

/**
 * Free text and content references only. Typed protocol fields keep their values, and so does any
 * string that is exactly protocol vocabulary (a schema enum or const, such as a blocker scope) or a
 * value at a trusted position the caller passed (see ProtectedExemption).
 */
function redactProtectedValues<T>(input: T, values: readonly string[], key: string | undefined,
  path: readonly ProtectedPathSegment[], exemptions: readonly ProtectedExemption[]): T {
  if (values.length === 0 || (key !== undefined && PROTOCOL_KEY.test(key) && !CONTENT_REF_KEY.test(key))) return input;
  if (typeof input === "string") {
    const kept = protocolEnumValues.has(input) || exemptions.some((exemption) => samePath(exemption.path, path)
      && (exemption.anyShape === true || IDENTIFIER_TOKEN.test(input)));
    return (kept ? input : replaceValues(input, values)) as T;
  }
  // An array element keeps its array's key and adds ARRAY_ITEM to the path.
  if (Array.isArray(input)) return input.map((entry) => redactProtectedValues(entry, values, key, [...path, ARRAY_ITEM], exemptions)) as T;
  if (!input || typeof input !== "object" || input instanceof Date) return input;
  return Object.fromEntries(Object.entries(input).map(([entryKey, entry]) =>
    [entryKey, redactProtectedValues(entry, values, entryKey, [...path, entryKey], exemptions)])) as T;
}

function redactOutputSecretValues<T>(input: T, values: readonly string[], key?: string): T {
  if (values.length === 0 || (key !== undefined && PROTOCOL_KEY.test(key))) return input;
  if (typeof input === "string") return replaceValues(input, values) as T;
  if (Array.isArray(input)) return input.map((entry) => redactOutputSecretValues(entry, values, key)) as T;
  if (!input || typeof input !== "object" || input instanceof Date) return input;
  return Object.fromEntries(Object.entries(input).map(([entryKey, entry]) =>
    [entryKey, redactOutputSecretValues(entry, values, entryKey)])) as T;
}

/** Keep private material in memory only; do not copy it into run snapshots. */
export function createAgentIdentityRedactor(privateKeyPem?: string, secrets: readonly string[] = [],
  options: { maskResumedSuffixes?: boolean } = {}) {
  const values = privateKeyPem ? [...new Set([
    privateKeyPem,
    privateKeyPem.trim(),
    JSON.stringify(privateKeyPem).slice(1, -1),
    ...privateKeyPem.split(/\r?\n/).filter(line => line && !line.startsWith("-----")),
  ])].sort((a, b) => b.length - a.length) : [];
  const secretSources: string[] = [];
  const secretValues: string[] = [];
  const protectedValues: string[] = [];
  const pending = new Map<string, string>();
  const seenStreams = new Set<string>();
  const maskedPending = new Map<string, number>();
  // Streams whose held text ends with the start of a known value: where that start is in the held text. The text
  // before it is a pattern-mask hold, released as text; only the known start follows the known-value rule.
  const knownPending = new Map<string, number>();
  // Streams whose sensitive text ran past the hold's bound: what is left of it (to the line's end or the next space)
  // is masked as it arrives, so the bound fails closed.
  const overflowing = new Map<string, "line" | "space">();
  const knownForms = () => [...values, ...secretValues, ...protectedValues].sort((a, b) => b.length - a.length);
  // Pattern masking of streamed output: the emitted text before this delta, for rules that span a boundary.
  const shapeContext = new Map<string, string>();
  const shapeMask = (stream: string, text: string): string => {
    const context = shapeContext.get(stream) ?? "";
    shapeContext.set(stream, (context + text).slice(-SHAPE_CONTEXT_CHARS));
    if (!text) return text;
    const joined = redactSensitiveText(context + text);
    const maskedContext = redactSensitiveText(context);
    if (joined.startsWith(maskedContext)) return joined.slice(maskedContext.length);
    // A match that began in the emitted context ("Bearer " then its token) replaced part of it: emit the joined text
    // from where it first differs. The marker then stands in for the new text; nothing of it is emitted unmasked.
    let common = 0;
    while (common < maskedContext.length && joined[common] === maskedContext[common]) common++;
    return joined.slice(common);
  };
  const deltaStreams = new Map<string, {
    scope: string; itemId?: string; payload: Record<string, unknown>; paths: string[];
  }>();
  const redactor = {
    values,
    secretSources,
    secretValues,
    protectedValues,
    addSecretValues(secrets: readonly string[]) {
      secretSources.splice(0, secretSources.length, ...new Set([...secretSources, ...secrets.filter(Boolean)]));
      secretValues.splice(0, secretValues.length, ...secretOutputForms(secretSources));
    },
    /**
     * Text the run received that readers of its task must not see. Memory only: never
     * `secretSources`, which run preparation persists. Masked in free text, output streams and
     * content references (`ref`, `*Ref`); typed protocol fields keep their values.
     */
    addProtectedValues(texts: readonly string[]) {
      const added = protectedOutputForms(texts).filter((form) => !protectedValues.includes(form));
      if (added.length === 0) return;
      protectedValues.push(...added);
      protectedValues.sort((a, b) => b.length - a.length);
    },
    /** `exemptions`: trusted positions in `value` (see ProtectedExemption); none unless the caller knows its shape. */
    redact<T>(value: T, key?: string, exemptions: readonly ProtectedExemption[] = []): T {
      return redactProtectedValues(
        redactOutputSecretValues(redactRegisteredSecretValues(value, values), secretValues, key), protectedValues, key, [], exemptions);
    },
    // Hold only a suffix that could begin a secret. Separate buffers prevent
    // interleaved stdout/stderr from defeating matching across output chunks.
    // `shapes`: also hold back a trailing run of non-space characters (a sensitive name, "=", a quote and a value, or a
    // token) until the next chunk or finish, then pattern-mask the emitted text with its context. Matching needs the
    // name and the value, or the whole token, in one text; a chunk boundary would otherwise split them.
    chunk(stream: string, chunk: string, shapes = false): string {
      let text = (pending.get(stream) ?? "") + chunk;
      const overflow = shapes ? overflowing.get(stream) : undefined;
      if (overflow) {
        // The rest of a sensitive run that passed the bound: masked (already marked) up to where it ends.
        const stop = overflow === "line" ? text.search(/[\r\n]/) : text.search(/\s/);
        if (stop === -1) return "";
        overflowing.delete(stream);
        text = text.slice(stop);
      }
      const candidates = [...values, ...secretValues, ...protectedValues].sort((a, b) => b.length - a.length);
      const resumes = options.maskResumedSuffixes === true && !seenStreams.has(stream);
      const resumed = Math.max(resumes ? resumedSuffixLength(text, candidates) : 0, maskedPending.get(stream) ?? 0);
      if (resumes && resumed === 0 && text.length > 0 && text.length < MIN_RESUMED_SUFFIX_LENGTH
        && candidates.some((value) => value.indexOf(text, 1) !== -1)) {
        pending.set(stream, text);
        return "";
      }
      const masked: Array<[number, number]> = resumed > 0 ? [[0, resumed]] : [];
      let end = text.length;
      for (let index = 0; index < text.length;) {
        let matched = 0;
        let partial = false;
        for (const value of candidates) {
          if (value.charCodeAt(0) !== text.charCodeAt(index)) continue;
          if (text.startsWith(value, index)) { matched = value.length; break; }
          if (text.length - index < value.length && value.startsWith(text.slice(index))) { partial = true; break; }
        }
        if (partial) { end = index; break; }
        if (matched) {
          masked.push([index, index + matched]);
          index += matched;
        } else index++;
      }
      const knownEnd = end;
      let overflowFrom: { index: number; runsTo: "line" | "space" } | undefined;
      if (shapes && !(end < Math.min(resumed, text.length))) {
        // Sensitive text (a secret name's assignment, a token) that may still grow is held from where it starts: an
        // assignment to the line's end, a token to the next space. The masker then sees the name and the whole value
        // however long it is (a key file's private_key line, a long JWT). Past the bound it fails closed: the text
        // before it is released and the rest is masked as it arrives.
        const lineStart = text.lastIndexOf("\n", end - 1) + 1;
        const sensitive = sensitiveStart(text.slice(lineStart, end));
        const run = /\S+\s*$/.exec(text.slice(0, end));
        let holdFrom = end;
        if (sensitive) {
          holdFrom = lineStart + sensitive.index;
          // Past the bound, the name is released and its value marked.
          if (end - holdFrom > SHAPE_LINE_HOLD_MAX_CHARS) overflowFrom = { index: holdFrom + sensitive.name, runsTo: sensitive.runsTo };
        }
        if (run && end - run.index <= SHAPE_HOLD_MAX_CHARS && holdsTrailingRun(run[0])) holdFrom = Math.min(holdFrom, run.index);
        // A hold never starts inside a known value (a name such as "AccountKey=" inside a registered connection
        // string, a protected text's last word): it starts at the value, so the value is held whole and masked whole.
        const outside = (index: number) => masked.find(([from, to]) => from < index && index < to)?.[0] ?? index;
        holdFrom = outside(holdFrom);
        if (overflowFrom) overflowFrom = { ...overflowFrom, index: outside(overflowFrom.index) };
        end = overflowFrom ? overflowFrom.index : holdFrom;
      }
      if (end < text.length && !overflowFrom) pending.set(stream, text.slice(end));
      else pending.delete(stream);
      if (knownEnd < text.length && !overflowFrom) knownPending.set(stream, knownEnd - end);
      else knownPending.delete(stream);
      if (end < Math.min(resumed, text.length)) maskedPending.set(stream, Math.min(resumed, text.length) - end);
      else maskedPending.delete(stream);
      if (resumes && end > resumed) seenStreams.add(stream);
      const merged: Array<[number, number]> = [];
      for (const [from, to] of masked.sort((left, right) => left[0] - right[0])) {
        const last = merged.at(-1);
        if (last && from < last[1]) last[1] = Math.max(last[1], to);
        else merged.push([from, to]);
      }
      let output = "";
      let cursor = 0;
      for (const [from, to] of merged) {
        if (from >= end) break;
        output += text.slice(cursor, from) + REDACTED_EVENT_VALUE;
        cursor = Math.min(to, end);
      }
      output += text.slice(cursor, end);
      if (!shapes) return output;
      if (!overflowFrom) return shapeMask(stream, output);
      overflowing.set(stream, overflowFrom.runsTo);
      maskedPending.delete(stream);
      const released = shapeMask(stream, output) + REDACTED_EVENT_VALUE;
      shapeContext.set(stream, (shapeContext.get(stream) ?? "") + REDACTED_EVENT_VALUE);
      return released;
    },
    // An interrupted partial secret must not be flushed as plaintext.
    finish(stream: string): string {
      const held = pending.get(stream);
      const heldMasked = maskedPending.has(stream);
      const knownAt = knownPending.get(stream);
      const shaped = shapeContext.has(stream);
      pending.delete(stream);
      maskedPending.delete(stream);
      knownPending.delete(stream);
      overflowing.delete(stream);
      if (held && heldMasked) return REDACTED_EVENT_VALUE;
      // A pattern-mask hold is ordinary text at the item's end: released, pattern-masked with its context. Known values
      // in it (a registered value as its last word) are masked first, and a value cut off after a sensitive name's
      // opening quote is masked. A known value's start at its end follows the known-value rule on its own.
      if (held && shaped && knownAt !== 0) {
        const text = knownAt === undefined ? held : held.slice(0, knownAt);
        const start = knownAt === undefined ? "" : held.slice(knownAt);
        const masked = replaceValues(text, knownForms()).replace(UNTERMINATED_SENSITIVE_VALUE_RE, (_whole, head: string) =>
          `${head}${REDACTED_EVENT_VALUE}`);
        const released = shapeMask(stream, masked) + (start.length < 8 ? start : REDACTED_EVENT_VALUE);
        shapeContext.delete(stream);
        return released;
      }
      shapeContext.delete(stream);
      // Ed25519 PEM/PKCS#8 values begin with fixed structural bytes. Preserve
      // ordinary endings such as a dash; longer interrupted fragments stay hidden.
      return held ? (held.length < 8 ? held : REDACTED_EVENT_VALUE) : "";
    },
    /** Delta payloads can repeat output under text and provider-specific fields. */
    delta<T>(stream: string, value: T, itemId?: string): T {
      const scope = stream;
      const paths: string[] = [];
      const payload = value as Record<string, unknown>;
      // Durable transports can share one envelope item ID across provider items.
      stream = JSON.stringify([stream, payload.itemId, payload.providerItemId, payload.channel, payload.stream]);
      const visit = (entry: unknown, path: string, field: string): unknown => {
        if (typeof entry === "string") {
          if (!/^(text|delta|output|patch)$/.test(field)) return redactor.redact(entry, field || undefined);
          const key = `${stream}:${path}`;
          const output = redactor.chunk(key, entry, true);
          if (pending.has(key)) paths.push(key);
          return output;
        }
        if (Array.isArray(entry)) return entry.map((child, index) => visit(child, `${path}.${index}`, field));
        if (entry && typeof entry === "object") return Object.fromEntries(
          Object.entries(entry).map(([key, child]) => [key, visit(child, `${path}.${key}`, key)]),
        );
        return entry;
      };
      const result = visit(value, "", "") as T;
      for (const previous of deltaStreams.get(stream)?.paths ?? []) {
        if (pending.has(previous) && !paths.includes(previous)) paths.push(previous);
      }
      if (paths.length) deltaStreams.set(stream, { scope, itemId, paths,
        payload: Object.fromEntries(["itemId", "providerItemId", "kind", "channel", "stream"]
          .filter(key => typeof payload[key] === "string").map(key => [key, redactor.redact(payload[key], key)])),
      });
      else deltaStreams.delete(stream);
      return result;
    },
    /** Settle output in the terminal event, preserving its source receipt identity. */
    settleDeltas(scope: string, payload: Record<string, unknown>, wholeTurn: boolean) {
      const tails: Array<{ itemId?: string; payload: Record<string, unknown> }> = [];
      for (const [stream, descriptor] of deltaStreams) {
        if (wholeTurn ? !descriptor.scope.startsWith(scope) : descriptor.scope !== scope) continue;
        if (!wholeTurn && payload.itemId && descriptor.payload.itemId && payload.itemId !== descriptor.payload.itemId) continue;
        const primary = descriptor.paths.find(path => path === `${stream}:.text`) ?? descriptor.paths[0];
        let text = "";
        for (const path of descriptor.paths) {
          const tail = redactor.finish(path);
          if (path === primary) text = tail;
        }
        deltaStreams.delete(stream);
        if (text) tails.push({ itemId: descriptor.itemId, payload: { ...descriptor.payload, text } });
      }
      return tails.length ? { ...payload, outputTails: [
        ...(Array.isArray(payload.outputTails) ? payload.outputTails : []), ...tails,
      ] } : payload;
    },
  };
  redactor.addSecretValues(secrets);
  return redactor;
}
