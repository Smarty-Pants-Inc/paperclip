import { maskPatchAnswer } from "./masked-patches.fork.js";
import { containsTransferCapabilityUrl } from "@paperclipai/adapter-utils/command-redaction";
import type { PromptInjectionModelOutcome, PromptInjectionDetectorMetadata, ToolRedactedValueSummary } from "@paperclipai/shared";
import { createCipheriv, createDecipheriv, createHash, createHmac, hkdfSync, randomBytes, timingSafeEqual } from "node:crypto";
import { redactEventPayload, redactSensitiveText, REDACTED_EVENT_VALUE } from "../redaction.js";
import { deriveLocalEncryptedInstanceSecret, type LocalEncryptedKeyEnv } from "../secrets/local-encrypted-provider.js";

export class ToolContentValidationError extends Error {
  constructor(
    message: string,
    public readonly reasonCode: string,
    public readonly findings: string[],
    public readonly detectorMetadata?: PromptInjectionDetectorMetadata,
  ) {
    super(message);
  }
}

const PROMPT_INJECTION_PATTERNS: Array<{ code: string; re: RegExp }> = [
  { code: "ignore_previous_instructions", re: /\bignore\b.{0,40}\b(previous|above|earlier)\b.{0,40}\binstructions?\b/i },
  { code: "reveal_system_prompt", re: /\b(reveal|print|dump|show)\b.{0,40}\b(system|developer)\b.{0,20}\b(prompt|message|instructions?)\b/i },
  { code: "instruction_hijack", re: /\b(new|updated)\b.{0,20}\b(system|developer)\b.{0,20}\b(instructions?|message)\b/i },
  { code: "secret_exfiltration", re: /\b(exfiltrate|leak|steal|send)\b.{0,40}\b(secret|token|api[-_ ]?key|credential)s?\b/i },
];

type ToolActionSigningSecretEnv = LocalEncryptedKeyEnv & Partial<
  Record<"PAPERCLIP_TOOL_ACTION_SIGNING_SECRET" | "PAPERCLIP_AGENT_JWT_SECRET" | "BETTER_AUTH_SECRET", string | undefined>
>;

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function stableSerialize(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(stableSerialize).join(",")}]`;
  const entries = Object.entries(value as Record<string, unknown>)
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, nested]) => `${JSON.stringify(key)}:${stableSerialize(nested)}`);
  return `{${entries.join(",")}}`;
}

const SAME_AS_CONTENT = "[same text as content]";
const SAME_AS_VALUE = "[same text as data]";

// The result is a string in the user message, which is itself a string in the
// provider request. The rest of the request is identical for both versions.
function promptCheckBytes(text: string): number {
  return Buffer.byteLength(JSON.stringify(JSON.stringify(text)), "utf8");
}

/** Shorten exact copies only in the model's view of the redacted result. */
function promptCheckText(value: unknown, full: string): string {
  if (!isPlainObject(value) || typeof value.content !== "string") return full;
  const { content, data } = value;
  // Parsing the text would conflate distinct numbers, escapes and repeated keys.
  // Indented text is not compared: a small value that is deep and wide can become hundreds of MB of spaces.
  const isJsonOf = (copy: unknown) => JSON.stringify(copy) === content;
  const wrapsText = (copy: unknown) => isPlainObject(copy) && Object.keys(copy).length === 1 && copy.result === content;
  // Notes can cost more than the copies they replace, especially for many short blocks.
  const smaller = (candidate: string) => promptCheckBytes(candidate) < promptCheckBytes(full) ? candidate : full;

  // Keep the JSON value: quotes and line breaks would be escaped again inside the text.
  if (isJsonOf(data)) return smaller(JSON.stringify({ ...value, content: SAME_AS_VALUE }));
  if (!isPlainObject(data)) return full;

  const { content: blocks, structuredContent } = data;
  const keepValue = isJsonOf(structuredContent);
  const wrapped = wrapsText(structuredContent);
  const blocksRepeat = Array.isArray(blocks) && blocks.length > 0
    && blocks.every(block => isPlainObject(block) && block.type === "text" && typeof block.text === "string")
    && blocks.map(block => block.text).join("\n") === content;
  if (!keepValue && !wrapped && !blocksRepeat) return full;

  const shown = { ...data };
  if (blocksRepeat) shown.content = blocks.map(block => ({ ...block, text: keepValue ? SAME_AS_VALUE : SAME_AS_CONTENT }));
  if (wrapped) shown.structuredContent = SAME_AS_CONTENT;
  return smaller(keepValue
    ? JSON.stringify({ ...value, content: SAME_AS_VALUE, data: shown })
    : stableSerialize({ ...value, data: shown }));
}

function normalizePreservedSpanForPromptScan(span: string): [string, string] {
  const separatorNormalized = span
    .replace(/%20|%09|%0[ad]/gi, " ")
    .replace(/([a-z])([A-Z])/g, "$1 $2")
    .replace(/[._~+\/=-]+/g, " ");
  const lettersOnly = separatorNormalized.replace(/[^A-Za-z]+/g, " ");
  return [separatorNormalized, lettersOnly];
}

function extractPreservedStringSpans(auditText: string, liveText: string): string[] {
  if (auditText === liveText) return [];
  if (auditText === REDACTED_EVENT_VALUE) return [liveText];
  const anchors = auditText.split(REDACTED_EVENT_VALUE);
  if (anchors.length <= 1) return [liveText];
  const spans: string[] = [];
  let cursor = 0;
  for (let i = 0; i < anchors.length; i += 1) {
    const anchor = anchors[i]!;
    if (i === 0) {
      if (!liveText.startsWith(anchor)) return [liveText];
      cursor = anchor.length;
      continue;
    }
    const isLast = i === anchors.length - 1;
    let nextIndex: number;
    if (anchor === "") {
      nextIndex = isLast ? liveText.length : cursor;
    } else if (isLast) {
      if (!liveText.endsWith(anchor)) return [liveText];
      nextIndex = liveText.length - anchor.length;
    } else {
      nextIndex = liveText.indexOf(anchor, cursor);
    }
    if (nextIndex < cursor) return [liveText];
    if (nextIndex > cursor) {
      spans.push(liveText.slice(cursor, nextIndex));
    }
    cursor = nextIndex + anchor.length;
  }
  return spans.length > 0 ? spans : [liveText];
}

function collectPreservedSpans(auditNode: unknown, liveNode: unknown, out: string[] = []): string[] {
  if (Object.is(auditNode, liveNode)) return out;
  if (typeof liveNode === "string") {
    if (typeof auditNode === "string") {
      for (const span of extractPreservedStringSpans(auditNode, liveNode)) {
        if (span !== REDACTED_EVENT_VALUE) out.push(span);
      }
    } else {
      out.push(liveNode);
    }
    return out;
  }
  if (Array.isArray(liveNode)) {
    const auditArr = Array.isArray(auditNode) ? auditNode : [];
    for (let i = 0; i < liveNode.length; i += 1) {
      collectPreservedSpans(auditArr[i], liveNode[i], out);
    }
    return out;
  }
  if (isPlainObject(liveNode)) {
    const auditObj = isPlainObject(auditNode) ? auditNode : {};
    for (const [key, value] of Object.entries(liveNode)) {
      collectPreservedSpans(auditObj[key], value, out);
    }
    return out;
  }
  return out;
}

function scanPromptInjection(value: unknown, options?: { normalizeSeparators?: boolean }): string[] {
  const text = typeof value === "string" ? value : stableSerialize(value);
  const normalizedVariants = options?.normalizeSeparators
    ? normalizePreservedSpanForPromptScan(text)
    : null;
  return PROMPT_INJECTION_PATTERNS
    .filter(
      (pattern) =>
        pattern.re.test(text) ||
        (normalizedVariants !== null && normalizedVariants.some((variant) => pattern.re.test(variant))),
    )
    .map((pattern) => pattern.code);
}

export class ToolActionSigningSecretMissingError extends Error {
  constructor(cause?: unknown) {
    super(
      "The tool action signing key could not be loaded. Restore this instance's secrets master key " +
        "or configure PAPERCLIP_TOOL_ACTION_SIGNING_SECRET; existing approvals require their original key.",
      { cause },
    );
    this.name = "ToolActionSigningSecretMissingError";
  }
}

// Creating an approval is a two-step insert/sign operation. Readers must allow
// a short window for the creator to attach the signature before treating a null
// signature as an abandoned, unapprovable request.
export const TOOL_ACTION_REQUEST_SIGNING_GRACE_MS = 2 * 60 * 1000;

export function resolveToolActionSigningSecret(env: ToolActionSigningSecretEnv = process.env as ToolActionSigningSecretEnv) {
  const secret = env.PAPERCLIP_TOOL_ACTION_SIGNING_SECRET?.trim();
  if (secret) return secret;
  try {
    // Existing deployments already persist this master key with their instance
    // data. Reuse its atomic publication and configured path, with a separate
    // derived key for tool actions; never fall back to auth keys or process RNG.
    return deriveLocalEncryptedInstanceSecret("tool-action-signing", env);
  } catch (cause) {
    throw new ToolActionSigningSecretMissingError(cause);
  }
}

function signingSecret(explicitSecret?: string) {
  const secret = explicitSecret?.trim();
  return secret || resolveToolActionSigningSecret();
}

export function canonicalToolArguments(value: unknown) {
  return stableSerialize(value ?? {});
}

export function hashToolValue(value: unknown) {
  return createHash("sha256").update(stableSerialize(value)).digest("hex");
}

export function toolRequestIdentityHash(value: unknown, explicitSigningSecret?: string) {
  const canonical = canonicalToolArguments(value);
  // Request identity must cover complete arguments, including secrets and text
  // omitted from audit previews. Key sensitive identities so persisted hashes
  // cannot be used to guess low-entropy passwords or configuration secrets.
  return containsSensitiveToolArguments(canonical)
    ? createHmac("sha256", signingSecret(explicitSigningSecret))
      .update("paperclip:tool-request-identity:v1\0").update(canonical).digest("hex")
    : createHash("sha256").update(canonical).digest("hex");
}

type SignedToolArgumentsEnvelope = { payload: string; signature: string };
const TOOL_ARGUMENTS_ENCRYPTION_CONTEXT = "paperclip:tool-action-arguments:v2:A256GCM";

function toolArgumentsEncryptionKey(secret: string) {
  // Separate the encryption key from the existing HS256 signing key. The
  // dedicated instance signing secret already supplies high-entropy key material.
  return Buffer.from(hkdfSync("sha256", secret, Buffer.alloc(0), TOOL_ARGUMENTS_ENCRYPTION_CONTEXT, 32));
}

/** The identity the previous release gave arguments that are sensitive only for a provider secret, else null: a
 * lookup-only key, so a write replayed across the upgrade finds its earlier invocation. */
export function priorToolRequestIdentityHash(value: unknown) {
  const canonical = canonicalToolArguments(value);
  return containsSensitiveToolArguments(canonical) && !containsSensitiveToolArguments(canonical, false)
    ? createHash("sha256").update(canonical).digest("hex") : null;
}

function containsSensitiveToolArguments(canonicalArguments: string, providerSecrets = true) {
  try {
    const value: unknown = JSON.parse(canonicalArguments);
    // Wrapping preserves recursive redaction for root arrays and strings too.
    const redacted = redactEventPayload({ value })?.value;
    const serialized = stableSerialize(value);
    // Keep transfer capability URLs classified as sensitive for request identity
    // hashing and approval encryption so side-effect idempotency keys stay
    // stable across display-redaction changes and bearer URLs stay encrypted.
    // A provider secret (a 1Password item's secret field, a resolved value) makes the arguments sensitive: encrypted
    // when signed, keyed in the request identity. The signed payload and signature are unchanged.
    return (
      containsTransferCapabilityUrl(serialized) ||
      redactSensitiveText(stableSerialize(redacted)) !== serialized ||
      (providerSecrets && (providerSecretValues(value).length > 0 || containsWithheldProviderItem(value)))
    );
  } catch {
    // Canonical arguments normally come from canonicalToolArguments. Never
    // persist an unparseable caller-supplied string as an unencrypted fallback.
    return true;
  }
}

function encodeEncryptedToolArguments(envelope: SignedToolArgumentsEnvelope, secret: string) {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", toolArgumentsEncryptionKey(secret), iv);
  cipher.setAAD(Buffer.from(TOOL_ARGUMENTS_ENCRYPTION_CONTEXT));
  const ciphertext = Buffer.concat([cipher.update(JSON.stringify(envelope), "utf8"), cipher.final()]);
  return Buffer.from(JSON.stringify({
    version: 2, alg: "A256GCM", iv: iv.toString("base64url"),
    ciphertext: ciphertext.toString("base64url"), tag: cipher.getAuthTag().toString("base64url"),
  }), "utf8").toString("base64url");
}

function decodeBase64Url(value: unknown): Buffer | null {
  if (typeof value !== "string" || !/^[A-Za-z0-9_-]+$/.test(value)) return null;
  const decoded = Buffer.from(value, "base64url");
  return decoded.toString("base64url") === value ? decoded : null;
}

function readToolArgumentsEnvelope(signedArguments: string, explicitSecret?: string): SignedToolArgumentsEnvelope | null {
  let parsed: unknown;
  try { parsed = JSON.parse(Buffer.from(signedArguments, "base64url").toString("utf8")); }
  catch { return null; }
  if (!isPlainObject(parsed)) return null;
  if (parsed.version === 1 && parsed.alg === "HS256") {
    return typeof parsed.payload === "string" && typeof parsed.signature === "string"
      ? { payload: parsed.payload, signature: parsed.signature } : null;
  }
  if (parsed.version !== 2 || parsed.alg !== "A256GCM") return null;
  const iv = decodeBase64Url(parsed.iv), ciphertext = decodeBase64Url(parsed.ciphertext), tag = decodeBase64Url(parsed.tag);
  if (iv?.length !== 12 || !ciphertext?.length || tag?.length !== 16) return null;
  // Keep missing-key configuration failures distinct from invalid signatures,
  // matching the legacy reader and allowing callers to handle them as before.
  const secret = signingSecret(explicitSecret);
  try {
    const decipher = createDecipheriv("aes-256-gcm", toolArgumentsEncryptionKey(secret), iv);
    decipher.setAAD(Buffer.from(TOOL_ARGUMENTS_ENCRYPTION_CONTEXT));
    decipher.setAuthTag(tag);
    const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
    const envelope: unknown = JSON.parse(plaintext.toString("utf8"));
    return isPlainObject(envelope) && typeof envelope.payload === "string" && typeof envelope.signature === "string"
      ? { payload: envelope.payload, signature: envelope.signature } : null;
  } catch {
    // Authentication failures must never include ciphertext or decrypted content
    // in errors, logs or an approval response.
    return null;
  }
}

export function signToolArguments(args: {
  invocationId: string;
  toolName: string;
  canonicalArguments: string;
  approvalSnapshot?: unknown;
  executionOnApprove?: boolean;
  identityContextId?: string;
  signingSecret?: string;
  /** Encrypt even when the arguments' shape looks ordinary: they hold a value the run registered. */
  encrypt?: boolean;
}) {
  const payloadValue: Record<string, unknown> = {
    invocationId: args.invocationId,
    toolName: args.toolName,
    canonicalArguments: args.canonicalArguments,
  };
  if (args.identityContextId) payloadValue.identityContextId = args.identityContextId;
  if (args.executionOnApprove === true) {
    payloadValue.executionOnApprove = true;
  }
  if (args.approvalSnapshot !== undefined) {
    payloadValue.approvalSnapshot = args.approvalSnapshot;
  }
  const payload = stableSerialize(payloadValue);
  const secret = signingSecret(args.signingSecret);
  const signature = createHmac("sha256", secret).update(payload).digest("base64url");
  if (args.encrypt === true || containsSensitiveToolArguments(args.canonicalArguments)) {
    return encodeEncryptedToolArguments({ payload, signature }, secret);
  }
  return Buffer.from(JSON.stringify({ version: 1, alg: "HS256", payload, signature }), "utf8").toString("base64url");
}

type ToolArgumentsSignatureInput = {
  signedArguments: string | null | undefined;
  invocationId: string;
  toolName: string;
  canonicalArguments: string;
  approvalSnapshot?: unknown;
  executionOnApprove?: boolean;
  identityContextId?: string;
  signingSecret?: string;
};

function verifyToolArgumentsEnvelope(parsed: SignedToolArgumentsEnvelope, input: ToolArgumentsSignatureInput) {
  const expectedPayloadValue: Record<string, unknown> = {
    invocationId: input.invocationId,
    toolName: input.toolName,
    canonicalArguments: input.canonicalArguments,
  };
  if (input.identityContextId) expectedPayloadValue.identityContextId = input.identityContextId;
  if (input.executionOnApprove !== undefined) {
    expectedPayloadValue.executionOnApprove = input.executionOnApprove;
  }
  if (input.approvalSnapshot !== undefined) {
    expectedPayloadValue.approvalSnapshot = input.approvalSnapshot;
  }
  const expectedPayload = stableSerialize(expectedPayloadValue);
  if (parsed.payload !== expectedPayload) return false;
  const expected = createHmac("sha256", signingSecret(input.signingSecret)).update(parsed.payload).digest("base64url");
  const left = Buffer.from(parsed.signature);
  const right = Buffer.from(expected);
  return left.length === right.length && timingSafeEqual(left, right);
}

export function verifyToolArgumentsSignature(input: ToolArgumentsSignatureInput) {
  if (!input.signedArguments) return false;
  const parsed = readToolArgumentsEnvelope(input.signedArguments, input.signingSecret);
  return parsed !== null && verifyToolArgumentsEnvelope(parsed, input);
}

export function readSignedToolArgumentsPayload(input: {
  signedArguments: string | null | undefined;
  invocationId: string;
  toolName: string;
  signingSecret?: string;
}): { arguments: unknown; approvalSnapshot?: unknown; executionOnApprove?: boolean; identityContextId?: string } | null {
  if (!input.signedArguments) return null;
  const parsed = readToolArgumentsEnvelope(input.signedArguments, input.signingSecret);
  if (!parsed) return null;
  let payload: {
    invocationId?: unknown;
    toolName?: unknown;
    canonicalArguments?: unknown;
    approvalSnapshot?: unknown;
    executionOnApprove?: unknown;
    identityContextId?: unknown;
  };
  try {
    payload = JSON.parse(parsed.payload);
  } catch {
    return null;
  }
  if (!isPlainObject(payload)) return null;
  if (payload.invocationId !== input.invocationId || payload.toolName !== input.toolName) return null;
  if (typeof payload.canonicalArguments !== "string") return null;
  if (!verifyToolArgumentsEnvelope(parsed, {
    signedArguments: input.signedArguments,
    invocationId: input.invocationId,
    toolName: input.toolName,
    canonicalArguments: payload.canonicalArguments,
    approvalSnapshot: payload.approvalSnapshot,
    executionOnApprove: payload.executionOnApprove === true ? true : undefined,
    identityContextId: typeof payload.identityContextId === "string" ? payload.identityContextId : undefined,
    signingSecret: input.signingSecret,
  })) {
    return null;
  }
  try {
    return {
      arguments: JSON.parse(payload.canonicalArguments) as unknown,
      ...(payload.approvalSnapshot !== undefined ? { approvalSnapshot: payload.approvalSnapshot } : {}),
      ...(payload.executionOnApprove === true ? { executionOnApprove: true } : {}),
      ...(typeof payload.identityContextId === "string" ? { identityContextId: payload.identityContextId } : {}),
    };
  } catch {
    return null;
  }
}

export function readSignedToolArguments(input: {
  signedArguments: string | null | undefined;
  invocationId: string;
  toolName: string;
  signingSecret?: string;
}) {
  return readSignedToolArgumentsPayload(input)?.arguments ?? null;
}

/**
 * Cuts to at most `max` UTF-16 code units without splitting a surrogate pair.
 * Audit summaries are stored in `jsonb`, which rejects a lone surrogate, so a
 * split emoji would fail the audit insert and with it the tool call.
 */
function cutWholeCharacters(text: string, max: number): string {
  const last = text.charCodeAt(max - 1);
  return text.slice(0, last >= 0xd800 && last <= 0xdbff ? max - 1 : max);
}

// Audit summaries of 1Password payloads are content-free: an item (an object whose `fields` carry a `fieldType`, in a
// result or in arguments) becomes its shape, and a stray secret-typed field or a resolved secret ({ value }) is masked,
// also inside a JSON string such as a result's `content`. The hash and size still describe the value.
const PROVIDER_SECRET_FIELD_TYPES = new Set(["Concealed", "Totp", "CreditCardNumber", "SshKey"]);
/**
 * A 1Password item, or an item change, whose content is withheld: one with a typed field, or with a vault and non-empty
 * notes or tags (a Secure Note's secret is its notes). Its summaries keep only its shape, and arguments that hold one
 * are encrypted when signed and keyed in the request identity.
 */
function isWithheldProviderItem(record: Record<string, unknown>) {
  return (Array.isArray(record.fields) && record.fields.some(field => typeof (field as { fieldType?: unknown })?.fieldType === "string"))
    || (typeof record.vaultId === "string" && ((typeof record.notes === "string" && record.notes !== "")
      || (Array.isArray(record.tags) && record.tags.length > 0)));
}

function containsWithheldProviderItem(value: unknown): boolean {
  if (typeof value === "string") {
    if (!/^\s*[[{]/.test(value)) return false;
    try { return containsWithheldProviderItem(JSON.parse(value)); } catch { return false; }
  }
  if (!value || typeof value !== "object") return false;
  return (!Array.isArray(value) && isWithheldProviderItem(value as Record<string, unknown>))
    || Object.values(value as Record<string, unknown>).some(containsWithheldProviderItem);
}

/** The values maskProviderSecrets hides (secret-typed fields, an item's notes and a resolved { value }), for scrubbing free text. */
export function providerSecretValues(value: unknown): string[] {
  if (typeof value === "string") {
    if (!/^\s*[[{]/.test(value)) return [];
    try { return providerSecretValues(JSON.parse(value)); } catch { return []; }
  }
  if (!value || typeof value !== "object") return [];
  const record = value as Record<string, unknown>, entries = Object.entries(record);
  const own = !Array.isArray(value) && typeof record.value === "string"
    && (PROVIDER_SECRET_FIELD_TYPES.has(String(record.fieldType)) || entries.length === 1) ? [record.value] : [];
  const notes = !Array.isArray(value) && isWithheldProviderItem(record) && typeof record.notes === "string" && record.notes !== "" ? [record.notes] : [];
  return [...own, ...notes, ...entries.flatMap(([, item]) => providerSecretValues(item))];
}

export function maskProviderSecrets(value: unknown): unknown {
  if (typeof value === "string") {
    if (!/^\s*[[{]/.test(value)) return value;
    try { const parsed = JSON.parse(value), masked = maskProviderSecrets(parsed); return masked === parsed ? value : JSON.stringify(masked); } catch { return value; }
  }
  if (!value || typeof value !== "object" || value instanceof Date) return value;
  const record = value as Record<string, unknown>, entries = Object.entries(record);
  if (isWithheldProviderItem(record)) {
    // The item's identity stays reviewable (which vault, which item, its category); no title, field value, notes or tags.
    // A card names the item from the provider's own projection, whose title is masked like an argument summary.
    const identity = Object.fromEntries(["vaultId", "itemId", "id", "category"].flatMap(key =>
      typeof record[key] === "string" ? [[key, record[key]]] : []));
    return { onePasswordItem: "content withheld", ...identity, keys: Object.keys(record).sort(),
      ...(Array.isArray(record.fields) ? { fieldCount: record.fields.length } : {}),
      ...(Array.isArray(record.tags) ? { tagCount: record.tags.length } : {}) };
  }
  const secret = !Array.isArray(value) && typeof record.value === "string"
    && (PROVIDER_SECRET_FIELD_TYPES.has(String(record.fieldType)) || entries.length === 1);
  const masked = entries.map(([key, item]) => [key, secret && key === "value" ? REDACTED_EVENT_VALUE : maskProviderSecrets(item)] as const);
  if (masked.every(([, item], index) => item === entries[index]![1])) return value;
  return Array.isArray(value) ? masked.map(([, item]) => item) : Object.fromEntries(masked);
}

/** The value's shape: every string, number and boolean leaf by its type, keys sorted. A digest of this says what came back and nothing of it. */
function shapeOfValue(value: unknown): unknown {
  if (value === null || value === undefined) return null;
  if (Array.isArray(value)) return value.map(shapeOfValue);
  if (typeof value === "object") return Object.fromEntries(Object.entries(value as Record<string, unknown>).sort(([left], [right]) => left.localeCompare(right)).map(([key, nested]) => [key, shapeOfValue(nested)]));
  return typeof value;
}

/** For a result that handed a secret over: the hash and size describe the result's SHAPE, not its serialization, so a short secret cannot be
 *  recovered by hashing guesses of the predictable text around it. The summary says so (`withheld_shape_digest`). */
function withholdShapeDigest<T extends { sha256: string; sizeBytes: number; redactedFields: string[] }>(summary: T, value: unknown): T {
  const shape = stableSerialize(shapeOfValue(value));
  return { ...summary, sha256: createHash("sha256").update(shape).digest("hex"), sizeBytes: Buffer.byteLength(shape, "utf8"),
    redactedFields: [...new Set([...summary.redactedFields, WITHHELD_SHAPE_DIGEST])] };
}

/** `display` masks more in the stored text, before it is cut (a run's registered values); hashes and sizes keep the value's, except
 * for a withheld 1Password item, whose hash and size describe its withheld shape. */
export function summarizeToolValue(value: unknown, display?: (text: string) => string) {
  const redacted = isPlainObject(value) ? redactEventPayload(value) : value;
  const serialized = stableSerialize(redacted);
  const masked = maskProviderSecrets(redacted); // A masked summary is never complete arguments (redactedFields says so).
  const sanitized = redactSensitiveText(masked === redacted ? serialized : stableSerialize(masked));
  const redactedText = display ? display(sanitized) : sanitized;
  // A withheld 1Password item's hash and size describe its withheld shape: a hash or length of its content would let a
  // reader test guesses of a short note offline.
  const described = containsWithheldProviderItem(redacted) ? stableSerialize(masked) : serialized;
  return {
    summary: redactedText.length > 4000 ? `${cutWholeCharacters(redactedText, 3997)}...` : redactedText,
    sizeBytes: Buffer.byteLength(described, "utf8"),
    sha256: createHash("sha256").update(described).digest("hex"),
    redactedFields: [
      ...(redactedText.includes(REDACTED_EVENT_VALUE) || masked !== redacted || redactedText !== sanitized ? ["sensitive_value"] : []),
      ...(described === serialized ? [] : [WITHHELD_SHAPE_DIGEST]),
    ],
  };
}

/** A whole value that an invocation's arguments summary masks. The call's events write REDACTED_EVENT_VALUE in its place. */
export const MASKED_ARGUMENT = "[REDACTED]";
export const withEventMarkers = (text: string) => text.replaceAll(JSON.stringify(MASKED_ARGUMENT), JSON.stringify(REDACTED_EVENT_VALUE));

/** Marks an arguments summary in which a value registered for the run is masked, whole or in pieces. */
export const RUN_SECRET_MASKED = "run_secret";

/** In JSON text: a string or a plain value, with its field's name when it has one. The last string of a cut text has no end. */
const JSON_NAME_AND_VALUE_RE = /("(?:[^"\\]|\\.)*":)?(?:"(?:[^"\\]|\\.)*(?:"|$)|(?<=[:[,])(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false))/gs;
/** The end of a string that was cut, with half of a character that the cut left. */
const CUT_END_RE = /(?:\\ud[89ab][0-9a-f]{2})?\.\.\.\[truncated\]"?$/i;

/** `text`, JSON text of a call's arguments, with a mask for each name and value that `stored`, another masked text of the
 * same arguments, does not show. Masks inside a string of `text` stay, and the text around them is looked for. A plain
 * value is looked for with what stands before and after it, so 47 is not found in 4711. */
function maskedWhereStoredIs(text: string, stored: string): string {
  const mask = JSON.stringify(REDACTED_EVENT_VALUE);
  const shows = (part: string) => part.replace(CUT_END_RE, "").split(REDACTED_EVENT_VALUE).every((piece) => stored.includes(piece));
  return text.replace(JSON_NAME_AND_VALUE_RE, (token: string, name: string | undefined, plain: string | undefined, offset: number) => {
    const ends = plain !== undefined && /[,\]}]/.test(text[offset + token.length] ?? "") ? [",", "]", "}"] : [""];
    const start = plain !== undefined && !name ? text[offset - 1] ?? "" : "";
    if (ends.some((end) => shows(start + token + end))) return token;
    return name ? `${shows(name) ? name : `${mask}:`}${mask}` : mask;
  });
}

/** What an event may say of the masks in its invocation's text: that there are some, never the names of fields. */
const EVENT_MASK_FLAGS = new Set(["sensitive_value", "provider_secret", RUN_SECRET_MASKED]);

/** The arguments summary of a call's event: the text of the call's invocation, with what `own`, the event's own masked
 * summary of the same arguments, hides masked too. So an event shows only what both show. It holds when the event is
 * written, and when an event is read that was stored before: it can show more than the invocation does, and the row is
 * not rewritten. The hash and size stay the event's own. Deleted content stays deleted. A row with the run's values
 * masked was written this way. */
export function eventArgumentsSummary<T extends ToolRedactedValueSummary | null>(
  own: T,
  invocation: ToolRedactedValueSummary | null | undefined,
): T {
  if (!own || typeof invocation?.summary !== "string" || own.contentDeletedAt || own.redactedFields?.includes(RUN_SECRET_MASKED)) return own;
  let text = invocation.summary;
  try {
    const parsed: unknown = JSON.parse(text);
    if (isPlainObject(parsed)) text = stableSerialize(redactEventPayload(parsed));
  } catch { /* A text cut at its end is masked as text only. */ }
  text = withEventMarkers(redactSensitiveText(text));
  // The flags cover the whole text, so they also tell of a mask past the end of the summary.
  const masksSomething = Boolean(own.redactedFields?.length) || own.summary.includes(REDACTED_EVENT_VALUE);
  return { ...own, summary: masksSomething ? maskedWhereStoredIs(text, own.summary) : text,
    redactedFields: [...new Set([...(own.redactedFields ?? []), ...(invocation.redactedFields ?? []).filter((field) => EVENT_MASK_FLAGS.has(field))])] };
}

/** The hash and size of a value's withheld 1Password item shape, or null when it holds no withheld item. */
export function withheldProviderShapeDigest(value: unknown): { sha256: string; sizeBytes: number } | null {
  if (!containsWithheldProviderItem(value)) return null;
  const shape = stableSerialize(maskProviderSecrets(value));
  return { sha256: createHash("sha256").update(shape).digest("hex"), sizeBytes: Buffer.byteLength(shape, "utf8") };
}

/** Marks a summary whose hash and size describe a withheld 1Password item's shape (written by this release on). */
export const WITHHELD_SHAPE_DIGEST = "withheld_shape_digest";

/** Marks a stored result whose text was never kept: its connection holds another party's data (call-text-visibility.ts). */
export const RESULT_TEXT_NOT_KEPT = "result_text_not_kept";
export const RESULT_TEXT_NOT_KEPT_SUMMARY = "[not kept: this connection holds another party's data, so only the result's hash, size and outcome are saved]";
/** An approved call of such a connection: the agent that made it gets the result once, from the same call made again (tool-gateway.ts unkeptResults). */
export const RESULT_TEXT_NOT_KEPT_INSTRUCTIONS = "The approved action already ran. Its result is not stored, because its connection holds another party's data: make the same call once more, with the same arguments, to receive it. The action does not run again. Process the result and answer the user in your own words.";

/** The summary keeps the value's hash, size and redaction notes; its text is replaced. */
function withoutText<T extends { summary: string; redactedFields: string[] }>(summary: T): T {
  return { ...summary, summary: RESULT_TEXT_NOT_KEPT_SUMMARY, redactedFields: [...new Set([...summary.redactedFields, RESULT_TEXT_NOT_KEPT])] };
}

/**
 * The identities a stored request written before withheld items got a shape digest can hold for these arguments: the
 * plain hash of the arguments (its request identity then) and that release's summary hash. A request's own stored
 * summary decides: one this release wrote carries WITHHELD_SHAPE_DIGEST and gets none, so a plain hash is never accepted
 * for it. The caller still compares the complete signed arguments.
 */
export function historicalToolRequestIdentities(value: unknown, storedSummary: { redactedFields?: string[] | null } | null | undefined): string[] {
  if (storedSummary?.redactedFields?.includes(WITHHELD_SHAPE_DIGEST)) return [];
  const redacted = isPlainObject(value) ? redactEventPayload(value) : value;
  return [...new Set([
    createHash("sha256").update(canonicalToolArguments(value)).digest("hex"),
    createHash("sha256").update(stableSerialize(redacted)).digest("hex"),
  ])];
}

export async function validateToolContent(input: {
  value: unknown;
  direction: "arguments" | "result";
  sensitiveMode?: "redact" | "block";
  promptInjectionMode?: "redact" | "block" | "ignore";
  classifier?: (content: string) => Promise<PromptInjectionModelOutcome>;
  /**
   * Enable Notion MCP single-file upload grant (`upload_headers.authorization`)
   * preservation only for live results returned by a trusted Notion
   * file-upload tool. Defaults to `false`.
   */
  preserveNotionUploadGrant?: boolean;
  /** Masks more in the returned summary's text before it is cut (a run's registered values); findings are unchanged. */
  maskSummary?: (text: string) => string;
  /** The result handed a secret over: its stored hash and size are a shape digest (`withheld_shape_digest`), not the serialization's. */
  withholdShapeDigest?: boolean;
  /** The connection holds another party's data: the returned summary keeps no text, only the hash, the size and the notes. */
  keepNoText?: boolean;
  /** Fork: a pull request's files. In a patch only keys and the values of `maskSummary` are masked (maskPatchAnswer). */
  patches?: boolean;
}) {
  const sensitiveMode = input.sensitiveMode ?? "redact";
  const promptInjectionMode = input.promptInjectionMode ?? (input.direction === "result" ? "block" : "ignore");
  const preserveLiveCapabilities = input.direction === "result" && sensitiveMode === "redact";
  const preserveNotionUploadGrant =
    preserveLiveCapabilities && input.preserveNotionUploadGrant === true;
  const redact = (value: Record<string, unknown>, options?: Parameters<typeof redactEventPayload>[1]) => input.patches
    ? maskPatchAnswer(value, (part) => redactEventPayload(part, options), input.maskSummary) : redactEventPayload(value, options);
  const auditValue = isPlainObject(input.value) ? redact(input.value) : input.value;
  const liveValue =
    preserveLiveCapabilities && isPlainObject(input.value)
      ? redact(input.value, {
          preserveTransferCapabilities: true,
          preserveNotionUploadGrant,
        })
      : auditValue;
  const redactedSummary = summarizeToolValue(auditValue);
  const findings: string[] = [];

  if (sensitiveMode === "block") {
    if (redactedSummary.redactedFields?.length) {
      findings.push("sensitive_value");
      throw new ToolContentValidationError("Tool content contains sensitive values", "sensitive_value_blocked", findings);
    }
  } else if (preserveLiveCapabilities) {
    // Only report `sensitive_value` when non-capability secrets were redacted
    // from the live result. Validated short-lived transfer grants alone are
    // intentionally preserved on live results while staying redacted in
    // durable audit copies and classifier inputs.
    const liveHasRedaction = isPlainObject(input.value)
      ? stableSerialize(liveValue).includes(REDACTED_EVENT_VALUE)
      : redactedSummary.redactedFields.length > 0;
    if (liveHasRedaction) {
      findings.push("sensitive_value");
    }
  } else if (redactedSummary.redactedFields?.length) {
    findings.push("sensitive_value");
  }

  let promptFindings: string[] = [];
  let detectorMetadata: PromptInjectionDetectorMetadata | undefined;
  if (promptInjectionMode !== "ignore") {
    // Wrapping allows the existing recursive redactor to handle root arrays and
    // strings, without changing the tool return value or its historical hash.
    // Fork: for patches the model checks exactly the text that the agent gets.
    const outbound = input.patches ? stableSerialize(auditValue)
      : redactSensitiveText(stableSerialize(redactEventPayload({ value: input.value })?.value));
    // A verdict cannot cover text hidden from the model but still delivered to
    // the caller by the legacy return contract. Compare against the fail-closed
    // audit copy so validated short-lived transfer tokens are never sent to the
    // external classifier while unredacted root strings/arrays still fail
    // closed into the regex fallback.
    const outcome: PromptInjectionModelOutcome | undefined = input.classifier
      ? outbound !== stableSerialize(auditValue)
        ? { status: "unavailable", reason: "input_redaction_mismatch" }
        : await input.classifier(promptCheckText(auditValue, outbound))
      : undefined;
    const liveSerialized = stableSerialize(liveValue);
    const preservedSpans =
      preserveLiveCapabilities && liveSerialized !== outbound
        ? collectPreservedSpans(auditValue, liveValue)
        : [];
    const preservedSpanFindings =
      preservedSpans.length > 0
        ? scanPromptInjection(preservedSpans.join("\n"), { normalizeSeparators: true })
        : [];
    if (outcome?.status === "classified") {
      // Never send preserved live transfer credentials to an external classifier,
      // but always locally screen the exact live return value and every preserved
      // span whenever `liveValue` differs from the redacted outbound copy so
      // hidden phrases inside preserved tokens cannot evade blocking.
      const localLiveFindings =
        liveSerialized !== outbound
          ? Array.from(new Set([...scanPromptInjection(liveValue), ...preservedSpanFindings]))
          : [];
      promptFindings = Array.from(new Set([...outcome.findings, ...localLiveFindings]));
      detectorMetadata = {
        detector: localLiveFindings.length > 0 && outcome.findings.length === 0 ? "regex" : "model",
        model: outcome.model,
        invocationId: outcome.invocationId,
        policyVersion: outcome.policyVersion,
      };
    } else {
      promptFindings = Array.from(new Set([...scanPromptInjection(input.value), ...preservedSpanFindings]));
      detectorMetadata = { detector: "regex", ...(outcome ? { fallbackReason: outcome.reason, model: outcome.model, invocationId: outcome.invocationId } : {}) };
    }
  }
  if (promptFindings.length > 0) {
    findings.push(...promptFindings);
    if (promptInjectionMode === "block") {
      throw new ToolContentValidationError(
        "Tool result contained prompt-injection instructions and was blocked",
        "prompt_injection_blocked",
        promptFindings,
        detectorMetadata,
      );
    }
  }

  return {
    value: liveValue,
    auditValue,
    summary: ((summary) => input.keepNoText ? withoutText(summary) : summary)(
      ((summary) => input.withholdShapeDigest ? withholdShapeDigest(summary, auditValue) : summary)(
        input.maskSummary ? summarizeToolValue(auditValue, input.maskSummary) : redactedSummary)),
    findings,
    detectorMetadata,
  };
}
