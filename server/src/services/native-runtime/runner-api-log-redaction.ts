import { REDACTED_EVENT_VALUE } from "../../redaction.js";
import { nativeSha256 } from "./canonical.js";

const RECEIPT_FIELDS = new Set(["operationId", "apiOperationId", "callId", "ok", "status", "contentType"]);
const REDACTED_FIELDS = new Set([...RECEIPT_FIELDS, "data", "apiPayloadRedacted", "apiPayloadSha256"]);
// Generic API tools whose arguments can carry request values even when malformed.
const API_TOOLS = new Set(["call_api", "save_api_response"]);
const SCHEMA_DENIAL_STRINGS = ["provider", "operationId", "callId", "message", "inputSchemaGuidance"];
const SCHEMA_DENIAL_FIELDS = new Set([...SCHEMA_DENIAL_STRINGS, "code", "paperclipExecuted"]);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const record = (value: unknown) => value && typeof value === "object" ? value as Record<string, unknown> : {};
const uuid = (value: unknown) => typeof value === "string" && UUID.test(value) ? value : undefined;
// The runner's receipt-limit stop note (provider_backend.rs begin_receipt_limit_stop) names the call it stopped at but
// carries no API request or result; the finalizer reads its code (native-tool-receipt-limit.ts).
const RECEIPT_LIMIT_STRINGS = ["provider", "operationId", "callId", "message"];
const RECEIPT_LIMIT_FIELDS = new Set([...RECEIPT_LIMIT_STRINGS, "code", "paperclipExecuted"]);

/**
 * The run log's form of an event. Only use after the PRP event's run and source bindings have been checked.
 * `keepSavedFile: false` gives the form the log had before it held a saved file's ID.
 */
export function redactRunnerApiEvent<T extends { eventType: string; sourceKind: string; payload: unknown }>(event: T,
  keepSavedFile = true): T {
  const payload = event.payload && typeof event.payload === "object" ? event.payload as Record<string, unknown> : {};
  // These scalar fields are authored by the runner's validation boundary, not
  // an API request or result. Never apply this exception inside arbitrary data.
  if (event.sourceKind === "runner" && event.eventType === "harness.diagnostic"
    && payload.code === "semantic_tool_denied" && payload.paperclipExecuted === false
    && Object.keys(payload).every(key => SCHEMA_DENIAL_FIELDS.has(key))
    && SCHEMA_DENIAL_STRINGS.every(key => typeof payload[key] === "string"
      && payload[key].length > 0 && payload[key].length <= 512 && /^[\x20-\x7e]+$/.test(payload[key]))) {
    return { ...redactRunnerApiPayloads(event), payload: event.payload };
  }
  if (event.sourceKind === "runner" && event.eventType === "harness.diagnostic"
    && payload.code === "semantic_tool_turn_receipt_limit" && payload.paperclipExecuted === false
    && Object.keys(payload).every(key => RECEIPT_LIMIT_FIELDS.has(key))
    && RECEIPT_LIMIT_STRINGS.every(key => typeof payload[key] === "string"
      && payload[key].length > 0 && payload[key].length <= 512 && /^[\x20-\x7e]+$/.test(payload[key]))) {
    return { ...redactRunnerApiPayloads(event), payload: event.payload };
  }
  return redact(event, keepSavedFile);
}

/** The file a result says its answer was saved as. Only the ID, and only if it is one; never the file's other facts. */
function savedFileId(entry: Record<string, unknown>) {
  // Only a result: it says `ok` and names its API operation, or is `call_api`'s wrapper with the answer one level down.
  if (typeof entry.ok !== "boolean" || (typeof entry.apiOperationId !== "string" && entry.operationId !== "call_api")) return undefined;
  return uuid(record(entry.artifact).artifactId) ?? uuid(record(record(entry.result).artifact).artifactId);
}

function redactedPayload(value: unknown, keepSavedFile: boolean) {
  const entry = record(value);
  // A payload this function already wrote may carry the file ID, in exactly that shape.
  const fileIdOnly = !("artifact" in entry)
    || (Object.keys(record(entry.artifact)).join() === "artifactId" && uuid(record(entry.artifact).artifactId) !== undefined);
  const wasRedacted = entry.data === REDACTED_EVENT_VALUE && entry.apiPayloadRedacted === true
    && typeof entry.apiPayloadSha256 === "string" && /^[a-f0-9]{64}$/.test(entry.apiPayloadSha256)
    && fileIdOnly && Object.keys(entry).every(key => key === "artifact" || REDACTED_FIELDS.has(key));
  const artifactId = keepSavedFile ? savedFileId(entry) : undefined;
  return {
    ...Object.fromEntries(Object.entries(entry).filter(([key, item]) => RECEIPT_FIELDS.has(key)
      && ["string", "number", "boolean"].includes(typeof item))),
    data: REDACTED_EVENT_VALUE,
    apiPayloadRedacted: true,
    apiPayloadSha256: wasRedacted ? entry.apiPayloadSha256 : nativeSha256(value),
    ...(artifactId ? { artifact: { artifactId } } : {}),
  };
}

/**
 * The form that snapshots, results and replay comparisons use. It never holds the saved file's ID, so it is the same for
 * an event stored with the ID and one stored without it.
 */
export function redactRunnerApiPayloads<T>(value: T): T {
  return redact(value, false);
}

/** `keepSavedFile`: the run log, where the chat joins a saved answer to its download. */
function redact<T>(value: T, keepSavedFile: boolean): T {
  if (Array.isArray(value)) return value.map(item => redact(item, keepSavedFile)) as T;
  if (typeof value === "string" && /^[\s]*[\[{]/.test(value)) {
    try {
      const parsed = JSON.parse(value);
      const redacted = redact(parsed, keepSavedFile);
      return (JSON.stringify(parsed) === JSON.stringify(redacted) ? value : JSON.stringify(redacted)) as T;
    } catch { return value; }
  }
  if (!value || typeof value !== "object") return value;
  const entry = value as Record<string, unknown>;
  const operation = entry.apiOperationId ?? entry.operationId;
  if (API_TOOLS.has(String(operation)) || (typeof operation === "string" && /^(GET|HEAD|OPTIONS|POST|PUT|PATCH|DELETE) \/api\//.test(operation))) {
    return redactedPayload(value, keepSavedFile) as T;
  }
  if (entry.type === "tool_use" && API_TOOLS.has(String(entry.name))) {
    return { ...entry, input: redactedPayload(entry.input, false) } as T;
  }
  return Object.fromEntries(Object.entries(entry).map(([key, item]) => [key, redact(item, keepSavedFile)])) as T;
}
