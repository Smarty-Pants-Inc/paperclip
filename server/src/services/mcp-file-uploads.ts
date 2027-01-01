// MCP File Uploads (`io.modelcontextprotocol/files`, draft): Paperclip sends a file to a connected app itself.
//
// A server marks a file argument with `x-mcp-file`. The agent never sees that shape: it names a file of its task, and
// Paperclip fills the argument in. The app answers the first call with an upload target (an address with its own
// authorization), Paperclip sends the bytes there, and repeats the call with the app's `requestState`.
//
// A target is a secret while it is valid. It lives only in this call's memory: it is never part of a result, an error
// message, an audit record or a log line.
//
// Spec: https://github.com/modelcontextprotocol/experimental-ext-file-uploads (specification/draft/file-uploads.md)

import { createHash, randomBytes, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { Readable } from "node:stream";
import { MCP_FILES_EXTENSION_ID, mcpResultType } from "./mcp-http.js";
import { ToolContentValidationError } from "./tool-content-guards.js";

/** Paperclip's own ceiling for one file; an app's `x-mcp-file.maxSize` can only lower it. */
export const MCP_FILE_MAX_BYTES = 256 * 1024 * 1024;
/** The most files one call may send. */
const MCP_MAX_FILES_PER_CALL = 10;
/** Time for a call that sends files: a base for the app's two answers, and time for the bytes at 1 MiB/s, bounded. */
const MCP_FILE_CALL_BASE_MS = 60_000;
const MCP_FILE_CALL_MAX_MS = 6 * 60_000;
const MAX_SCHEMA_DEPTH = 12;

export class McpFileUploadError extends Error {
  constructor(readonly status: number, message: string, readonly reasonCode: string) {
    super(message);
    this.name = "McpFileUploadError";
  }
}

/** A file of the task, ready to be read. `cleanup` removes any temporary copy. */
export type McpLocalFile = {
  name: string;
  contentType: string;
  byteSize: number;
  open: () => Promise<Readable>;
  cleanup: () => Promise<void>;
  /** The copy's place in the upload spool. The other files of the same call share it. */
  spoolLeaseToken?: string;
};

/** How the agent names a file. Exactly one member is given. */
export type McpFileHandle = { path: string } | { attachmentId: string };

export type McpFileOpener = (handle: McpFileHandle, maxBytes: number, spoolLeaseToken?: string) => Promise<McpLocalFile>;

type JsonRecord = Record<string, unknown>;

type FileSlot = {
  handle: McpFileHandle;
  maxBytes: number;
  /** The marked schema declares `digest`, so the file's SHA-256 goes with the call. */
  digest: boolean;
};

export type McpPreparedFile = { id: string; file: McpLocalFile };

export type McpPreparedFileCall = {
  /** The arguments as the app expects them, with each named file described and no bytes in them. */
  arguments: unknown;
  files: McpPreparedFile[];
  /** Content binding for continuations and approvals, independent of the provider's schema. */
  fingerprint: string;
  budgetMs: number;
  cleanup: () => Promise<void>;
};

type UploadTarget = {
  fileId: string;
  url?: string;
  path?: string;
  method: "PUT" | "POST";
  form?: { fields: Array<{ name: string; value: string }>; fileField: string };
  headers: Record<string, string>;
  credentials: "omit" | "include";
  expiresAt?: number;
};

export type McpUploadRequest = { requestState: string; targets: UploadTarget[] };

function record(value: unknown): JsonRecord | null {
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonRecord : null;
}

function fileMark(schema: JsonRecord): JsonRecord | null {
  return record(schema["x-mcp-file"]);
}

// ---------------------------------------------------------------------------------------------------------------------
// What the agent sees
// ---------------------------------------------------------------------------------------------------------------------

function handleSchema(schema: JsonRecord): JsonRecord {
  const mark = fileMark(schema)!;
  const accept = Array.isArray(mark.accept) ? mark.accept.filter((item): item is string => typeof item === "string").slice(0, 40) : [];
  const maxBytes = fileLimit(mark);
  const about = typeof schema.description === "string" && schema.description.trim() ? `${schema.description.trim()} ` : "";
  return {
    type: "object",
    description: `${about}Name the file with path or attachmentId, not both. Paperclip sends its bytes to the app; there is no upload address to use.`
      + ` At most ${Math.floor(maxBytes / (1024 * 1024))} MB.${accept.length ? ` Accepted: ${accept.join(", ")}.` : ""}`,
    properties: {
      path: { type: "string", minLength: 1, maxLength: 1000, description: "A file in this task's work folder, relative to it." },
      attachmentId: { type: "string", minLength: 36, maxLength: 36, description: "The id of a file attached to this task. Use this when the action waits for a person's approval." },
    },
    additionalProperties: false,
  };
}

function fileLimit(mark: JsonRecord): number {
  const declared = typeof mark.maxSize === "number" && Number.isFinite(mark.maxSize) && mark.maxSize > 0 ? Math.floor(mark.maxSize) : MCP_FILE_MAX_BYTES;
  return Math.min(declared, MCP_FILE_MAX_BYTES);
}

/** The schema an agent gets: every `x-mcp-file` argument becomes a way to name a file of the task. */
export function projectMcpFileInputSchema(inputSchema: JsonRecord): JsonRecord {
  const project = (value: unknown, depth: number): unknown => {
    const schema = record(value);
    if (!schema || depth > MAX_SCHEMA_DEPTH) return value;
    if (fileMark(schema)) return handleSchema(schema);
    let next: JsonRecord | null = null;
    const set = (key: string, replacement: unknown) => { if (replacement !== schema[key]) next = { ...(next ?? schema), [key]: replacement }; };
    const properties = record(schema.properties);
    if (properties) {
      const entries = Object.entries(properties).map(([key, child]) => [key, child, project(child, depth + 1)] as const);
      if (entries.some(([, before, after]) => before !== after)) set("properties", Object.fromEntries(entries.map(([key, , after]) => [key, after])));
    }
    if (record(schema.items)) set("items", project(schema.items, depth + 1));
    for (const key of ["anyOf", "oneOf"] as const) {
      const branches = schema[key];
      if (!Array.isArray(branches)) continue;
      const projected = branches.map((branch) => project(branch, depth + 1));
      if (projected.some((branch, index) => branch !== branches[index])) set(key, projected);
    }
    return next ?? schema;
  };
  return project(inputSchema, 0) as JsonRecord;
}

function parseHandle(value: unknown): McpFileHandle {
  const handle = record(value);
  const path = typeof handle?.path === "string" ? handle.path.trim() : "";
  const attachmentId = typeof handle?.attachmentId === "string" ? handle.attachmentId.trim() : "";
  const known = handle && Object.keys(handle).every((key) => key === "path" || key === "attachmentId");
  if (!known || Boolean(path) === Boolean(attachmentId)) {
    throw new McpFileUploadError(400, "Name the file with exactly one of path (a file in this task's work folder) or attachmentId (a file attached to this task).", "mcp_file_argument_invalid");
  }
  return path ? { path } : { attachmentId };
}

/** Walks the arguments beside their schema and replaces each marked file argument with `fill`'s value. */
function mapFileArguments(schemaValue: unknown, value: unknown, fill: (slot: FileSlot) => unknown, depth = 0): unknown {
  const schema = record(schemaValue);
  if (!schema || value === undefined || value === null || depth > MAX_SCHEMA_DEPTH) return value;
  const mark = fileMark(schema);
  if (mark) {
    return fill({ handle: parseHandle(value), maxBytes: fileLimit(mark), digest: Boolean(record(schema.properties)?.digest) });
  }
  for (const key of ["anyOf", "oneOf"] as const) {
    const branches = Array.isArray(schema[key]) ? schema[key] as unknown[] : [];
    if (Array.isArray(value)) {
      const list = branches.find((branch) => record(record(branch)?.items));
      if (list) return mapFileArguments(list, value, fill, depth + 1);
    }
    const marked = branches.find((branch) => record(branch) && fileMark(branch as JsonRecord));
    // Only a value in the shape the agent was shown is a file; the other branches keep their own values.
    const named = record(value);
    if (marked && named && ("path" in named || "attachmentId" in named)) return mapFileArguments(marked, value, fill, depth + 1);
  }
  if (Array.isArray(value)) {
    const items = record(schema.items);
    return items ? value.map((item) => mapFileArguments(items, item, fill, depth + 1)) : value;
  }
  const properties = record(schema.properties);
  const object = record(value);
  if (!properties || !object) return value;
  // By name, not in the order the caller wrote them: the same arguments always name the same files in the same order.
  return Object.fromEntries(Object.keys(object).sort().map((key) =>
    [key, Object.hasOwn(properties, key) ? mapFileArguments(properties[key], object[key], fill, depth + 1) : object[key]]));
}

/** The files this call names, by the names of their arguments. Empty for a tool without file arguments. */
export function mcpFileHandles(inputSchema: unknown, parameters: unknown): McpFileHandle[] {
  const handles: McpFileHandle[] = [];
  mapFileArguments(inputSchema, parameters, (slot) => { handles.push(slot.handle); return null; });
  return handles;
}

// ---------------------------------------------------------------------------------------------------------------------
// Before the call
// ---------------------------------------------------------------------------------------------------------------------

async function sha256Base64Url(file: McpLocalFile): Promise<string> {
  const hash = createHash("sha256");
  for await (const chunk of await file.open()) hash.update(chunk as Buffer);
  return hash.digest("base64url");
}

/** Opens every file the arguments name and describes it for the app. Null when the call names none. */
export async function prepareMcpFileCall(input: {
  inputSchema: unknown;
  parameters: unknown;
  open: McpFileOpener;
}): Promise<McpPreparedFileCall | null> {
  const slots: FileSlot[] = [];
  mapFileArguments(input.inputSchema, input.parameters, (slot) => { slots.push(slot); return null; });
  if (!slots.length) return null;
  if (slots.length > MCP_MAX_FILES_PER_CALL) {
    throw new McpFileUploadError(400, `One call can send at most ${MCP_MAX_FILES_PER_CALL} files.`, "mcp_file_argument_invalid");
  }
  const files: McpPreparedFile[] = [];
  let cleaned: Promise<void> | undefined;
  const cleanup = () => cleaned ??= Promise.all(files.map(({ file }) => file.cleanup().catch(() => undefined))).then(() => undefined);
  try {
    const described: JsonRecord[] = [];
    const fingerprints: unknown[] = [];
    for (const [index, slot] of slots.entries()) {
      const file = await input.open(slot.handle, slot.maxBytes, files[0]?.file.spoolLeaseToken);
      // Stable for the same call, so a call the app interrupts for a question is the same call when it is repeated.
      const id = `file-${index + 1}`;
      files.push({ id, file });
      if (file.byteSize > slot.maxBytes) {
        throw new McpFileUploadError(422, `The file is larger than this action allows (${Math.floor(slot.maxBytes / (1024 * 1024))} MB).`, "mcp_file_too_large");
      }
      const digest = await sha256Base64Url(file);
      fingerprints.push([slot.handle, file.name, file.contentType, file.byteSize, digest]);
      described.push({
        id, name: file.name, mimeType: file.contentType, size: file.byteSize,
        ...(slot.digest ? { digest: { algorithm: "sha-256", value: digest } } : {}),
      });
    }
    let next = 0;
    const total = files.reduce((sum, { file }) => sum + file.byteSize, 0);
    return {
      arguments: mapFileArguments(input.inputSchema, input.parameters, () => described[next++]),
      files,
      fingerprint: createHash("sha256").update(JSON.stringify(fingerprints)).digest("hex"),
      budgetMs: Math.min(MCP_FILE_CALL_MAX_MS, MCP_FILE_CALL_BASE_MS + Math.ceil(total / (1024 * 1024)) * 1000),
      cleanup,
    };
  } catch (error) {
    await cleanup();
    throw error;
  }
}

/** A file on the server's own disk, such as the temporary copy of a work-folder file. */
export function mcpFileFromDisk(input: {
  filePath: string; name: string; contentType: string; byteSize: number; cleanup: () => Promise<void>; spoolLeaseToken?: string;
}): McpLocalFile {
  return {
    name: input.name, contentType: input.contentType, byteSize: input.byteSize, cleanup: input.cleanup, spoolLeaseToken: input.spoolLeaseToken,
    open: async () => createReadStream(input.filePath),
  };
}

// ---------------------------------------------------------------------------------------------------------------------
// The app's upload request
// ---------------------------------------------------------------------------------------------------------------------

const TARGET_MEMBERS = new Set(["fileId", "url", "path", "method", "form", "headers", "credentials", "expiresAt", "_meta"]);
const HEADER_NAME = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const HEADER_VALUE = /^[\t\x20-\x7e\x80-\xff]*$/;
/** `Authorization`, `Cookie` and the Fetch standard's forbidden request headers. */
const REFUSED_HEADERS = new Set(["authorization", "accept-charset", "accept-encoding", "access-control-request-headers",
  "access-control-request-method", "access-control-request-private-network", "connection", "content-length", "cookie", "cookie2", "date", "dnt", "expect",
  "host", "keep-alive", "origin", "referer", "set-cookie", "te", "trailer", "transfer-encoding", "upgrade", "via"]);
/** Also refused where the app's own credential travels, because they can redirect it behind a shared proxy. */
const REFUSED_WITH_CREDENTIAL = new Set(["forwarded", "x-original-url", "x-rewrite-url", "x-http-method-override", "x-http-method", "x-method-override"]);
const FORM_REFUSED_HEADERS = new Set(["content-type", "content-encoding", "content-range", "content-digest", "repr-digest"]);
const TARGET_PATH = /^(?:\/(?!\.{1,2}(?:\/|$))[A-Za-z0-9\-_~.]+)+$/;
// eslint-disable-next-line no-control-regex
const FORM_NAME_REFUSED = /[\x00-\x1f\x7f"\\]/;

const invalidRequest = () => new McpFileUploadError(422, "The app answered with an upload request Paperclip can't use. The file was not sent, and the action did not run.", "mcp_file_upload_request_invalid");

function parseTarget(value: unknown): UploadTarget {
  const target = record(value);
  if (!target) throw invalidRequest();
  const present = Object.fromEntries(Object.entries(target).filter(([, item]) => item !== null));
  if (Object.keys(present).some((key) => !TARGET_MEMBERS.has(key))) throw invalidRequest();
  const { fileId, url, path, method = "PUT", credentials, expiresAt } = present;
  if (typeof fileId !== "string" || (url === undefined) === (path === undefined)) throw invalidRequest();
  if (method !== "PUT" && method !== "POST") throw invalidRequest();
  if (credentials !== "omit" && credentials !== "include") throw invalidRequest();
  if (url !== undefined) {
    if (typeof url !== "string" || !URL.canParse(url)) throw invalidRequest();
    const parsed = new URL(url);
    if (parsed.protocol !== "https:" || parsed.username || parsed.password) throw invalidRequest();
  }
  if (path !== undefined && (typeof path !== "string" || !TARGET_PATH.test(path))) throw invalidRequest();
  const headers: Record<string, string> = {};
  if (present.headers !== undefined) {
    const given = record(present.headers);
    if (!given) throw invalidRequest();
    for (const [name, headerValue] of Object.entries(given)) {
      const lower = name.toLowerCase();
      if (!HEADER_NAME.test(name) || typeof headerValue !== "string" || !HEADER_VALUE.test(headerValue)
        || REFUSED_HEADERS.has(lower) || lower.startsWith("proxy-") || lower.startsWith("sec-") || lower in headers) throw invalidRequest();
      if ((path !== undefined || credentials === "include") && (REFUSED_WITH_CREDENTIAL.has(lower) || lower.startsWith("x-forwarded-"))) throw invalidRequest();
      headers[lower] = headerValue;
    }
  }
  let form: UploadTarget["form"];
  if (present.form !== undefined) {
    const given = record(present.form);
    const fields = given?.fields;
    if (!given || method !== "POST" || Object.keys(given).some((key) => key !== "fields" && key !== "fileField")
      || typeof given.fileField !== "string" || !given.fileField || FORM_NAME_REFUSED.test(given.fileField)
      || !Array.isArray(fields) || fields.length > 100 || Object.keys(headers).some((name) => FORM_REFUSED_HEADERS.has(name))) throw invalidRequest();
    form = {
      fileField: given.fileField,
      fields: fields.map((entry) => {
        const item = record(entry);
        if (!item || Object.keys(item).some((key) => key !== "name" && key !== "value") || typeof item.name !== "string" || typeof item.value !== "string"
          || !item.name || FORM_NAME_REFUSED.test(item.name) || item.name === given.fileField || /[\r\n\0]/.test(item.value)) throw invalidRequest();
        return { name: item.name, value: item.value };
      }),
    };
  }
  let expires: number | undefined;
  if (expiresAt !== undefined) {
    expires = typeof expiresAt === "string" ? Date.parse(expiresAt) : NaN;
    if (Number.isNaN(expires)) throw invalidRequest();
  }
  return {
    fileId, method, headers, credentials,
    ...(typeof url === "string" ? { url } : {}), ...(typeof path === "string" ? { path } : {}),
    ...(form ? { form } : {}), ...(expires !== undefined ? { expiresAt: expires } : {}),
  };
}

/** Whether a tool result carries upload targets, valid or not. Such a result never goes to an agent or a record. */
export function hasMcpUploadTargets(result: unknown): boolean {
  const meta = record(record(record(result)?._meta)?.[MCP_FILES_EXTENSION_ID]);
  return meta?.uploads !== undefined && meta.uploads !== null;
}

/** The app's request for the files of this call. Throws when it does not match them exactly. */
export function readMcpUploadRequest(result: unknown, files: readonly McpPreparedFile[]): McpUploadRequest {
  const value = record(result);
  const uploads = record(record(value?._meta)?.[MCP_FILES_EXTENSION_ID])?.uploads;
  if (!value || mcpResultType(result) !== "input_required" || !Array.isArray(uploads) || typeof value.requestState !== "string"
    || (value.inputRequests !== undefined && value.inputRequests !== null)) throw invalidRequest();
  const targets = uploads.map(parseTarget);
  const expected = new Set(files.map(({ id }) => id));
  if (targets.length !== expected.size || new Set(targets.map((target) => target.fileId)).size !== expected.size
    || targets.some((target) => !expected.has(target.fileId))) throw invalidRequest();
  return { requestState: value.requestState, targets };
}

/** Keep both wire and decoded forms: a query value may be echoed separately or inside JSON text. */
export function mcpUploadSecrets(request: McpUploadRequest): string[] {
  const values = [request.requestState];
  for (const target of request.targets) {
    if (target.url) {
      if (target.url.length > 16_384) throw invalidRequest();
      const url = new URL(target.url);
      values.push(target.url, url.href, ...url.searchParams.values());
      for (const pair of url.search.slice(1).split("&")) {
        if (pair.includes("=")) values.push(pair.slice(pair.indexOf("=") + 1));
      }
      if (url.pathname !== "/") values.push(url.pathname);
    }
    if (target.path) values.push(target.path, target.path.split("/").at(-1)!);
    for (const [name, value] of Object.entries(target.headers)) {
      if (name !== "content-type") values.push(value);
    }
    for (const { value } of target.form?.fields ?? []) values.push(value);
  }
  // The scrubber tries each distinct credential on provider strings. Bound the
  // work before allocating encoded variants of an untrusted upload request.
  if (values.length > 256 || values.reduce((total, item) => total + item.length, 0) > 128 * 1024) throw invalidRequest();
  const variants = new Set<string>();
  for (const value of values) {
    if (!value) continue;
    variants.add(value);
    variants.add(value.replace(/%[a-f0-9]{2}/gi, (hex) => hex.toUpperCase()));
    variants.add(JSON.stringify(value).slice(1, -1));
    try { variants.add(encodeURIComponent(value)); } catch { throw invalidRequest(); }
    try { variants.add(decodeURIComponent(value)); } catch { /* Literal percent. */ }
  }
  return [...variants].sort((a, b) => b.length - a.length);
}

/**
 * Where the file lies, if that place is no credential by itself: a form's object key, or the path of an address whose query
 * holds the key. The app may give the same place back as the file's public address.
 */
export function mcpPublicPaths(request: McpUploadRequest): string[] {
  return request.targets.flatMap((target) => {
    const url = target.url ? new URL(target.url) : null;
    const keyed = url && [...url.searchParams].some(([name, value]) => value && /(?:^|[-_])(?:sig|signature|token)$/i.test(name));
    return [
      ...(target.form?.fields.filter(({ name, value }) => /^(key|object)$/i.test(name) && value.includes("/")).map(({ value }) => value) ?? []),
      ...(keyed ? [url.pathname] : []),
    ];
  });
}

/** Scrub strings, not serialized protocol syntax: even a single-character state is valid. */
export function withoutMcpUploadSecrets<T>(value: T, secrets: readonly string[], publicPaths: readonly string[] = []): T {
  const clean = (raw: string) => {
    let text = raw.replace(/\\u0026/gi, "&").replace(/\\\//g, "/").replace(/%[a-f0-9]{2}/gi, (hex) => hex.toUpperCase());
    let changed = false;
    for (const secret of secrets) {
      if (!secret || !text.includes(secret)) continue;
      text = text.replaceAll(secret, (match, offset: number) => {
        // A one-letter state is not every occurrence of that letter in JSON
        // field names, ordinary words or hostnames. Still remove the token itself.
        if (secret.length <= 3 && /[a-z0-9]/i.test((text[offset - 1] ?? "") + (text[offset + match.length] ?? ""))) return match;
        // The place in the store can also be the public asset's path. Only preserve it
        // there, never an independent credential, query value or upload address.
        if (publicPaths.includes(secret) && /https:\/\/[\w.-]+\/$/i.test(text.slice(0, offset) + (secret.startsWith("/") ? "/" : ""))
          && !/^[\w./%+-]/.test(text.slice(offset + match.length))) return match;
        changed = true;
        return "[upload address removed]";
      });
    }
    return changed ? text : raw;
  };
  const visit = (item: unknown): unknown => {
    if (typeof item === "string") return clean(item);
    if (Array.isArray(item)) return item.map(visit);
    if (item && typeof item === "object") return Object.fromEntries(Object.entries(item).map(([key, child]) =>
      [clean(key), visit(child)]));
    return item;
  };
  return visit(value) as T;
}

// ---------------------------------------------------------------------------------------------------------------------
// Sending the bytes
// ---------------------------------------------------------------------------------------------------------------------

export type McpFileTransferRecord = { host: string; method: string; httpStatus: number | null; sizeBytes: number };

function targetUrl(target: UploadTarget, endpoint: URL): URL {
  if (target.url) return new URL(target.url);
  const resolved = new URL(endpoint);
  resolved.pathname = `${endpoint.pathname.replace(/\/$/, "")}${target.path}`;
  return resolved;
}

function multipart(target: UploadTarget, file: McpLocalFile): { head: Buffer; tail: Buffer; contentType: string } {
  const boundary = `paperclip-${randomBytes(24).toString("hex")}`;
  const base = file.name.split(/[\\/]/).pop() ?? "";
  const filename = (base && base !== "." && base !== ".." ? base : "file").replace(/["\r\n]/g, (char) => char === '"' ? "%22" : char === "\r" ? "%0D" : "%0A");
  const type = /^[!#$&^_.+\-0-9A-Za-z]+\/[!#$&^_.+\-0-9A-Za-z]+(?:\s*;[\x20-\x7e]*)?$/.test(file.contentType) ? file.contentType : "application/octet-stream";
  const fields = target.form!.fields.map(({ name, value }) => `--${boundary}\r\nContent-Disposition: form-data; name="${name}"\r\n\r\n${value}\r\n`).join("");
  return {
    head: Buffer.from(`${fields}--${boundary}\r\nContent-Disposition: form-data; name="${target.form!.fileField}"; filename="${filename}"\r\nContent-Type: ${type}\r\n\r\n`, "utf8"),
    tail: Buffer.from(`\r\n--${boundary}--\r\n`, "utf8"),
    contentType: `multipart/form-data; boundary=${boundary}`,
  };
}

/** The request body: exactly the declared bytes, or a failed transfer when the file no longer has them. */
async function* exactBytes(file: McpLocalFile, head?: Buffer, tail?: Buffer): AsyncGenerator<Buffer> {
  if (head) yield head;
  let sent = 0;
  for await (const chunk of await file.open()) {
    const bytes = Buffer.from(chunk as Buffer);
    sent += bytes.length;
    if (sent > file.byteSize) break;
    yield bytes;
  }
  if (sent !== file.byteSize) throw new McpFileUploadError(409, "The file changed while it was being sent. The action did not run.", "mcp_file_changed");
  if (tail) yield tail;
}

/**
 * Sends every file to its target. Resolves only when each one was accepted. A target must be on the app's own address
 * or on a host the app's definition lists, redirects are never followed, and nothing is sent twice.
 */
export async function sendMcpFiles(input: {
  request: McpUploadRequest;
  files: readonly McpPreparedFile[];
  endpoint: string;
  /** Hosts, other than the app's own address, this app may name. */
  allowedHosts: readonly string[];
  /** The credential Paperclip sends to the app itself; attached only to a target on the app's own address. */
  authorization?: string;
  signal: AbortSignal;
  send: (url: URL, init: RequestInit & { duplex: "half" }, options: { appOwnAddress: boolean }) => Promise<Response>;
  beforeSend?: () => Promise<void>;
  onTransfer?: (transfer: McpFileTransferRecord) => void;
}): Promise<void> {
  const endpoint = new URL(input.endpoint);
  const planned = input.request.targets.map((target) => {
    const url = targetUrl(target, endpoint);
    const appOwnAddress = url.origin === endpoint.origin;
    if (!appOwnAddress && (url.port || !input.allowedHosts.includes(url.hostname.toLowerCase()))) {
      throw new McpFileUploadError(422, `The app asked for a host which is not on this app's list of file hosts. The file was not sent, and the action did not run.`, "mcp_file_upload_host_refused");
    }
    if (target.credentials === "include" && !appOwnAddress) throw invalidRequest();
    return { target, url, appOwnAddress, file: input.files.find(({ id }) => id === target.fileId)!.file };
  });
  for (const { target, url, appOwnAddress, file } of planned) {
    await input.beforeSend?.();
    input.signal.throwIfAborted();
    if (target.expiresAt !== undefined && target.expiresAt <= Date.now()) {
      throw new McpFileUploadError(422, "The app's upload address expired before the file could be sent. The action did not run.", "mcp_file_transfer_failed");
    }
    const form = target.form ? multipart(target, file) : null;
    const length = file.byteSize + (form ? form.head.length + form.tail.length : 0);
    const body = Readable.from(exactBytes(file, form?.head, form?.tail));
    const transfer: McpFileTransferRecord = { host: url.hostname, method: target.method, httpStatus: null, sizeBytes: file.byteSize };
    let response: Response;
    try {
      response = await input.send(url, {
        method: target.method,
        headers: {
          ...target.headers,
          ...(form ? { "content-type": form.contentType } : {}),
          ...(target.credentials === "include" && input.authorization ? { authorization: input.authorization } : {}),
          "content-length": String(length),
        },
        body: Readable.toWeb(body) as unknown as BodyInit,
        duplex: "half",
        redirect: "manual",
        signal: input.signal,
      }, { appOwnAddress });
    } catch (error) {
      body.destroy();
      input.onTransfer?.(transfer);
      input.signal.throwIfAborted();
      const changed = [error, (error as { cause?: unknown } | null)?.cause].find((item) => item instanceof McpFileUploadError);
      // The transport's own message can quote the address, so it is never passed on.
      throw changed ?? new McpFileUploadError(422, `The file could not be sent to ${url.hostname}. The action did not run.`, "mcp_file_transfer_failed");
    }
    transfer.httpStatus = response.status;
    input.onTransfer?.(transfer);
    await response.body?.cancel().catch(() => undefined);
    body.destroy();
    if (response.status < 200 || response.status > 299) {
      throw new McpFileUploadError(422, `${url.hostname} refused the file (HTTP ${response.status}). The action did not run.`, "mcp_file_transfer_failed");
    }
  }
}

// ---------------------------------------------------------------------------------------------------------------------
// The same call again
// ---------------------------------------------------------------------------------------------------------------------

type EarlierFileCall = {
  status: string; errorCode: string | null; errorMessage: string | null; approvalState: string; resultSummary: unknown;
  policyExplanation: Record<string, unknown> | null;
};

/** Stands in for the files' fingerprint when one of them can't be opened, so nothing that is sent later counts as the same call. */
export const unopenedMcpFiles = () => `unopened:${randomUUID()}`;

/** Whether an earlier call with files certainly did not run its action (the call's record says so), so the same call may go out. */
export function mcpFileCallNeverRan(call: EarlierFileCall): boolean {
  return ["failed", "timed_out", "rate_limited"].includes(call.status) && call.approvalState === "not_required"
    && call.policyExplanation?.mcpFileAction === "not_run";
}

/** An answer that may not reach the agent still followed the action, so the agent hears that. */
export function unreadableMcpFileAnswer(error: unknown): unknown {
  return error instanceof ToolContentValidationError ? new ToolContentValidationError(
    `${error.message}. The action may have run. Check in the app before you call it again.`, error.reasonCode, error.findings, error.detectorMetadata) : error;
}

/** What the same call with the same file reads when the earlier one may have run. Null when that one has an answer. */
export function mcpFileCallNotRepeatedMessage(call: EarlierFileCall): string | null {
  const next = "Make sure in the app that it did not run, then copy the file to a new name and send that.";
  if (["authorized", "executing"].includes(call.status) && call.resultSummary == null) {
    return `This exact call with this file was already sent in this run and has no result yet: it is still running, or it was cut off. It was NOT sent again, because it may go through. ${next}`;
  }
  if (!["failed", "timed_out", "rate_limited"].includes(call.status)) return null;
  return `This exact call with this file already failed in this run and was NOT sent again, because the action may have run. The earlier error: ${
    call.errorMessage ?? call.errorCode ?? "not recorded"} ${next}`;
}
