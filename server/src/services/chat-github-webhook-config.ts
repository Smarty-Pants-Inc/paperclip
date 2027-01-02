import { createHash } from "node:crypto";

const GITHUB_APP_WEBHOOK_CONFIG_URL = "https://api.github.com/app/hook/config";
const MAX_CONFIG_RESPONSE_BYTES = 32_768;

/** Decimal strings, including for identifiers beyond Number.MAX_SAFE_INTEGER. */
export type GitHubWebhookDeliveryId = string;
export interface GitHubAppWebhookDelivery {
  id: GitHubWebhookDeliveryId;
  guid: string;
  deliveredAt: string;
  redelivery: boolean;
  statusCode: number | null;
  event: string;
  action: string | null;
  installationId: string | null;
  repositoryId: string | null;
  throttledAt: string | null;
}

export interface GitHubRecoveryComment {
  id: string;
  createdAt: string;
  updatedAt: string;
  userId: string;
  userType: "User" | "Bot" | "Organization" | "Mannequin";
  bodySha256: string;
  issueNumber: string | null;
  pullRequestNumber: string | null;
}

export interface GitHubAppWebhookDeliveryDetail extends GitHubAppWebhookDelivery {
  url: string;
  payload: {
    action: string | null;
    installationId: string | null;
    repositoryId: string | null;
    repositoryFullName: string | null;
    issueId: string | null;
    issueNumber: string | null;
    pullRequestId: string | null;
    pullRequestNumber: string | null;
    comment: GitHubRecoveryComment | null;
    senderId: string | null;
  };
}

export interface GitHubAppWebhookConfig {
  url: string;
  contentType: "json" | "form";
  insecureSsl: "0" | "1";
}

type RecoveryErrorCode =
  | "github_webhook_recovery_invalid_input"
  | "github_webhook_recovery_transport"
  | "github_webhook_recovery_http"
  | "github_webhook_recovery_invalid_response";

/** Closed errors only: never retain a fetch cause, response, token, or payload. */
export class GitHubWebhookRecoveryError extends Error {
  constructor(
    readonly code: RecoveryErrorCode,
    readonly statusCode: number | null = null,
    readonly retryAfterMs: number | null = null,
    readonly requestMayHaveBeenAccepted = false,
    /** Which call, and which field of its answer, could not be read: names of ours, never a value. */
    readonly call: string | null = null,
    readonly field: string | null = null,
  ) {
    super(
      `GitHub webhook recovery could not be confirmed (${code}${statusCode === null ? "" : `; HTTP ${statusCode}`}${call === null ? "" : `; call ${call}`}${field === null ? "" : `; field ${field}`}).`,
    );
    this.name = "GitHubWebhookRecoveryError";
  }
}

type AppRequest = { fetch: typeof globalThis.fetch; appToken: string };
const GITHUB_DELIVERIES_URL = "https://api.github.com/app/hook/deliveries";
const MAX_DELIVERIES_BYTES = 262_144;
const MAX_DETAIL_BYTES = 1_048_576;
const MAX_RETRY_DELAY_MS = 86_400_000;
const ID_KEYS = new Set([
  "id",
  "installation_id",
  "repository_id",
  "number",
  "in_reply_to_id",
]);

function invalidResponse(): never {
  throw new GitHubWebhookRecoveryError(
    "github_webhook_recovery_invalid_response",
  );
}

/** The same refusal with the names of the call and the field, as far as they are not known yet. */
function located(error: unknown, call: string | null, field: string | null): unknown {
  if (!(error instanceof GitHubWebhookRecoveryError) || error.code !== "github_webhook_recovery_invalid_response") return error;
  return new GitHubWebhookRecoveryError(error.code, error.statusCode, error.retryAfterMs, error.requestMayHaveBeenAccepted,
    error.call ?? call, error.field ?? field);
}

function readField<T>(field: string, read: () => T): T {
  try {
    return read();
  } catch (error) {
    throw located(error, null, field);
  }
}

/** The name of a call by its path, without ids. */
function callName(path: string): string {
  if (path === "/app/hook/config") return "config";
  if (/^\/app\/hook\/deliveries(\?|$)/.test(path)) return "deliveries";
  if (path.endsWith("/attempts")) return "redelivery";
  if (path.startsWith("/app/hook/deliveries/")) return "delivery";
  return path.startsWith("/repos/") ? "comment" : "token";
}

function record(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value))
    invalidResponse();
  return value as Record<string, unknown>;
}

function decimalId(value: unknown): string {
  if (
    typeof value !== "string" ||
    !/^[1-9][0-9]{0,19}$/.test(value) ||
    (value.length === 20 && value > "18446744073709551615")
  )
    invalidResponse();
  return value;
}

function inputId(value: unknown): string {
  try {
    return decimalId(value);
  } catch {
    throw new GitHubWebhookRecoveryError(
      "github_webhook_recovery_invalid_input",
    );
  }
}

function optionalId(value: unknown): string | null {
  return value === undefined || value === null ? null : decimalId(value);
}

/** GitHub lists deliveries with up to nine places after the point, zeros at the end left out. Date counts to the millisecond. */
function timestamp(value: unknown): string {
  if (
    typeof value !== "string" ||
    !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/.test(value) ||
    !Number.isFinite(Date.parse(value))
  )
    invalidResponse();
  const normalized = value.replace(
    /(?:\.(\d{1,9}))?Z$/,
    (_, fraction: string | undefined) => `.${(fraction ?? "").slice(0, 3).padEnd(3, "0")}Z`,
  );
  if (new Date(value).toISOString() !== normalized) invalidResponse();
  return value;
}

/** Whether two of GitHub's times are the same in the places both have. One may be given with fewer places than the other. */
export function sameGitHubTime(left: string, right: string): boolean {
  const [leftSecond, leftFraction = ""] = left.slice(0, -1).split(".");
  const [rightSecond, rightFraction = ""] = right.slice(0, -1).split(".");
  const places = Math.min(leftFraction.length, rightFraction.length);
  return leftSecond === rightSecond && leftFraction.slice(0, places) === rightFraction.slice(0, places);
}

function optionalTimestamp(value: unknown): string | null {
  return value === undefined || value === null ? null : timestamp(value);
}

function eventName(value: unknown): string {
  if (typeof value !== "string" || !/^[a-z][a-z_]{0,63}$/.test(value))
    invalidResponse();
  return value;
}

function optionalEventName(value: unknown): string | null {
  return value === undefined || value === null ? null : eventName(value);
}

function callbackUrl(value: unknown): string {
  if (typeof value !== "string" || value.length > 2048) invalidResponse();
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return invalidResponse();
  }
  if (
    url.protocol !== "https:" ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    /[\s\\]/.test(value)
  )
    invalidResponse();
  return value;
}

function repositoryName(value: unknown): string {
  if (
    typeof value !== "string" ||
    !/^[A-Za-z0-9][A-Za-z0-9-]{0,38}\/[A-Za-z0-9_.-]{1,100}$/.test(value) ||
    value.endsWith("/.") ||
    value.endsWith("/..")
  )
    invalidResponse();
  return value;
}

function cursorValue(value: unknown): string {
  if (typeof value !== "string" || !/^[A-Za-z0-9+/_=:-]{1,512}$/.test(value))
    invalidResponse();
  return value;
}

function nextCursor(link: string | null): string | null {
  if (!link) return null;
  if (link.length > 8192) invalidResponse();
  let next: string | null = null;
  for (const entry of link.split(",")) {
    const match = /^\s*<([^<>]+)>\s*;\s*rel="(next|prev|first|last)"\s*$/.exec(
      entry,
    );
    if (!match) invalidResponse();
    let url: URL;
    try {
      url = new URL(match[1]!);
    } catch {
      return invalidResponse();
    }
    if (
      url.origin !== "https://api.github.com" ||
      url.pathname !== "/app/hook/deliveries" ||
      url.username ||
      url.password ||
      url.hash ||
      [...url.searchParams.keys()].some(
        (key) => key !== "per_page" && key !== "cursor",
      ) ||
      url.searchParams.getAll("cursor").length !== 1 ||
      url.searchParams.getAll("per_page").length > 1 ||
      (url.searchParams.has("per_page") &&
        url.searchParams.get("per_page") !== "100")
    )
      invalidResponse();
    const cursor = cursorValue(url.searchParams.get("cursor"));
    if (match[2] === "next") {
      if (next !== null) invalidResponse();
      next = cursor;
    }
  }
  return next;
}

function retryDelay(headers: Headers): number | null {
  const retry = headers.get("retry-after");
  let delay: number | null = null;
  if (retry && /^\d{1,10}$/.test(retry)) delay = Number(retry) * 1000;
  else if (
    retry &&
    /^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), \d{2} [A-Z][a-z]{2} \d{4} \d{2}:\d{2}:\d{2} GMT$/.test(
      retry,
    ) &&
    Number.isFinite(Date.parse(retry))
  ) {
    delay = Math.max(0, Date.parse(retry) - Date.now());
  }
  const reset = headers.get("x-ratelimit-reset");
  if (
    headers.get("x-ratelimit-remaining") === "0" &&
    reset &&
    /^\d{1,12}$/.test(reset)
  ) {
    delay = Math.max(delay ?? 0, Number(reset) * 1000 - Date.now(), 0);
  }
  return delay === null ? null : Math.min(MAX_RETRY_DELAY_MS, delay);
}

async function readLosslessJson(
  response: Response,
  maxBytes: number,
  signal: AbortSignal,
): Promise<unknown> {
  const length = response.headers.get("content-length");
  if (length && (!/^\d{1,12}$/.test(length) || Number(length) > maxBytes)) {
    await response.body?.cancel().catch(() => undefined);
    invalidResponse();
  }
  const reader = response.body?.getReader();
  if (!reader) invalidResponse();
  const abort = () => {
    void reader.cancel().catch(() => undefined);
  };
  signal.addEventListener("abort", abort, { once: true });
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    while (true) {
      // A rejected read means the response never finished. Do not classify
      // that as a malformed document or retain the provider's exception.
      const chunk = await reader.read().catch(() => {
        throw new GitHubWebhookRecoveryError("github_webhook_recovery_transport");
      });
      if (chunk.done) break;
      size += chunk.value.byteLength;
      if (size > maxBytes) invalidResponse();
      chunks.push(chunk.value);
    }
    // Node >=24.11 (the repository's supported runtime) supplies context.source.
    // Never recover an unsafe ID from the already rounded numeric value.
    return JSON.parse(
      new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks)),
      (key: string, value: unknown, context?: { source?: string }) => {
        if (ID_KEYS.has(key) && typeof value === "number") {
          // The digits as they came. Whether they are an id is asked where one is used, not of rows and fields nobody reads.
          return typeof context?.source === "string" ? context.source : invalidResponse();
        }
        return value;
      },
    );
  } catch (error) {
    await reader.cancel().catch(() => undefined);
    if (error instanceof GitHubWebhookRecoveryError) throw error;
    return invalidResponse();
  } finally {
    signal.removeEventListener("abort", abort);
    reader.releaseLock();
  }
}

async function recoveryRequest<T>(input: {
  fetch: typeof globalThis.fetch;
  token: string;
  path: string;
  method?: "GET" | "POST" | "DELETE";
  body?: string;
  expectedStatus?: number;
  timeoutMs?: number;
  uncertainMutation?: boolean;
  project: (response: Response, signal: AbortSignal) => Promise<T>;
}): Promise<T> {
  if (
    !input.token ||
    input.token.length > 8192 ||
    /[^\x21-\x7e]/.test(input.token)
  ) {
    throw new GitHubWebhookRecoveryError(
      "github_webhook_recovery_invalid_input",
    );
  }
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      controller.abort();
      reject(
        new GitHubWebhookRecoveryError(
          "github_webhook_recovery_transport",
          null,
          null,
          input.uncertainMutation === true,
        ),
      );
    }, input.timeoutMs ?? 25_000);
  });
  try {
    return await Promise.race([
      timeout,
      (async () => {
        const response = await input.fetch(
          `https://api.github.com${input.path}`,
          {
            method: input.method ?? "GET",
            redirect: "error",
            signal: controller.signal,
            headers: {
              accept: "application/vnd.github+json",
              authorization: `Bearer ${input.token}`,
              "x-github-api-version": "2022-11-28",
              ...(input.body ? { "content-type": "application/json" } : {}),
            },
            ...(input.body ? { body: input.body } : {}),
          },
        );
        if (controller.signal.aborted) {
          await response.body?.cancel().catch(() => undefined);
          throw new GitHubWebhookRecoveryError(
            "github_webhook_recovery_transport",
            null,
            null,
            input.uncertainMutation === true,
          );
        }
        if (response.status !== (input.expectedStatus ?? 200)) {
          await response.body?.cancel().catch(() => undefined);
          throw new GitHubWebhookRecoveryError(
            "github_webhook_recovery_http",
            response.status,
            retryDelay(response.headers),
            input.uncertainMutation === true &&
              (response.status >= 500 || response.status === 408),
            callName(input.path),
          );
        }
        return input.project(response, controller.signal);
      })(),
    ]);
  } catch (error) {
    if (error instanceof GitHubWebhookRecoveryError) throw located(error, callName(input.path), null);
    throw new GitHubWebhookRecoveryError(
      "github_webhook_recovery_transport",
      null,
      null,
      input.uncertainMutation === true,
    );
  } finally {
    clearTimeout(timer);
  }
}

function deliveryGuid(value: unknown): string {
  if (typeof value !== "string" || !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i.test(value)) invalidResponse();
  return value.toLowerCase();
}

function flag(value: unknown): boolean {
  if (typeof value !== "boolean") invalidResponse();
  return value;
}

function deliveryStatus(value: unknown): number | null {
  if (value === null) return null;
  if (typeof value !== "number" || !Number.isInteger(value) || (value !== 0 && (value < 100 || value > 599))) invalidResponse();
  return value;
}

function deliveryMetadata(value: unknown): GitHubAppWebhookDelivery {
  const row = record(value);
  return {
    id: readField("id", () => decimalId(row.id)),
    guid: readField("guid", () => deliveryGuid(row.guid)),
    deliveredAt: readField("delivered_at", () => timestamp(row.delivered_at)),
    redelivery: readField("redelivery", () => flag(row.redelivery)),
    statusCode: readField("status_code", () => deliveryStatus(row.status_code)),
    event: readField("event", () => eventName(row.event)),
    action: readField("action", () => optionalEventName(row.action)),
    installationId: readField("installation_id", () => optionalId(row.installation_id)),
    repositoryId: readField("repository_id", () => optionalId(row.repository_id)),
    throttledAt: readField("throttled_at", () => optionalTimestamp(row.throttled_at)),
  };
}

/** The kinds a caller of the list looks for: comments to recover, and the ping that proves a new app's address. */
const LISTED_EVENTS = new Set(["issue_comment", "pull_request_review_comment", "ping"]);

/**
 * One entry of the list. The app may receive many other kinds, with names, actions and ids of other shapes. Nothing here uses
 * them, so such an entry counts only by its time, which moves the scan on; it must not make the comments unreadable.
 */
function listedDelivery(value: unknown): GitHubAppWebhookDelivery {
  const row = record(value);
  const event = readField("event", () => {
    if (typeof row.event !== "string") invalidResponse();
    return row.event;
  });
  if (LISTED_EVENTS.has(event)) return deliveryMetadata(row);
  return {
    id: "0", guid: "", deliveredAt: readField("delivered_at", () => timestamp(row.delivered_at)), redelivery: false, statusCode: null,
    event: "other", action: null, installationId: null, repositoryId: null, throttledAt: null,
  };
}

function commentNumber(
  value: unknown,
  fullName: string,
  kind: "issues" | "pulls",
): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== "string" || value.length > 2048) invalidResponse();
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    return invalidResponse();
  }
  const prefix = `/repos/${fullName}/${kind}/`;
  if (
    url.origin !== "https://api.github.com" ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    !url.pathname.toLowerCase().startsWith(prefix.toLowerCase())
  )
    invalidResponse();
  return decimalId(url.pathname.slice(prefix.length));
}

function commentMetadata(
  value: unknown,
  fullName: string,
): GitHubRecoveryComment {
  const row = record(value);
  const user = record(row.user);
  if (
    typeof row.body !== "string" ||
    typeof user.type !== "string" ||
    !["User", "Bot", "Organization", "Mannequin"].includes(user.type)
  )
    invalidResponse();
  return {
    id: decimalId(row.id),
    createdAt: timestamp(row.created_at),
    updatedAt: timestamp(row.updated_at),
    userId: decimalId(user.id),
    userType: user.type as GitHubRecoveryComment["userType"],
    bodySha256: createHash("sha256").update(row.body).digest("hex"),
    issueNumber: commentNumber(row.issue_url, fullName, "issues"),
    pullRequestNumber: commentNumber(row.pull_request_url, fullName, "pulls"),
  };
}

/** App JWT only. See https://docs.github.com/en/rest/apps/webhooks. No status
 * filter: successful sibling attempts must remain visible to the recovery gate. */
export async function listGitHubAppWebhookDeliveries(
  input: AppRequest & { cursor?: string | null },
): Promise<{
  deliveries: GitHubAppWebhookDelivery[];
  nextCursor: string | null;
}> {
  let cursor: string | null = null;
  if (input.cursor !== undefined && input.cursor !== null) {
    try {
      cursor = cursorValue(input.cursor);
    } catch {
      throw new GitHubWebhookRecoveryError(
        "github_webhook_recovery_invalid_input",
      );
    }
  }
  const url = new URL(GITHUB_DELIVERIES_URL);
  url.searchParams.set("per_page", "100");
  if (cursor !== null) url.searchParams.set("cursor", cursor);
  return recoveryRequest({
    ...input,
    token: input.appToken,
    path: `${url.pathname}${url.search}`,
    project: async (response, signal) => {
      const parsed = await readLosslessJson(
        response,
        MAX_DELIVERIES_BYTES,
        signal,
      );
      if (!Array.isArray(parsed) || parsed.length > 100) invalidResponse();
      return {
        deliveries: parsed.map(listedDelivery),
        nextCursor: readField("link", () => nextCursor(response.headers.get("link"))),
      };
    },
  });
}

export async function readGitHubAppWebhookConfig(
  input: AppRequest,
): Promise<GitHubAppWebhookConfig> {
  return recoveryRequest({
    ...input,
    token: input.appToken,
    path: "/app/hook/config",
    project: async (response, signal) => {
      const config = record(
        await readLosslessJson(response, MAX_CONFIG_RESPONSE_BYTES, signal),
      );
      if (
        (config.content_type !== "json" && config.content_type !== "form") ||
        !["0", "1", 0, 1].includes(config.insecure_ssl as string | number)
      )
        invalidResponse();
      return {
        url: readField("url", () => callbackUrl(config.url)),
        contentType: config.content_type,
        insecureSsl: String(config.insecure_ssl) as "0" | "1",
      };
    },
  });
}

export async function getGitHubAppWebhookDelivery(
  input: AppRequest & { deliveryId: string },
): Promise<GitHubAppWebhookDeliveryDetail> {
  const id = inputId(input.deliveryId);
  return recoveryRequest({
    ...input,
    token: input.appToken,
    path: `/app/hook/deliveries/${id}`,
    project: async (response, signal) => {
      const row = record(
        await readLosslessJson(response, MAX_DETAIL_BYTES, signal),
      );
      const metadata = deliveryMetadata(row);
      if (metadata.id !== id) invalidResponse();
      const payload = record(record(row.request).payload);
      const nestedId = (key: string) =>
        payload[key] == null ? null : optionalId(record(payload[key]).id);
      const nestedNumber = (key: string) =>
        payload[key] == null ? null : optionalId(record(payload[key]).number);
      const fullName =
        payload.repository == null
          ? null
          : repositoryName(record(payload.repository).full_name);
      if (payload.comment != null && fullName === null) invalidResponse();
      return {
        ...metadata,
        url: callbackUrl(row.url),
        payload: {
          action: optionalEventName(payload.action),
          installationId: nestedId("installation"),
          repositoryId: nestedId("repository"),
          repositoryFullName: fullName,
          issueId: nestedId("issue"),
          issueNumber: nestedNumber("issue"),
          pullRequestId: nestedId("pull_request"),
          pullRequestNumber: nestedNumber("pull_request"),
          comment:
            payload.comment == null
              ? null
              : commentMetadata(payload.comment, fullName!),
          senderId: nestedId("sender"),
        },
      };
    },
  });
}

/** Never retry here: a transport error can follow an accepted remote mutation. */
export async function requestGitHubAppWebhookRedelivery(
  input: AppRequest & { deliveryId: string },
): Promise<{ accepted: true }> {
  const id = inputId(input.deliveryId);
  return recoveryRequest({
    ...input,
    token: input.appToken,
    path: `/app/hook/deliveries/${id}/attempts`,
    method: "POST",
    expectedStatus: 202,
    uncertainMutation: true,
    project: async (response) => {
      await response.body?.cancel().catch(() => undefined);
      return { accepted: true };
    },
  });
}

/** Mint a read-only, single-repository token, inspect one exact comment, then
 * revoke. See the official Apps token and Issues/Pulls comment REST endpoints.
 * No installation token or comment text crosses this helper's return boundary. */
export async function getGitHubRecoveryComment(
  input: AppRequest & {
    installationId: string;
    repositoryFullName: string;
    event: "issue_comment" | "pull_request_review_comment";
    commentId: string;
  },
): Promise<GitHubRecoveryComment> {
  const id = inputId(input.commentId);
  const installationId = inputId(input.installationId);
  let fullName: string;
  try {
    fullName = repositoryName(input.repositoryFullName);
  } catch {
    throw new GitHubWebhookRecoveryError(
      "github_webhook_recovery_invalid_input",
    );
  }
  if (
    input.event !== "issue_comment" &&
    input.event !== "pull_request_review_comment"
  ) {
    throw new GitHubWebhookRecoveryError(
      "github_webhook_recovery_invalid_input",
    );
  }
  const token = await recoveryRequest({
    ...input,
    token: input.appToken,
    path: `/app/installations/${installationId}/access_tokens`,
    method: "POST",
    expectedStatus: 201,
    timeoutMs: 10_000,
    body: JSON.stringify({
      repositories: [fullName.split("/")[1]],
      permissions: { issues: "read", pull_requests: "read" },
    }),
    project: async (response, signal) => {
      const row = record(await readLosslessJson(response, 16_384, signal));
      if (
        typeof row.token !== "string" ||
        !/^[\x21-\x7e]{1,8192}$/.test(row.token)
      )
        invalidResponse();
      return row.token;
    },
  });
  try {
    const kind = input.event === "issue_comment" ? "issues" : "pulls";
    return await recoveryRequest({
      ...input,
      token,
      path: `/repos/${fullName}/${kind}/comments/${id}`,
      timeoutMs: 10_000,
      project: async (response, signal) => {
        const comment = commentMetadata(
          await readLosslessJson(response, MAX_DETAIL_BYTES, signal),
          fullName,
        );
        if (
          comment.id !== id ||
          (kind === "issues"
            ? comment.issueNumber
            : comment.pullRequestNumber) === null
        )
          invalidResponse();
        return comment;
      },
    });
  } finally {
    await recoveryRequest({
      ...input,
      token,
      path: "/installation/token",
      method: "DELETE",
      expectedStatus: 204,
      timeoutMs: 2_000,
      project: async (response) => {
        await response.body?.cancel().catch(() => undefined);
      },
    }).catch(() => undefined);
  }
}

/**
 * Reconcile an already-owned App's callback, not its installation or permissions.
 * A successful PATCH is configuration evidence only, never a signed ping or a
 * successful chat round trip. See https://docs.github.com/en/rest/apps/webhooks.
 */
export async function resyncGitHubAppWebhook(input: {
  fetch: typeof globalThis.fetch;
  appToken: string;
  webhookUrl: string;
  webhookSecret: string;
}): Promise<void> {
  const webhookUrl = new URL(input.webhookUrl);
  if (
    webhookUrl.protocol !== "https:" ||
    webhookUrl.username ||
    webhookUrl.password ||
    webhookUrl.search ||
    webhookUrl.hash ||
    !input.webhookSecret
  ) {
    throw new Error("GitHub webhook configuration is incomplete");
  }

  let response: Response;
  try {
    response = await input.fetch(GITHUB_APP_WEBHOOK_CONFIG_URL, {
      method: "PATCH",
      redirect: "error",
      signal: AbortSignal.timeout(25_000),
      headers: {
        accept: "application/vnd.github+json",
        authorization: `Bearer ${input.appToken}`,
        "content-type": "application/json",
        "x-github-api-version": "2022-11-28",
      },
      body: JSON.stringify({
        url: input.webhookUrl,
        content_type: "json",
        insecure_ssl: "0",
        secret: input.webhookSecret,
      }),
    });
  } catch {
    // A fetch error can embed request bodies, headers, or a proxy response.
    // Keep it out of endpoint health, the audit log, and the board response.
    throw new Error(
      "GitHub webhook configuration could not be confirmed. Reconnect to retry; repository access was not changed.",
    );
  }
  if (response.status !== 200) {
    await response.body?.cancel().catch(() => undefined);
    throw new Error(
      `GitHub could not update this App's webhook (HTTP ${response.status}). Check that the App is active and reconnect.`,
    );
  }

  // GitHub can echo a masked secret and provider error bodies are untrusted.
  // Read a bounded response and return no provider body to callers or logs.
  let config: Record<string, unknown>;
  const reader = response.body?.getReader();
  try {
    if (!reader) throw new Error("Missing webhook configuration response");
    const chunks: Uint8Array[] = [];
    let size = 0;
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) break;
      size += chunk.value.byteLength;
      if (size > MAX_CONFIG_RESPONSE_BYTES) {
        throw new Error("Oversized webhook configuration response");
      }
      chunks.push(chunk.value);
    }
    const parsed: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error("Invalid webhook configuration response");
    }
    config = parsed as Record<string, unknown>;
  } catch {
    await reader?.cancel().catch(() => undefined);
    throw new Error(
      "GitHub returned an unreadable webhook configuration. Reconnect to confirm the callback settings.",
    );
  } finally {
    reader?.releaseLock();
  }
  if (
    config.url !== input.webhookUrl ||
    config.content_type !== "json" ||
    (config.insecure_ssl !== "0" && config.insecure_ssl !== 0)
  ) {
    throw new Error(
      "GitHub did not confirm the expected secure Paperclip webhook. Reconnect to retry.",
    );
  }
}
