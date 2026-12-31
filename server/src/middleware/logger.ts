import pino from "pino";
import { newPrivateRootsDisabled } from "../services/new-private-root.js";
import { postgresErrorCode } from "../services/transient-lock-contention.js";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { Logger } from "pino";
import { pinoHttp } from "pino-http";
import { HTTP_LOG_REDACT_PATHS, redactCredentialHeaders } from "./http-log-redaction.js";
import {
  isPrivateWebhookHttpRequest,
  isSecretSensitiveHttpRequest,
  isPrivateAgentCommentaryHttpRequest,
  isPrivateAgentObservabilityHttpRequest,
  isPrivateMuseHttpRequest,
  isPrivateDotPrincipalHttpRequest,
  isPrivateToolCallHttpRequest,
  isPrivateChatMessageHttpRequest,
  isPluginBridgeHttpRequest,
  shouldSilenceHttpSuccessLog,
  isPrivatePersonTextHttpRequest,
  isPrivateWorkHttpRequest,
  isPrivatePrimaryAgentLinkHttpRequest,
  primaryAgentLinkLogUrl,
} from "./http-log-policy.js";
import {
  redactSensitive,
  stripSecretBearingUrlParts,
} from "./redact-sensitive.js";
import { boundedErrorSerializer } from "../lib/bounded-log.js";

const sharedOpts = {
  translateTime: "SYS:HH:MM:ss",
  ignore: "pid,hostname",
  singleLine: true,
};

const isProduction = process.env.NODE_ENV === "production";

// One pretty-print transport per process, even when this module is evaluated
// more than once.
//
// `pino.transport` spawns a worker thread (thread-stream) and hands back no
// handle this module could close, so every extra evaluation leaks one worker
// thread, one MessagePort and that worker's whole V8 isolate for the life of
// the process. A server process evaluates this module once, so the cache is
// inert in production. The server test suites do not: 46 files under
// `server/src/__tests__` call `vi.resetModules()` in `beforeEach` and then
// re-import a module that reaches this one, so the module is evaluated once
// per test and a 50-test suite ends holding 50 live worker threads.
//
// Measured cost of the leak: 400 transports in one process reach 407 threads
// and 1.68 GB RSS, so a 50-test suite carries roughly 280 MB of dead workers.
// `server/vitest.config.ts` pins `maxWorkers: 1`, so those suites run one at a
// time on one runner and each pays the whole cost.
//
// The cache lives on `globalThis` on purpose: a module-scoped variable is
// discarded by the very module-registry reset this guards against.
const PRETTY_TRANSPORT_KEY = "__paperclipPinoPrettyTransport";
type PrettyTransportCache = {
  [PRETTY_TRANSPORT_KEY]?: ReturnType<typeof pino.transport>;
};

/**
 * The process's one pretty-print transport, created on first use. See the note
 * above for why it is cached rather than built per module evaluation.
 */
function prettyTransport() {
  const cache = globalThis as typeof globalThis & PrettyTransportCache;
  cache[PRETTY_TRANSPORT_KEY] ??= pino.transport({
    target: "pino-pretty",
    options: {
      ...sharedOpts,
      ignore: "pid,hostname,req,res,responseTime",
      colorize: true,
      destination: 1,
    },
  });
  return cache[PRETTY_TRANSPORT_KEY];
}

// An error that defines bounded log fields is logged by them alone, never by its
// message, fields or cause. Any other error gets pino's standard error serializer
// unchanged: its message, stack, causes and every own enumerable field. That
// serializer is not bounded.
// Read pino's serializer when an error is logged, not when this module loads.
// With tasks.privacy set, a database error is logged without its words: it quotes the values of the failed statement, such
// as a task's title, and work after a request (a run's summary of its task) logs it too.
const errorSerializer = boundedErrorSerializer((error: unknown) => {
  if (!isDatabaseError(error) || !newPrivateRootsDisabled()) return pino.stdSerializers.err(error as Error);
  const { name, ...rest } = contentFreeErrorCause(error);
  return { type: name, message: "Database request failed", ...rest };
});

function isDatabaseError(error: unknown): boolean {
  for (let value = error, depth = 0; value && typeof value === "object" && depth < 4; depth += 1) {
    const { name, message, cause } = value as { name?: unknown; message?: unknown; cause?: unknown };
    if (name === "PostgresError" || (typeof message === "string" && message.includes("Failed query:"))) return true;
    value = cause;
  }
  return false;
}

export const logger = isProduction
  ? pino({
      level: process.env.PAPERCLIP_LOG_LEVEL?.trim() || "info",
      redact: [...HTTP_LOG_REDACT_PATHS],
      serializers: { err: errorSerializer },
    })
  : pino(
      {
        level: process.env.PAPERCLIP_LOG_LEVEL?.trim() || "debug",
        redact: [...HTTP_LOG_REDACT_PATHS],
        serializers: { err: errorSerializer },
      },
      prettyTransport(),
    );

function requestClassificationUrl(req: {
  originalUrl?: unknown;
  url?: unknown;
}): string | undefined {
  return typeof req.originalUrl === "string"
    ? req.originalUrl
    : typeof req.url === "string"
      ? req.url
      : undefined;
}

function isPrivateWebhook(req: {
  method?: string;
  originalUrl?: unknown;
  url?: unknown;
}) {
  return isPrivateWebhookHttpRequest(
    req.method,
    requestClassificationUrl(req),
  );
}

function privateWebhookLogUrl(url: unknown) {
  return typeof url === "string" && /\/routine-triggers\/public(?:\/|$)/i.test(url)
    ? "/api/routine-triggers/public/:publicId/fire"
    : "/api/chat-webhooks/:publicId/:provider";
}

function requestLogUrl(req: {
  method?: string;
  originalUrl?: unknown;
  url?: unknown;
}) {
  if(isPrivateDotPrincipalHttpRequest(requestClassificationUrl(req)))return "/mcp/runner/oauth/cloud-principal";
  if(isPrivateMuseHttpRequest(requestClassificationUrl(req)))return "/api/muse/:protocol";
  if (isPrivateAgentObservabilityHttpRequest(requestClassificationUrl(req))) return "/api/companies/:companyId/observability";
  if (isPrivatePrimaryAgentLinkHttpRequest(requestClassificationUrl(req))) return primaryAgentLinkLogUrl(requestClassificationUrl(req));
  return isPrivateWebhook(req)
    ? privateWebhookLogUrl(requestClassificationUrl(req))
    : stripSecretBearingUrlParts(typeof req.url === "string" ? req.url : "");
}

function abortedRequestMessage(req: IncomingMessage, res: ServerResponse) {
  if (!req.readableAborted && res.writableFinished) return null;
  return `${req.method} ${requestLogUrl(req)} — request aborted${res.headersSent ? " during response" : " before response"}`;
}

/** A V8 stack frame line: "at <function> (<file>:<line>:<column>)" or "at <file>:<line>:<column>". */
const STACK_FRAME = /^\s+at (?:[^\s()][^()]* \([^()]+:\d+:\d+\)|[^\s()][^()]*:\d+:\d+)$/;

/**
 * An error's root cause without its message: its type, its code and its stack frames (the stack's first line, which
 * repeats the message, is dropped). For failures whose message may quote what a person wrote.
 */
function contentFreeErrorCause(error: unknown): { name: string; code?: string | number; stack?: string } {
  if (!error || typeof error !== "object") return { name: "Error" };
  const record = error as { name?: unknown; message?: unknown; code?: unknown; stack?: unknown };
  const name = typeof record.name === "string" && record.name ? record.name : "Error";
  const code = typeof record.code === "string" || typeof record.code === "number" ? record.code
    : newPrivateRootsDisabled() ? postgresErrorCode(error) ?? undefined : undefined;
  // The frames come only from what follows the stack's exact "<name>: <message>" header. A message can span lines
  // (a database error quotes its bound parameters, such as a comment's text) and a line of it can even look like a
  // frame, so a stack that does not start with that exact header keeps no frames at all. A cause gives only a database code.
  const message = typeof record.message === "string" ? record.message : "";
  const header = message ? `${name}: ${message}` : name;
  let frames = "";
  if (typeof record.stack === "string" && record.stack.startsWith(header)) {
    const rest = record.stack.slice(header.length);
    if (rest.startsWith("\n")) {
      frames = rest.slice(1).split("\n").filter((line) => STACK_FRAME.test(line)).slice(0, 25).join("\n");
    }
  }
  return { name, ...(code !== undefined ? { code } : {}), ...(frames ? { stack: frames } : {}) };
}

// The SDK can repeat a database message in an event, a rejected promise or a session
// callback, including in a nested stack. Keep the plugin's own words before the query.
function withoutQueryText(value: string): string {
  const start = value.indexOf("Failed query:");
  return start === -1 ? value : value.slice(0, start) + "Failed query: [REDACTED]";
}

function cleanWorkerField(value: unknown): unknown {
  if (typeof value === "string") return withoutQueryText(value);
  if (Array.isArray(value)) return value.map(cleanWorkerField);
  if (!value || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, cleanWorkerField(item)]));
}

/** Only change what goes to the server log, never the worker's error reply or job result. */
export function logPluginMessage(log: Logger, fields: Record<string, unknown>, message: string, workerLevel?: string) {
  const level = workerLevel === "warn" || workerLevel === "debug" || workerLevel === "error"
    ? workerLevel : workerLevel === undefined ? "error" : "info";
  if (!newPrivateRootsDisabled()) return log[level](fields, message);
  if (workerLevel !== undefined) {
    return log[level](cleanWorkerField(fields) as Record<string, unknown>, withoutQueryText(message));
  }
  const { err, ...context } = fields;
  log.error({ ...context, errorContext: contentFreeErrorCause(err) }, message);
}

/**
 * A failed plugin call without its error's words: the kind of error, and which call of which plugin it was. The caller
 * chooses the action or data key, so a key that does not look like a name is left out.
 */
function pluginBridgeErrorContext(error: { details?: unknown }) {
  const details = (error.details ?? {}) as Record<string, unknown>;
  const names = ["pluginId", "pluginKey", "bridgeMethod", "actionKey", "dataKey", "bridgeCode"].flatMap((field) => {
    const value = details[field];
    return typeof value === "string" ? [[field, /^[\w.:-]{1,100}$/.test(value) ? value : "[REDACTED]"]] : [];
  });
  return { ...contentFreeErrorCause(error), ...(names.length ? { details: Object.fromEntries(names) } : {}) };
}

/** The same as an Error, for a sink that takes one: its type, code and frames under a fixed message. */
export function contentFreeError(error: unknown): Error {
  const cause = contentFreeErrorCause(error);
  const bare = Object.assign(new Error("Request failed"), cause.code !== undefined ? { code: cause.code } : {});
  bare.name = cause.name;
  bare.stack = `${cause.name}: Request failed${cause.stack ? `\n${cause.stack}` : ""}`;
  return bare;
}

export function createHttpLogger(baseLogger: Logger) {
  return pinoHttp({
    logger: baseLogger,
    serializers: {
      err: errorSerializer,
      req(req: Record<string, unknown> & { url?: unknown }) {
        if (isPrivateAgentObservabilityHttpRequest(typeof req.url === "string" ? req.url : undefined)) {
          return { id: req.id, method: req.method, url: "/api/companies/:companyId/observability" };
        }
        // A closed projection: no headers (the link statement), no params, no body copies.
        if (isPrivatePrimaryAgentLinkHttpRequest(typeof req.url === "string" ? req.url : undefined)) {
          return { id: req.id, method: req.method, url: primaryAgentLinkLogUrl(req.url as string) };
        }
        if(isPrivateDotPrincipalHttpRequest(typeof req.url === "string" ? req.url : undefined))return {id:req.id,method:req.method,url:"/mcp/runner/oauth/cloud-principal"};
        if(isPrivateMuseHttpRequest(typeof req.url === "string" ? req.url : undefined))return {id:req.id,method:req.method,url:"/api/muse/:protocol"};
        if (isPrivateAgentCommentaryHttpRequest(typeof req.url === "string" ? req.url : undefined)) {
          return { id: req.id, method: req.method, url: stripSecretBearingUrlParts(req.url as string) };
        }
        if (
          isPrivateWebhook({
            method: typeof req.method === "string" ? req.method : undefined,
            url: req.url,
          })
        ) {
          // pino's standard request serializer has already selected originalUrl.
          // A closed projection also excludes params, arbitrary headers and any
          // parser/SDK-added body copies, including Buffer numeric byte keys.
          return {
            id: req.id,
            method: req.method,
            url: privateWebhookLogUrl(req.url),
          };
        }
        const headers = req.headers as Record<string, unknown> | undefined;
        return {
          ...req,
          ...(headers ? { headers: {
            ...redactCredentialHeaders(headers),
            ...Object.fromEntries(["referer", "referrer"].filter(key => typeof headers[key] === "string")
              .map(key => [key, stripSecretBearingUrlParts(headers[key] as string)])),
          } } : {}),
          url:
            typeof req.url === "string"
              ? stripSecretBearingUrlParts(req.url)
              : req.url,
          // The URL policy intentionally drops all query parameters. The default
          // serializer also exposes the parsed query separately, so omit that
          // duplicate path instead of letting credentials bypass the URL scrub.
          query: undefined,
        };
      },
      res(
        res: Record<string, unknown> & {
          raw?: {
            req?: { method?: string; originalUrl?: unknown; url?: unknown };
          };
        },
      ) {
        // A provider error may also be reflected in response headers. Keep the
        // same content-free contract on both sides of a webhook request.
        return res.raw?.req && (isPrivateWebhook(res.raw.req) || isPrivateMuseHttpRequest(requestClassificationUrl(res.raw.req)) || isPrivateDotPrincipalHttpRequest(requestClassificationUrl(res.raw.req)) || isPrivateAgentCommentaryHttpRequest(requestClassificationUrl(res.raw.req)) || isPrivateAgentObservabilityHttpRequest(requestClassificationUrl(res.raw.req)))
          ? { statusCode: res.statusCode }
          : res.headers && typeof res.headers === "object"
            ? { ...res, headers: redactCredentialHeaders(res.headers as Record<string, unknown>) }
            : res;
      },
    },
    customLogLevel(_req, res, err) {
      if (err || (res as ServerResponse & { err?: unknown }).err || res.statusCode >= 500) return "error";
      if (_req.readableAborted || !res.writableFinished) return "warn";
      // Match on the full request path: inside a mounted router req.url is
      // router-relative when the response finishes (/api/x is seen as /x).
      if (shouldSilenceHttpSuccessLog(_req.method, requestClassificationUrl(_req), res.statusCode)) {
        return "silent";
      }
      if (res.statusCode >= 400) return "warn";
      return "info";
    },
    customSuccessMessage(req, res) {
      return abortedRequestMessage(req, res) ?? `${req.method} ${requestLogUrl(req)} ${res.statusCode}`;
    },
    customErrorMessage(req, res, err) {
      const abortedMessage = abortedRequestMessage(req, res);
      if (abortedMessage) return abortedMessage;
      if (
        isSecretSensitiveHttpRequest(req.method, requestClassificationUrl(req))
        || isPrivatePersonTextHttpRequest(req.method, requestClassificationUrl(req))
        || isPrivateChatMessageHttpRequest(requestClassificationUrl(req))
        || isPrivatePrimaryAgentLinkHttpRequest(requestClassificationUrl(req))
        || isPluginBridgeHttpRequest(req.method, requestClassificationUrl(req))
      ) {
        return `${req.method} ${requestLogUrl(req)} ${res.statusCode} — request failed`;
      }
      const ctx = (res as any).__errorContext;
      const errMsg =
        ctx?.error?.message ||
        err?.message ||
        (res as any).err?.message ||
        "unknown error";
      return `${req.method} ${stripSecretBearingUrlParts(req.url ?? "")} ${res.statusCode} — ${errMsg}`;
    },
    customErrorObject(req, _res, _err, value) {
      if (isPrivateAgentObservabilityHttpRequest(requestClassificationUrl(req))) {
        return { ...value, err: { type: "Error", message: "Agent observability request failed" } };
      }
      if(isPrivateDotPrincipalHttpRequest(requestClassificationUrl(req)))return {...value,err:{type:"Error",message:"Dot principal request failed"}};
      if (isPrivateMuseHttpRequest(requestClassificationUrl(req)))return {...value,err:{type:"Error",message:"External agent request failed"}};
      if (isPrivateAgentCommentaryHttpRequest(requestClassificationUrl(req))) {
        return { ...value, err: { type: "Error", message: "Feedback request failed" } };
      }
      if (isPrivateChatMessageHttpRequest(requestClassificationUrl(req))) {
        return { ...value, err: { type: "Error", message: "Chat message request failed" } };
      }
      if (isPrivatePersonTextHttpRequest(req.method, requestClassificationUrl(req))
        || isPrivatePrimaryAgentLinkHttpRequest(requestClassificationUrl(req))
        || isPluginBridgeHttpRequest(req.method, requestClassificationUrl(req))) {
        // An Error, so the logger's error serializer keeps its stack and code; its message and stack header are generic.
        return { ...value, err: contentFreeError(_err ?? (_res as any).err) };
      }
      // pino-http serializes res.err independently of customProps/errorContext.
      // Do not rely on a particular error handler having sanitized an SDK Error.
      return isPrivateWebhook(req)
        ? {
            ...value,
            err: { type: "Error", message: "Chat webhook request failed" },
          }
        : value;
    },
    customProps(req, res) {
      if (res.statusCode >= 400) {
        const ctx = (res as any).__errorContext;
        if (/^\/mcp\/(?:oauth|paperclip)(?:\/|$)/.test(requestClassificationUrl(req) ?? "")) {
          return { reqBody: "[REDACTED]", ...(ctx ? { errorContext: { name: "Error" } } : {}) };
        }
        if (isPrivateWebhook(req) || isPrivateMuseHttpRequest(requestClassificationUrl(req)) || isPrivateDotPrincipalHttpRequest(requestClassificationUrl(req)) || isPrivateAgentCommentaryHttpRequest(requestClassificationUrl(req)) || isPrivateAgentObservabilityHttpRequest(requestClassificationUrl(req))
          || isPrivatePrimaryAgentLinkHttpRequest(requestClassificationUrl(req))
          || isPrivatePersonTextHttpRequest(req.method, requestClassificationUrl(req))
          || isPrivateChatMessageHttpRequest(requestClassificationUrl(req))) {
          // Omit, rather than recursively redact, the entire provider payload.
          // This applies equally before/after parsing and with/without context.
          return {
            reqBody: "[REDACTED]",
            ...(ctx || (res as any).err
              ? {
                  // A server fault on a person-text route keeps its root cause (type, code, stack frames), never
                  // its message, which may quote what the person wrote.
                  errorContext: res.statusCode >= 500 && (isPrivatePersonTextHttpRequest(req.method, requestClassificationUrl(req))
                    || isPrivatePrimaryAgentLinkHttpRequest(requestClassificationUrl(req)))
                    ? contentFreeErrorCause((res as any).err ?? ctx?.error)
                    : { name: "Error" },
                }
              : {}),
          };
        }
        // Stays below the branch above: with tasks.privacy set, a plugin call is logged there, without these names.
        if (ctx && res.statusCode >= 500 && isPluginBridgeHttpRequest(req.method, requestClassificationUrl(req))) {
          return { reqBody: "[REDACTED]", errorContext: pluginBridgeErrorContext(ctx.error) };
        }
        const toolCall = isPrivateToolCallHttpRequest(requestClassificationUrl(req));
        const hideBody = toolCall || isPrivateWorkHttpRequest(req.method, requestClassificationUrl(req));
        if (ctx) {
          const secretSensitiveRoute = isSecretSensitiveHttpRequest(
            req.method,
            requestClassificationUrl(req),
          );
          return {
            // Provider SDK and validation errors sometimes echo the supplied
            // credential in their prose. Keep only a non-sensitive type marker
            // for setup routes; the status, route, and redacted body remain.
            errorContext: secretSensitiveRoute
              ? { name: "Error" }
              : redactSensitive(ctx.error),
            reqBody: hideBody ? "[REDACTED]" : redactSensitive(ctx.reqBody),
            reqParams: redactSensitive(ctx.reqParams),
            ...(toolCall && (req as any).route?.path ? { routePath: (req as any).route.path } : {}),
          };
        }
        const props: Record<string, unknown> = {};
        const { body, params } = req as any;
        if (hideBody) {
          props.reqBody = "[REDACTED]";
        } else if (body && typeof body === "object" && Object.keys(body).length > 0) {
          props.reqBody = redactSensitive(body);
        }
        if (
          params &&
          typeof params === "object" &&
          Object.keys(params).length > 0
        ) {
          props.reqParams = redactSensitive(params);
        }
        if ((req as any).route?.path) {
          props.routePath = (req as any).route.path;
        }
        return props;
      }
      return {};
    },
  });
}

export const httpLogger = createHttpLogger(logger);
