import { newPrivateRootsDisabled } from "../services/new-private-root.js";

const SILENCED_SUCCESS_METHODS = new Set(["GET", "HEAD"]);

const SILENCED_SUCCESS_API_PATHS = [
  /^\/api\/muse\/v1\/signal$/i,
  /^\/api\/health(?:\/|$)/,
  /^\/api\/companies\/[^/]+\/activity(?:\/|$)/,
  /^\/api\/companies\/[^/]+\/dashboard(?:\/|$)/,
  /^\/api\/companies\/[^/]+\/heartbeat-runs(?:\/|$)/,
  /^\/api\/companies\/[^/]+\/live-runs(?:\/|$)/,
  /^\/api\/companies\/[^/]+\/sidebar-badges(?:\/|$)/,
  /^\/api\/heartbeat-runs\/[^/]+\/log(?:\/|$)/,
];

const SILENCED_SUCCESS_STATIC_PREFIXES = [
  "/@fs/",
  "/@id/",
  "/@react-refresh",
  "/@vite/",
  "/_plugins/",
  "/assets/",
  "/node_modules/",
  "/src/",
];

const SILENCED_SUCCESS_STATIC_PATHS = new Set([
  "/",
  "/index.html",
  "/favicon.ico",
  "/site.webmanifest",
  "/sw.js",
]);

function normalizePath(url: string): string {
  const trimmed = url.trim();
  if (trimmed.length === 0) return "/";
  const pathname = trimmed.split("?")[0]?.trim() ?? "/";
  return pathname.length > 0 ? pathname : "/";
}

/**
 * A fixed label for the policy branch that made a request secret-sensitive.
 * Labels come from this closed list, never from the request URL.
 */
export type SecretSensitiveRouteFamily =
  | "person_text"
  | "ephemeral_enrollment"
  | "provider_webhook"
  | "muse"
  | "mcp_files"
  | "agent_commentary"
  | "agent_observability"
  | "mcp_runner"
  | "agent_avatar"
  | "chat_slack_oauth"
  | "chat_endpoint_slack"
  | "voice_sessions"
  | "mcp_oauth"
  | "api_mcp"
  | "chat_endpoint_setup"
  | "environment_write"
  | "local_ai_login_code";

const SECRET_SENSITIVE_HTTP_PATHS: ReadonlyArray<readonly [SecretSensitiveRouteFamily, RegExp]> = [
  ["voice_sessions", /^\/api\/companies\/[^/]+\/voice-sessions(?:\/|$)/],
  ["mcp_oauth", /^\/mcp\/(?:oauth|paperclip)(?:\/|$)/],
  ["api_mcp", /^\/api\/mcp(?:\/|$)/],
  ["chat_endpoint_setup", /^\/api\/chat-endpoints\/[^/]+\/setup(?:-secret)?(?:\/|$)/],
  // An environment's variables are plain values under caller-chosen names, bound into JSONB: a database error's message
  // and fields repeat them, and so can a provider's. Named-field redaction cannot cover those, so the route's failure
  // logs carry generic error metadata (the error handler wraps the error pino-http serializes as `res.err`).
  ["environment_write", /^\/api\/(?:companies\/[^/]+\/)?environments(?:\/|$)/],
];
const SECRET_SENSITIVE_HTTP_METHODS = new Set(["POST", "PUT", "PATCH"]);

/** Free-form agent feedback must never be copied into HTTP diagnostics. */
export function isPrivateAgentCommentaryHttpRequest(url: string | undefined): boolean {
  if (!url) return false;
  // Express routes are case-insensitive and also accept absolute-form URLs.
  const pathname = normalizePath(url).replace(/^https?:\/\/[^/]*/i, "");
  return /^\/api\/companies\/[^/]+\/agent-commentary(?:\/|$)/i.test(pathname);
}

/**
 * Write routes whose bodies carry text a person wrote (a message, a title, a decision or approval note, a reason, a
 * schedule's message) and that the primary-agent read-only rule can refuse: every write under an issue (a person's
 * chat with their primary agent is an issue), approvals, decisions, attention actions, headless queue events and
 * schedules. A failed request on them must not copy that text, or who it concerned, into HTTP diagnostics, as agent
 * feedback is not.
 */
const PERSON_TEXT_HTTP_PATHS = [
  /^\/api\/issues\/[^/]+\/./i,
  /^\/api\/approvals\/[^/]+\/(?:approve|reject|request-revision|cancel|resubmit|comments)\/?$/i,
  /^\/api\/companies\/[^/]+\/approvals\/?$/i,
  /^\/api\/companies\/[^/]+\/attention(?:\/|$)/i,
  /^\/api\/decisions\/[^/]+\/(?:decide|dismiss|cancel)\/?$/i,
  /^\/api\/companies\/[^/]+\/schedules(?:\/|$)/i,
  /^\/api\/companies\/[^/]+\/channels\/posts\/?$/i,
  /^\/api\/companies\/[^/]+\/issues\/batch\/?$/i,
  // An onboarding seed and company imports carry a company's mission, its agents' instructions and first tasks.
  /^\/api\/companies\/[^/]+\/onboarding-seed\/?$/i,
  /^\/api\/companies\/import(?:\/|$)/i,
  /^\/api\/companies\/[^/]+\/imports(?:\/|$)/i,
];

/** Collection and plugin writes that can carry a private-work request. */
const PRIVATE_WORK_HTTP_PATHS = [
  /^\/api\/companies\/[^/]+\/(?:issues|projects|channels)\/?$/i,
  /^\/api\/projects\/[^/]+\/?$/i,
  /^\/api\/companies\/[^/]+\/(?:responsibility-dashboard\/conversation|skills\/[^/]+\/test-runs|records\/[^/]+\/reviews\/request)\/?$/i,
  /^\/api\/responsibilities\/[^/]+\/(?:bar-conversation|status-report\/request)\/?$/i,
  /^\/api\/plugins\/(?:tools\/execute|[^/]+\/(?:bridge\/(?:data|action)|(?:data|actions|webhooks)\/[^/]+|api(?:\/.*)?))\/?$/i,
];

/**
 * Calls a plugin's page makes to its worker. The worker's error is the plugin's own text and can quote what a person
 * wrote or said, so the log keeps the plugin, the name of the call and the kind of error, never the error's words.
 */
const PLUGIN_BRIDGE_HTTP_PATH = /^\/api\/plugins\/[^/]+\/(?:bridge\/(?:data|action)|(?:data|actions)\/[^/]+)\/?$/i;

export function isPluginBridgeHttpRequest(method: string | undefined, url: string | undefined): boolean {
  if (!url || method?.toUpperCase() !== "POST") return false;
  return PLUGIN_BRIDGE_HTTP_PATH.test(normalizePath(url).replace(/^https?:\/\/[^/]*/i, ""));
}

export function isPrivateWorkHttpRequest(method: string | undefined, url: string | undefined): boolean {
  if (!url || !method || ["GET", "HEAD", "OPTIONS"].includes(method.toUpperCase())) return false;
  const pathname = normalizePath(url).replace(/^https?:\/\/[^/]*/i, "").split("?")[0] ?? "";
  return PRIVATE_WORK_HTTP_PATHS.some(pattern => pattern.test(pathname));
}

export function isPrivatePersonTextHttpRequest(method: string | undefined, url: string | undefined): boolean {
  if (!url || !method || ["GET", "HEAD", "OPTIONS"].includes(method.toUpperCase())) return false;
  // Express routes are case-insensitive and also accept absolute-form URLs.
  const pathname = normalizePath(url).replace(/^https?:\/\/[^/]*/i, "").split("?")[0] ?? "";
  // The issue itself: its update (title, description) and delete.
  if (/^\/api\/issues\/[^/]+\/?$/i.test(pathname)) return ["PATCH", "PUT", "DELETE"].includes(method.toUpperCase());
  return PERSON_TEXT_HTTP_PATHS.some((pattern) => pattern.test(pathname))
    || (PRIVATE_WORK_HTTP_PATHS.some(pattern => pattern.test(pathname)) && newPrivateRootsDisabled());
}

const TOOL_CALL_HTTP_PATHS = [
  /^\/api\/tool-gateway\/tools\/call\/?$/i,
  /^\/api\/tool-gateway\/gateways\/[^/]+\/mcp\/?$/i,
  /^\/mcp\/gateways\/[^/]+\/?$/i,
  /^\/mcp\/native-runs\/[^/]+\/?$/i,
  /^\/mcp\/runtime-tools\/?$/i,
  /^\/mcp\/runner\/?$/i,
  /^\/api\/mcp\/project-tools\/?$/i,
  /^\/api\/issues\/[^/]+\/mcp-app-views\/[^/]+\/tool-calls\/?$/i,
  /^\/api\/tool-connections\/[^/]+\/test-calls\/?$/i,
];

export function isPrivateToolCallHttpRequest(url: string | undefined): boolean {
  if (!url) return false;
  const pathname = normalizePath(url).replace(/^https?:\/\/[^/]*/i, "");
  return TOOL_CALL_HTTP_PATHS.some((pattern) => pattern.test(pathname));
}

const CHAT_MESSAGE_HTTP_PATHS = [
  /^\/api\/agents\/me\/chat\/messages\/?$/i,
  /^\/api\/board\/chat\/stream\/?$/i,
];

/**
 * A chat message is private until it is posted, and a failed send posted
 * nothing. Its failed-request log line keeps the route and status only: not
 * the body, and not an error text, which can quote it (a failed query's text
 * carries its parameters).
 */
export function isPrivateChatMessageHttpRequest(url: string | undefined): boolean {
  if (!url) return false;
  const pathname = normalizePath(url).replace(/^https?:\/\/[^/]*/i, "");
  return CHAT_MESSAGE_HTTP_PATHS.some((pattern) => pattern.test(pathname));
}

/**
 * Primary agent links: the exchange between servers (a signed statement and a message), and the admin and person
 * routes (people, companies and servers). Their headers, bodies and error text are never logged, on any method,
 * including validation failures: only the method, a fixed route name and the status.
 */
const PRIMARY_AGENT_LINK_HTTP_PATHS = [
  /^\/api\/primary-agent-link-exchange(?:\/|$)/i,
  /^\/api\/companies\/[^/]+\/primary-agent-links(?:\/|$)/i,
  /^\/api\/companies\/[^/]+\/primary-agent-account-links(?:\/|$)/i,
  /^\/api\/agents\/me\/primary-agent-links(?:\/|$)/i,
];

export function isPrivatePrimaryAgentLinkHttpRequest(url: string | undefined): boolean {
  if (!url) return false;
  const pathname = normalizePath(url).replace(/^https?:\/\/[^/]*/i, "").split("?")[0] ?? "";
  return PRIMARY_AGENT_LINK_HTTP_PATHS.some((pattern) => pattern.test(pathname));
}

/** The fixed name a private link request is logged under. */
export function primaryAgentLinkLogUrl(url: string | undefined): string {
  const pathname = normalizePath(url ?? "").replace(/^https?:\/\/[^/]*/i, "");
  if (/^\/api\/primary-agent-link-exchange/i.test(pathname)) return "/api/primary-agent-link-exchange";
  if (/^\/api\/agents\/me\//i.test(pathname)) return "/api/agents/me/primary-agent-links";
  if (/^\/api\/companies\/[^/]+\/primary-agent-account-links/i.test(pathname)) return "/api/companies/:companyId/primary-agent-account-links";
  return "/api/companies/:companyId/primary-agent-links";
}

/** Destination credentials stay private even on malformed settings requests. */
export function isPrivateAgentObservabilityHttpRequest(url: string | undefined): boolean {
  if (!url) return false;
  const pathname = normalizePath(url).replace(/^https?:\/\/[^/]*/i, "");
  return /^\/api\/companies\/[^/]+\/observability(?:\/|$)/i.test(pathname);
}

/** Muse OAuth and worker payloads stay private even on malformed/rejected paths. */
export function isPrivateMuseHttpRequest(url:string|undefined):boolean {
  if(!url)return false;
  let pathname=normalizePath(url).replace(/^https?:\/\/[^/]*/i, "");
  for(let depth=0;depth<4;depth++) {
    if(/^\/api\/muse(?:\/|$)/i.test(pathname) || /^\/api\/companies\/[^/]+\/(?:muse-invitations|agents\/[^/]+\/muse-binding)(?:\/|$)/i.test(pathname))return true;
    try {const decoded=decodeURIComponent(pathname);if(decoded===pathname)break;pathname=decoded;} catch {break;}
  }
  return false;
}

/** Provider payloads are private even when a method/signature is rejected. */
export function isPrivateWebhookHttpRequest(
  method: string | undefined,
  url: string | undefined,
): boolean {
  if (!method || !url) return false;
  let pathname = normalizePath(url);
  if (/^https?:\/\//i.test(pathname)) {
    // Do not let URL dot-segment normalization erase an explicitly supplied
    // ingress namespace on a malformed absolute-form callback.
    const rawPath = pathname.replace(/^https?:\/\/[^/]*/i, "");
    if (/^\/api\/(?:chat-webhooks|voice-webhooks|routine-triggers\/public)(?:\/|$)/i.test(rawPath)) return true;
    try {
      pathname = new URL(url).pathname;
    } catch {
      return false;
    }
  }
  // This namespace is reserved for provider ingress, including malformed or
  // unknown callback paths. Rejecting a route must not make its payload public.
  return /^\/api\/(?:chat-webhooks|voice-webhooks|routine-triggers\/public)(?:\/|$)/i.test(pathname);
}

export function isPrivateDotPrincipalHttpRequest(url: string | undefined): boolean {
  if (!url) return false;
  let pathname = normalizePath(url).replace(/^https?:\/\/[^/]*/i, "");
  for (let depth = 0; depth < 4; depth++) {
    if (/^\/mcp\/runner\/oauth\/cloud-principal(?:[/%\\]|$)/i.test(pathname)) {
      return true;
    }
    try {
      const decoded = decodeURIComponent(pathname);
      if (decoded === pathname) break;
      pathname = decoded;
    } catch {
      break;
    }
  }
  return false;
}

/**
 * These routes accept or create one-time connector credentials. A provider or
 * validation error can echo credential material in its message even after the
 * structured request body has been redacted, so HTTP failure logs use generic
 * error metadata for the whole route. Webhook failures also use generic error
 * metadata: raw provider text/files/credentials cannot be named-field redacted.
 */
export function isSecretSensitiveHttpRequest(
  method: string | undefined,
  url: string | undefined,
): boolean {
  return secretSensitiveRouteFamily(method, url) !== null;
}

/** The policy branch that makes a request secret-sensitive, or `null`. */
export function secretSensitiveRouteFamily(
  method: string | undefined,
  url: string | undefined,
): SecretSensitiveRouteFamily | null {
  if (url && /^\/api\/instance\/ephemeral-enrollment(?:\/|$)/i.test(normalizePath(url).replace(/^https?:\/\/[^/]*/i, ""))) return "ephemeral_enrollment";
  if (isPrivateWebhookHttpRequest(method, url)) return "provider_webhook";
  if (isPrivateMuseHttpRequest(url)) return "muse";
  if (isPrivateDotPrincipalHttpRequest(url)) return "mcp_runner";
  if (url && normalizePath(url).startsWith("/mcp/files/")) return "mcp_files";
  if (isPrivateAgentCommentaryHttpRequest(url)) return "agent_commentary";
  // Custom OTLP header values are arbitrary credentials, including on rejected
  // methods or malformed subpaths. Named-field redaction cannot identify them.
  if (isPrivateAgentObservabilityHttpRequest(url)) return "agent_observability";
  // Avatar uploads and dedicated Dot MCP calls may contain private image bytes.
  if (url && /^\/mcp\/runner(?:\/|$)/i.test(normalizePath(url).replace(/^https?:\/\/[^/]*/i, ""))) return "mcp_runner";
  if (url && /^\/api\/companies\/[^/]+\/agents\/[^/]+\/avatar(?:\/|$)/i.test(normalizePath(url).replace(/^https?:\/\/[^/]*/i, ""))) return "agent_avatar";
  if (!method || !url) return null;
  if (/^\/api\/chat-slack\/(?:managed\/)?oauth(?:\/|$)/i.test(normalizePath(url).replace(/^https?:\/\/[^/]*/i, ""))) return "chat_slack_oauth";
  if (/^\/api\/chat-endpoints\/[^/]+\/slack(?:\/|$)/i.test(normalizePath(url).replace(/^https?:\/\/[^/]*/i, ""))) return "chat_endpoint_slack";
  if (/^\/api\/companies\/[^/]+\/ai-connections\/local\/attempts\/[^/]+\/code(?:\/|$)/i.test(normalizePath(url).replace(/^https?:\/\/[^/]*/i, ""))) return "local_ai_login_code";
  if (!SECRET_SENSITIVE_HTTP_METHODS.has(method.toUpperCase())) return null;
  const pathname = normalizePath(url);
  return SECRET_SENSITIVE_HTTP_PATHS.find(([, pattern]) => pattern.test(pathname))?.[0] ?? null;
}

export function shouldSilenceHttpSuccessLog(
  method: string | undefined,
  url: string | undefined,
  statusCode: number,
): boolean {
  if (statusCode >= 400) return false;
  if (statusCode === 304) return true;
  if (!method || !url) return false;
  if (!SILENCED_SUCCESS_METHODS.has(method.toUpperCase())) return false;

  const pathname = normalizePath(url);
  if (SILENCED_SUCCESS_STATIC_PATHS.has(pathname)) return true;
  if (
    SILENCED_SUCCESS_STATIC_PREFIXES.some((prefix) =>
      pathname.startsWith(prefix),
    )
  )
    return true;
  return SILENCED_SUCCESS_API_PATHS.some((pattern) => pattern.test(pathname));
}
