import { looksLikeCredentialToken } from "@paperclipai/shared";
import {
  containsSigV4PresignedUrl,
  containsTransferCapabilityUrl,
  protectTransferCapabilityUrlParameters,
} from "./transfer-capabilities.js";

export { containsSigV4PresignedUrl, containsTransferCapabilityUrl };
export const REDACTED_COMMAND_TEXT_VALUE = "***REDACTED***";

export interface RedactCommandTextOptions {
  /**
   * Preserve validated short-lived transfer capability URL parameters
   * (AWS SigV4, GCS V4, and scoped signed upload/download URLs). Defaults to
   * `false` so durable command logs, failure diagnostics, and UI log views
   * fail closed unless a live-delivery caller opts in explicitly.
   */
  preserveTransferCapabilities?: boolean;
}

// Public Executor helper addresses retained for callers of this predicate.
// Dotted addresses alone do not meet the JWT credential heuristic.
const PUBLIC_EXECUTOR_TOOL_SELECTORS = new Set([
  "executor.coreTools.integrations.list",
  "executor.coreTools.connections.list",
  "executor.coreTools.policies.list",
]);
export function isPublicExecutorToolSelector(value: string): boolean {
  return PUBLIC_EXECUTOR_TOOL_SELECTORS.has(value);
}

const SECRET_NAME_WORDS = String.raw`(?:api[-_]?key|(?:access[-_]?|auth[-_]?)?token|token|authorization(?:[-_]?code)?|bearer|secrets?|passwd|passwords?|credentials?|jwt|private[-_]?key|cookie|connectionstring)(?:[-_]?(?:value|header|prod(?:uction)?|dev(?:elopment)?|test|staging|primary|secondary))*`;
const SECRET_NAME_PATTERN = String.raw`[A-Za-z0-9_-]*${SECRET_NAME_WORDS}`;
const SECRET_NAME_START = String.raw`(?<![A-Za-z0-9_-])`;
const SECRET_OPTION_NAME_PATTERN = String.raw`(?:[A-Za-z0-9_]|-(?!-))*${SECRET_NAME_WORDS}`;

const COMMAND_CLI_SECRET_OPTION_RE = new RegExp(
  String.raw`(\B-{1,2}${SECRET_OPTION_NAME_PATTERN}(?:\s+|=)(["']?))[^\s"'` +
    "`" +
    String.raw`]+(\2)`,
  "gi",
);
const COMMAND_ENV_SECRET_ASSIGNMENT_RE = new RegExp(
  String.raw`(${SECRET_NAME_START}${SECRET_NAME_PATTERN}\s*=\s*)(?:(\\+["'])([^\r\n]*?)\2|(["'])([^"'` +
    "`" +
    String.raw`\r\n]*)\4|((?:[^\s"'` +
    "`" +
    String.raw`\\]|\\+(?![\\"']))+))`,
  "gi",
);
// A bare value ends before a backslash run that ends in a quote, and at an escaped line break or tab of the layer it
// is in (serializedDepthAt, encodedBreakAt); matching resumes there, so it never takes the next line of a serialized
// command, and a backslash run outside any serialized string stays in the value.
// A single diagnostic (not record-framed log text) may carry an escaped quoted value across a real line break: it is
// masked whole up to its delimiter, however long.
const DIAGNOSTIC_ESCAPED_OPENER_RE = new RegExp(
  String.raw`(${SECRET_NAME_START}${SECRET_NAME_PATTERN}\s*=\s*)(\\+["'])`,
  "gi",
);
// How many layers of serialized text escape a quote: each layer turns k backslashes before it into 2k + 1.
function escapeLayers(backslashes: number): number {
  let run = backslashes;
  let layers = 0;
  while (run % 2 === 1) {
    run = (run - 1) / 2;
    layers += 1;
  }
  return layers;
}

// The serialized strings open at increasing positions of one text: a quote escaped through L layers closes the
// strings opened deeper (L below the depth) or opens one (L equal to it); a deeper quote is data. A real line break
// ends a record. Each quote and line break is read once, and the next one's position is kept between calls.
function serializedDepthAt(input: string): (index: number) => number {
  const marks = /["\r\n]/g;
  let next = -2; // the next unread mark: -2 not yet searched, -1 none left
  let depth = 0;
  return (index: number) => {
    for (;;) {
      if (next === -2) next = marks.exec(input)?.index ?? -1;
      if (next === -1 || next >= index) return depth;
      if (input[next] !== '"') {
        depth = 0;
      } else {
        let start = next;
        while (start > 0 && input[start - 1] === "\\") start -= 1;
        const layers = escapeLayers(next - start);
        if (layers < depth) depth = layers;
        else if (layers === depth) depth = layers + 1;
      }
      next = -2;
    }
  };
}

// Where a bare value inside a string `depth` layers deep reaches an escaped line break or tab of that layer: a
// backslash run before n, r or t whose length is an odd multiple of 2^(depth - 1). Outside any serialized string a
// backslash run is data. -1 if none.
function encodedBreakAt(value: string, depth: number): number {
  if (depth < 1) return -1;
  const unit = 2 ** (depth - 1);
  for (const run of value.matchAll(/\\+(?=[nrt])/g)) {
    const length = run[0].length;
    if (length % unit === 0 && (length / unit) % 2 === 1) return run.index;
  }
  return -1;
}

// Linear: matching resumes after each consumed value, and a delimiter not found after one opener is not searched for
// again.
function redactDiagnosticEscapedAssignments(text: string, redactedValue: string): string {
  const re = new RegExp(DIAGNOSTIC_ESCAPED_OPENER_RE.source, DIAGNOSTIC_ESCAPED_OPENER_RE.flags);
  const missing = new Set<string>();
  let out = "";
  let copied = 0;
  for (let match = re.exec(text); match !== null; match = re.exec(text)) {
    const delimiter = match[2]!;
    const from = match.index + match[0].length;
    if (missing.has(delimiter)) continue;
    const close = text.indexOf(delimiter, from);
    if (close === -1) {
      missing.add(delimiter);
      continue;
    }
    out += text.slice(copied, from) + redactedValue + delimiter;
    copied = close + delimiter.length;
    re.lastIndex = copied;
  }
  return copied === 0 ? text : out + text.slice(copied);
}

function redactCommandAssignments(source: string, redactedValue: string): string {
  const re = new RegExp(COMMAND_ENV_SECRET_ASSIGNMENT_RE.source, COMMAND_ENV_SECRET_ASSIGNMENT_RE.flags);
  const depthAt = serializedDepthAt(source);
  let out = "";
  let copied = 0;
  for (let match = re.exec(source); match !== null; match = re.exec(source)) {
    const [whole, prefix, escapedQuote, , rawQuote, , unquotedValue] = match as unknown as
      [string, string, string?, string?, string?, string?, string?];
    let end = match.index + whole.length;
    let replacement: string;
    const quote = escapedQuote ?? rawQuote;
    if (quote) {
      replacement = `${prefix}${quote}${redactedValue}${quote}`;
    } else {
      let value = unquotedValue ?? "";
      const cut = encodedBreakAt(value, depthAt(match.index));
      if (cut !== -1) {
        value = value.slice(0, cut);
        end = match.index + prefix.length + cut;
        re.lastIndex = end;
      }
      let trailingBackslashes = 0;
      for (let i = value.length - 1; i >= 0 && value[i] === "\\"; i -= 1) trailingBackslashes += 1;
      const preservesEscapedQuote =
        trailingBackslashes % 2 === 1 && (source[end] === '"' || source[end] === "'");
      replacement = value === ""
        ? prefix
        : preservesEscapedQuote ? `${prefix}${redactedValue}\\` : `${prefix}${redactedValue}`;
    }
    out += source.slice(copied, match.index) + replacement;
    copied = end;
  }
  return copied === 0 ? source : out + source.slice(copied);
}
const COMMAND_AUTHORIZATION_BEARER_RE =
  /(\bAuthorization\s*:\s*Bearer\s+)[^\s"'`]+/gi;
const COMMAND_OPENAI_KEY_SOURCE = String.raw`\bsk-[A-Za-z0-9_-]{12,}\b`;
const COMMAND_UNDERSCORE_SECRET_KEY_SOURCE = String.raw`\b(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}\b`;
const COMMAND_GITHUB_TOKEN_SOURCE = String.raw`\b(?:gh[pousr]|github_pat)_[A-Za-z0-9_]{16,}\b`;
const COMMAND_OPENAI_KEY_RE = new RegExp(COMMAND_OPENAI_KEY_SOURCE, "g");
const COMMAND_UNDERSCORE_SECRET_KEY_RE = new RegExp(COMMAND_UNDERSCORE_SECRET_KEY_SOURCE, "g");
const COMMAND_GITHUB_TOKEN_RE = new RegExp(COMMAND_GITHUB_TOKEN_SOURCE, "g");
const COMMAND_SLACK_TOKEN_RE = /\bxox[baprs]-[A-Za-z0-9-]{10,}\b/g;
const COMMAND_AWS_KEY_ID_RE = /\b(?:AKIA|ASIA)[0-9A-Z]{16}\b/g;
const COMMAND_GOOGLE_API_KEY_RE = /\bAIza[0-9A-Za-z\-_]{20,}\b/g;
const COMMAND_GITLAB_PAT_RE = /\bglpat-[A-Za-z0-9_-]{16,}\b/g;
const STANDALONE_SECRET_TOKEN_RE = new RegExp(
  `${COMMAND_OPENAI_KEY_SOURCE}|${COMMAND_GITHUB_TOKEN_SOURCE}|${COMMAND_UNDERSCORE_SECRET_KEY_SOURCE}`,
);
const COMMAND_JWT_RE =
  /\b(?<![A-Za-z0-9_]-*)[A-Za-z0-9_-]{8,}(?:\.[A-Za-z0-9_-]{8,}){2}(?:\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,})?\b/g;
const JWT_SEGMENT_RE = /^[A-Za-z0-9_-]+$/;
const COMMAND_SECRET_WORD_OR_TOKEN_HINT_RE =
  /api|key|token|auth|bearer|secret|pass|credential|jwt|private|cookie|connectionstring|sk-|(?:sk|rk)_(?:live|test)_|(?:gh[pousr]|github_pat)_|xox[baprs]-|akia|asia|aiza|glpat-/i;
const COMMAND_STANDALONE_TOKEN_PREFIX_RE =
  /sk-|(?:sk|rk)_(?:live|test)_|(?:gh[pousr]|github_pat)_|xox[baprs]-|AKIA|ASIA|AIza|glpat-/;
const COMMAND_BEARER_HINT_RE = /bearer/i;

function hasTwoDots(value: string): boolean {
  const firstDot = value.indexOf(".");
  return firstDot !== -1 && value.indexOf(".", firstDot + 1) !== -1;
}

export function looksLikeCredentialJwt(value: string): boolean {
  if (!hasTwoDots(value)) return false;
  const segments = value.split(".");
  if (segments.length !== 3 && segments.length !== 5) return false;
  for (let index = 0; index < segments.length; index += 1) {
    const part = segments[index]!;
    if (segments.length === 5 && index === 1 && part === "") continue;
    if (!JWT_SEGMENT_RE.test(part)) return false;
  }
  const headerSegment = segments[0]!;
  if (headerSegment.startsWith("eyJ")) return true;
  const firstCode = headerSegment.charCodeAt(0);
  if (firstCode !== 0x65 && firstCode !== 0x49 && firstCode !== 0x43 && firstCode !== 0x44) {
    return false;
  }
  try {
    const header = JSON.parse(atob(headerSegment.replace(/-/g, "+").replace(/_/g, "/")));
    return typeof header === "object" && header !== null && typeof header.alg === "string";
  } catch {
    return false;
  }
}

/**
 * Words and token prefixes the credential maskers look for: the one list both this masker and the server's use, and
 * what streamed output is held back for until the masker can see it whole.
 */
export const COMMAND_SECRET_HINTS = [
  "api",
  "key",
  "token",
  "auth",
  "bearer",
  "secret",
  "pass",
  "credential",
  "jwt",
  "private",
  "cookie",
  "connectionstring",
  "sk-",
  "sk_live_",
  "sk_test_",
  "rk_live_",
  "rk_test_",
  "ghp_",
  "gho_",
  "ghu_",
  "ghs_",
  "ghr_",
  "github_pat_",
  "xoxb-",
  "xoxp-",
  "xoxa-",
  "xoxr-",
  "xoxs-",
  "akia",
  "asia",
  "aiza",
  "glpat-",
] as const;

function maybeContainsSecretText(command: string) {
  return COMMAND_SECRET_WORD_OR_TOKEN_HINT_RE.test(command) || hasTwoDots(command);
}

export function containsStandaloneSecretToken(value: string): boolean {
  if (STANDALONE_SECRET_TOKEN_RE.test(value)) return true;
  if (!hasTwoDots(value)) return false;
  const jwtMatches = value.match(COMMAND_JWT_RE);
  return jwtMatches !== null && jwtMatches.some(looksLikeCredentialJwt);
}

export function redactCommandText(
  command: string,
  redactedValue = REDACTED_COMMAND_TEXT_VALUE,
  options?: RedactCommandTextOptions,
): string {
  if (!maybeContainsSecretText(command)) return command;
  if (options?.preserveTransferCapabilities !== true) {
    return redactSetAsideCommandText(command, redactedValue);
  }
  const { text, restore } = protectTransferCapabilityUrlParameters(
    command,
    containsStandaloneSecretToken,
  );
  return restore(redactSetAsideCommandText(text, redactedValue));
}

function redactSetAsideCommandText(command: string, redactedValue: string): string {
  let result = command;
  if (COMMAND_SECRET_WORD_OR_TOKEN_HINT_RE.test(result)) {
    if (result.includes(":") && COMMAND_BEARER_HINT_RE.test(result)) {
      result = result.replace(COMMAND_AUTHORIZATION_BEARER_RE, `$1${redactedValue}`);
    }
    if (result.includes("-")) {
      result = result.replace(COMMAND_CLI_SECRET_OPTION_RE, `$1${redactedValue}$3`);
    }
    if (result.includes("=")) {
      result = redactCommandAssignments(result, redactedValue);
    }
    if (COMMAND_STANDALONE_TOKEN_PREFIX_RE.test(result)) {
      result = result
        .replace(COMMAND_OPENAI_KEY_RE, redactedValue)
        .replace(COMMAND_UNDERSCORE_SECRET_KEY_RE, redactedValue)
        .replace(COMMAND_GITHUB_TOKEN_RE, redactedValue)
        .replace(COMMAND_SLACK_TOKEN_RE, redactedValue)
        .replace(COMMAND_AWS_KEY_ID_RE, redactedValue)
        .replace(COMMAND_GOOGLE_API_KEY_RE, redactedValue)
        .replace(COMMAND_GITLAB_PAT_RE, redactedValue);
    }
  }
  if (hasTwoDots(result)) {
    result = result.replace(COMMAND_JWT_RE, (match) => looksLikeCredentialJwt(match) ? redactedValue : match);
  }
  return result;
}

// A JSON secret field is a key/value pair such as `"token":"opaque-value"`. The
// command redaction handles shell `KEY=value` syntax only. A sandbox diagnostic
// can also carry a serialized JSON error, so the sanitizer must redact the JSON
// form too. The value body consumes JSON escape sequences. An escaped quote
// (`\"`) inside the value does not end the match early.
const JSON_SECRET_FIELD_RE = new RegExp(
  String.raw`("(?:${SECRET_NAME_PATTERN})"\s*:\s*")(?:\\[\s\S]|[^"\\])*(")`,
  "gi",
);
// An escaped JSON secret field is the same pair inside a JSON string. The double
// quote appears as `\"` and a backslash appears as `\\`. The value body
// consumes the doubled escape sequences. An escaped quote inside the value does
// not end the match early. The value ends at the next unescaped `\"`.
const JSON_ESCAPED_SECRET_FIELD_RE = new RegExp(
  String.raw`(\\"(?:${SECRET_NAME_PATTERN})\\"\s*:\s*\\")(?:\\\\\\\\|\\\\\\"|\\\\[\s\S]|[^\\"])*(\\")`,
  "gi",
);

/**
 * Redact secrets from an untrusted diagnostic string.
 *
 * The function first runs the command redaction. The command redaction handles
 * shell `KEY=value` assignments, CLI secret options, bearer headers, and common
 * token shapes. The function then redacts JSON and escaped-JSON secret fields,
 * because a sandbox diagnostic can carry a serialized JSON error such as
 * `{"token":"opaque-value"}`. The caller must still bound the length after this
 * step.
 */
export function redactDiagnosticText(
  text: string,
  redactedValue = REDACTED_COMMAND_TEXT_VALUE,
  options?: RedactCommandTextOptions,
): string {
  const spanned = redactDiagnosticEscapedAssignments(text, redactedValue);
  let result = redactCommandText(spanned, redactedValue, options);
  if (result.includes(":")) {
    if (result.includes('\\"')) {
      result = result.replace(JSON_ESCAPED_SECRET_FIELD_RE, `$1${redactedValue}$2`);
    }
    if (result.includes('"')) {
      result = result.replace(JSON_SECRET_FIELD_RE, `$1${redactedValue}$2`);
    }
  }
  return result;
}

const PUBLIC_ENV_KEYS = new Set([
  "PATH", "PATHEXT", "SYSTEMROOT", "WINDIR", "COMSPEC", "HOME", "USERPROFILE",
  "HOMEDRIVE", "HOMEPATH", "USER", "USERNAME", "LOGNAME", "SHELL", "LANG",
  "LANGUAGE", "LC_ALL", "LC_CTYPE", "TZ", "TMPDIR", "TEMP", "TMP", "NODE_ENV",
  "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME",
  "PWD", "OLDPWD", "INIT_CWD", "SHLVL", "_", "TERM", "TERM_PROGRAM", "TERM_PROGRAM_VERSION", "COLORTERM",
  "NPM_LIFECYCLE_EVENT", "NPM_COMMAND", "NPM_EXEC_PATH", "NPM_EXECPATH", "NPM_NODE_EXECPATH",
  "NPM_PACKAGE_NAME", "NPM_PACKAGE_VERSION", "NPM_PACKAGE_JSON", "NPM_CONFIG_USER_AGENT",
  "XPC_SERVICE_NAME", "VITEST_POOL_ID", "VITEST_WORKER_ID",
  "REGION", "AWS_REGION", "AWS_DEFAULT_REGION", "KEYBOARD_LAYOUT", "PUBLIC_KEY_PATH", "PUBLIC_KEY",
  "SORT_KEY", "CACHE_KEY", "ROUTING_KEY", "PARTITION_KEY", "IDEMPOTENCY_KEY",
  "PAPERCLIP_AGENT_ID", "PAPERCLIP_COMPANY_ID", "PAPERCLIP_RUN_ID", "PAPERCLIP_TASK_ID",
]);
const PUBLIC_BOOLEAN_ENV_KEYS = new Set([
  "OPENCODE_ALLOW_ALL_MODELS", "CLAUDE_CODE_USE_BEDROCK", "GOOGLE_GENAI_USE_GCA",
  "CI", "NO_COLOR", "FORCE_COLOR",
  "VITEST", "MALLOCNANOZONE", "CODEX_CI", "CODEX_SHELL", "CODEX_SAGE_BACKFILL_TRACKER_TAB_REUSE",
  "DEV", "PROD", "SSR", "PAPERCLIP_REQUIRE_SENTRY_TEST_SDK",
  "PAPERCLIP_DB_BACKUP_ENABLED", "PAPERCLIP_WORKSPACE_COMPACTION_ENABLED", "PAPERCLIP_AUTH_DISABLE_SIGN_UP", "PAPERCLIP_ENABLE_COMPANY_DELETION",
  "PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "PAPERCLIP_SECRETS_STRICT_MODE",
  "SERVE_UI", "PAPERCLIP_UI_DEV_MIDDLEWARE", "HEARTBEAT_SCHEDULER_ENABLED", "PAPERCLIP_ANNOUNCEMENTS_ENABLED",
  "GITHUB_ACTIONS", "GITHUB_REF_PROTECTED", "RUNNER_DEBUG", "ACTIONS_RUNNER_DEBUG", "ACTIONS_STEP_DEBUG",
]);
const PUBLIC_NUMBER_ENV_KEYS = new Set([
  "PORT", "PAPERCLIP_DB_BACKUP_INTERVAL_MINUTES", "PAPERCLIP_DB_BACKUP_RETENTION_DAYS",
  "PAPERCLIP_WORKSPACE_REAPER_COOLDOWN_DAYS", "PAPERCLIP_WORKSPACE_COMPACTION_DELAY_HOURS",
  "HEARTBEAT_SCHEDULER_INTERVAL_MS",
  "GITHUB_RUN_ATTEMPT", "GITHUB_RUN_NUMBER", "GITHUB_RUN_ID", "GITHUB_RETENTION_DAYS",
]);

// A setting name and a bounded value must agree before it is public. Unknown
// opaque values remain private; declared bindings always override these rules.
export function isOrdinaryDiagnosticEnvSetting(key: string, value: string): boolean {
  const name = key.toUpperCase();
  if (PUBLIC_ENV_KEYS.has(name)) return true;
  if ((PUBLIC_BOOLEAN_ENV_KEYS.has(name) || /(?:^|_)(?:FLAG|ENABLED|DISABLED|DEBUG)$/.test(name)) &&
    /^(?:0|1|true|false)$/i.test(value)) return true;
  if ((PUBLIC_NUMBER_ENV_KEYS.has(name) || /(?:^|_)(?:COUNT|WORKERS|PORT|MAX_TOKENS)$/.test(name)) &&
    /^\d+$/.test(value)) return true;
  return (name === "BASE_URL" && value === "/") ||
    (/(?:^|_)MODE$/.test(name) && /^(?:test|development|production|safe)$/.test(value)) ||
    (name === "PAPERCLIP_SENTRY_RUN_FAILURES" && /^(?:off|unexpected|all)$/.test(value)) ||
    // Paperclip's own CLI prints it (`paperclipai env`); only the known provider names are public.
    (name === "PAPERCLIP_SECRETS_PROVIDER" && /^(?:local_encrypted|aws_secrets_manager|gcp_secret_manager|vault)$/.test(value)) ||
    // The AWS provider's documented region setting; only a region-shaped value is public.
    (name === "PAPERCLIP_SECRETS_AWS_REGION" && /^[a-z]{2}(?:-[a-z]+)+-\d+$/.test(value));
}

/** In the host process environment, an undeclared value under an
 * unrecognized name is redacted as a substring only if it could be a
 * credential: at least 8 characters, and not a bare number, hex number or
 * boolean-like word. Shorter values ("vi", "RUN") are redacted only as whole
 * tokens (`collectHostEnvironmentTokenSecrets`): as substrings they corrupted
 * unrelated report text ("service" became "ser***REDACTED***ce"). Declared,
 * secret-named and credential-shaped values are always substring-private. An
 * agent's configured environment keeps the fail-closed substring rule. */
function plausibleUndeclaredCredential(key: string, value: string): boolean {
  if (credentialNameSegments(key)) return true;
  return value.length >= 8 && !/^(?:\d+|0x[0-9a-f]+|true|false|on|off|yes|no)$/i.test(value);
}

const CREDENTIAL_SEGMENTS = new Set(["TOKEN", "TOKENS", "SECRET", "SECRETS", "PASSWORD", "PASSWD", "PASSPHRASE",
  "CREDENTIAL", "CREDENTIALS", "PRIVATE", "BEARER", "AUTHORIZATION", "APIKEY"]);

/** A name with a credential segment (AWS_SECRET_ACCESS_KEY, AWS_BEARER_TOKEN_BEDROCK),
 * or a KEY segment that is last or followed only by ID (KEY, AWS_ACCESS_KEY_ID).
 * Such a value stays private whatever its length. */
function credentialNameSegments(key: string): boolean {
  const segments = key.toUpperCase().split(/[^A-Z0-9]+/).filter(Boolean);
  return segments.some((segment, index) => CREDENTIAL_SEGMENTS.has(segment) ||
    (segment === "KEY" && (index === segments.length - 1 || (index === segments.length - 2 && segments[index + 1] === "ID"))));
}

const BOOLEAN_WORD = /^(?:true|false|on|off|yes|no)$/i;

/**
 * Host process values under unknown names that are too short or too plain to
 * redact as substrings (see `plausibleUndeclaredCredential`). They are still
 * private: callers redact them where they appear as a whole token, numbers
 * included. Only flag values are exempt (boolean words, and `0` or `1`): they
 * cannot hold a credential, and as tokens they would erase ordinary words
 * ("on", "no") and exit codes from every report.
 */
export function collectHostEnvironmentTokenSecrets(env: unknown): string[] {
  if (!env || typeof env !== "object") return [];
  const substringValues = new Set(collectDiagnosticEnvironmentSecrets(env, [], { hostProcess: true }));
  const values = new Set<string>();
  for (const [key, value] of Object.entries(env)) {
    if (typeof value !== "string" || !value.trim() || substringValues.has(value)) continue;
    if (isOrdinaryDiagnosticEnvSetting(key, value) || BOOLEAN_WORD.test(value) || /^[01]$/.test(value)) continue;
    values.add(value);
  }
  return [...values].sort((a, b) => b.length - a.length);
}

/** Select private values while preserving explicit ordinary process settings. */
export function collectDiagnosticEnvironmentSecrets(
  env: unknown,
  secretKeys: Iterable<string> = [],
  options: { hostProcess?: boolean } = {},
): string[] {
  if (!env || typeof env !== "object") return [];
  const declared = new Set(secretKeys);
  const secretName = new RegExp(`^(?:${SECRET_NAME_PATTERN})$`, "i");
  const values = new Set<string>();
  for (const [key, value] of Object.entries(env)) {
    if (looksLikeCredentialToken(key)) values.add(key);
    if (typeof value !== "string" || !value) continue;
    if (declared.has(key) || secretName.test(key) ||
      containsTransferCapabilityUrl(value, containsStandaloneSecretToken) ||
      redactDiagnosticText(value, REDACTED_COMMAND_TEXT_VALUE, { preserveTransferCapabilities: false }) !== value || looksLikeCredentialJwt(value) ||
      /-----BEGIN (?:[A-Z]+ )*PRIVATE KEY-----/.test(value) ||
      (!isOrdinaryDiagnosticEnvSetting(key, value) && (!options.hostProcess || plausibleUndeclaredCredential(key, value)))) {
      values.add(value);
    }
    try {
      const url = new URL(value);
      if (url.password) {
        values.add(value);
        values.add(url.password);
        values.add(decodeURIComponent(url.password));
      }
    } catch { /* ordinary settings and malformed URLs need no URL projection */ }
  }
  return [...values].sort((a, b) => b.length - a.length);
}
