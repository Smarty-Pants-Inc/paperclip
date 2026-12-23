import { createHash } from "node:crypto";

/**
 * The product's own credential policy, as detection: the ingest refuses any passage where
 * the product's text redaction (redactSensitiveText in server/src/redaction.ts, which runs
 * redactCommandText from packages/adapter-utils/src/command-redaction.ts, then the run log's
 * redactInvitationTokens from server/src/middleware/invitation-token-redaction.ts) would change
 * something, so the index never stores text less masked than the product shows. The
 * product's regular expressions below are copied verbatim from those files; the
 * product's authorization and standalone bearer parsers are written as patterns that
 * match wherever those parsers would redact (they may match more, never less). The
 * product's command-text redaction (redactCommandText) and diagnostic redaction run for
 * real in credential-check.ts, so they cannot lag. redaction.ts redactCredentialShapes
 * (a secret word anywhere in an assignment's name, another Authorization scheme, a URL
 * password, an Authorization continuation line, a JSON argv secret flag, a nested secret
 * value) is copied below: each pattern flags every match, without the product's exceptions
 * that keep some values (they may match more, never less), except the assignment's
 * $-reference and digit-only values, which the product also always keeps.
 *
 * MIRRORED_PRODUCT_SOURCES pins the three source files mirrored here, by sha256, and the
 * parity test compares each with the file in the tree: any change to the product's redaction
 * fails that test until the mirror is reviewed against it and the pin moved.
 * MIRRORED_PRODUCT_SOURCES_SHA256 is their digest (sha256 of each, in that order, joined by a
 * newline) for the ingest report. PRODUCT_PATTERNS_SHA256 covers the sources below; the
 * module refuses to load if they change without it.
 *
 * Not mirrored: the secret VALUES registered for a run (server run-secret-redaction.ts), which
 * the product masks in run events and logs, and the served tool masks in each hit's text. The
 * ingest and the CLI search do not know them, so a registered value with no credential shape
 * is not refused here.
 */
export const MIRRORED_PRODUCT_SOURCES: ReadonlyArray<readonly [string, string]> = Object.freeze([
  ["server/src/redaction.ts", "ca3c721400b5c7437ec2269e1f5afa5d51cc111b44ac73a51301245ceb9f5e9a"],
  ["packages/adapter-utils/src/command-redaction.ts", "15e137e4bb0e934e710ede9be9cd58dabf1e5b66ea57cf3c81e8b7c8ce4402cb"],
  ["server/src/middleware/invitation-token-redaction.ts", "df3c95d253f4e2c1f437cdf151e609e7ff8b350528cecfdd7db64b6c01602aec"],
] as const);
export const MIRRORED_PRODUCT_SOURCES_SHA256 = createHash("sha256")
  .update(MIRRORED_PRODUCT_SOURCES.map(([, sha]) => sha).join("\n")).digest("hex");

// packages/adapter-utils/src/command-redaction.ts
const SECRET_NAME_WORDS = String.raw`(?:api[-_]?key|(?:access[-_]?|auth[-_]?)?token|token|authorization(?:[-_]?code)?|bearer|secrets?|passwd|passwords?|credentials?|jwt|private[-_]?key|cookie|connectionstring)(?:[-_]?(?:value|header|prod(?:uction)?|dev(?:elopment)?|test|staging|primary|secondary))*`;
const SECRET_NAME_PATTERN = String.raw`[A-Za-z0-9_-]*${SECRET_NAME_WORDS}`;
const SECRET_NAME_START = String.raw`(?<![A-Za-z0-9_-])`;
const SECRET_OPTION_NAME_PATTERN = String.raw`(?:[A-Za-z0-9_]|-(?!-))*${SECRET_NAME_WORDS}`;
// server/src/redaction.ts
const SECRET_FIELD_NAME_PATTERN = String.raw`[A-Za-z0-9_-]*(?:api[-_]?key|access[-_]?token|auth(?:_?token)?|token|authorization(?:[-_]?code)?|bearer|secrets?|passwd|passwords?|credentials?|jwt|private[-_]?key|cookie|connectionstring|browser[-_]?code|login[-_]?url)(?:[-_]?(?:value|header|prod(?:uction)?|dev(?:elopment)?|test|staging|primary|secondary))*`;
const SECRET_FIELD_NAME_START = String.raw`(?<![A-Za-z0-9_-])`;

const PRODUCT_ALTERNATIVES: Array<[string, string, string]> = [
  // command-redaction.ts: COMMAND_CLI_SECRET_OPTION_RE, COMMAND_ENV_SECRET_ASSIGNMENT_RE, COMMAND_AUTHORIZATION_BEARER_RE.
  ["product_cli_secret_option", String.raw`(\B-{1,2}${SECRET_OPTION_NAME_PATTERN}(?:\s+|=)(["']?))[^\s"'` + "`" + String.raw`]+(\2)`, "i"],
  ["product_env_secret_assignment", String.raw`(${SECRET_NAME_START}${SECRET_NAME_PATTERN}\s*=\s*)(?:(\\["'])([\s\S]*?)\2|(["'])([^"'`
    + "`" + String.raw`\r\n]*)\4|([^\s"'` + "`" + String.raw`]+))`, "i"],
  ["product_authorization_bearer", String.raw`(\bAuthorization\s*:\s*Bearer\s+)[^\s"'` + "`" + String.raw`]+`, "i"],
  // command-redaction.ts: the token shapes.
  ["product_openai_key", String.raw`\bsk-[A-Za-z0-9_-]{12,}\b`, ""],
  ["product_underscore_secret_key", String.raw`\b(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}\b`, ""],
  ["product_github_token", String.raw`\b(?:gh[pousr]|github_pat)_[A-Za-z0-9_]{16,}\b`, ""],
  ["product_slack_token", String.raw`\bxox[baprs]-[A-Za-z0-9-]{10,}\b`, ""],
  ["product_aws_key_id", String.raw`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`, ""],
  ["product_google_api_key", String.raw`\bAIza[0-9A-Za-z\-_]{20,}\b`, ""],
  ["product_gitlab_pat", String.raw`\bglpat-[A-Za-z0-9_-]{16,}\b`, ""],
  // command-redaction.ts collectDiagnosticEnvironmentSecrets: a value holding a private key's header is a secret.
  ["product_private_key_header", String.raw`-----BEGIN (?:[A-Z]+ )*PRIVATE KEY-----`, ""],
  // redaction.ts: JSON_SECRET_FIELD_TEXT_RE and ESCAPED_JSON_SECRET_FIELD_TEXT_RE.
  ["product_json_secret_field", String.raw`((?:"|')?${SECRET_FIELD_NAME_START}${SECRET_FIELD_NAME_PATTERN}(?:"|')?\s*:\s*(?:"|'))[^"'`
    + "`" + String.raw`\r\n]+((?:"|'))`, "i"],
  ["product_escaped_json_secret_field", String.raw`((?:\\")?${SECRET_FIELD_NAME_START}${SECRET_FIELD_NAME_PATTERN}(?:\\")?\s*:\s*(?:\\"))[^\\\r\n]+((?:\\"))`, "i"],
  // redaction.ts redactAuthorizationCredentials: an *authorization* word, an optional quoted key and ':' or '=',
  // then a Bearer or Basic scheme (raw, quoted or escaped-quoted).
  ["product_authorization_scheme", String.raw`(?<![A-Za-z0-9_-])[A-Za-z0-9_-]*Authorization[A-Za-z0-9_-]*\b(?:\\?["'][ \t]*(?=:))?[ \t]*[:=]?[ \t]*(?:\\?["']\s*)?(?:Bearer|Basic)\b`, "i"],
  // redaction.ts sanitizeCommandArgs with CLI_SECRET_FLAG_RE: in an argv list the element after a secret flag is
  // redacted. Serialized as text (a JSON or escaped-JSON list), that is a quoted secret flag followed by a comma and a
  // next element that is not already the product's own redaction marker.
  ["product_argv_secret_flag", String.raw`\\*["']\s*-{1,2}${SECRET_FIELD_NAME_PATTERN}\s*\\*["']\s*,\s*(?!\\*["']\*\*\*REDACTED\*\*\*\\*["'])`, "i"],
  // invitation-token-redaction.ts (run after redactSensitiveText for run logs): an invitation join link's token
  // segment and any raw invitation token.
  ["product_invitation_link", String.raw`(\/invite\/)[A-Za-z0-9_.~%-]+`, "i"],
  ["product_invitation_token", String.raw`pcp_invite_[A-Za-z0-9_-]+`, ""],
  // redaction.ts redactStandaloneBearerCredentials: a Bearer word, inline whitespace, then anything on the line.
  ["product_standalone_bearer", String.raw`\bBearer\b[ \t]+[^\r\n]`, "i"],
  // redaction.ts redactCredentialShapes, in its order. redactSecretAssignments: ENV_SECRET_ASSIGNMENT_RE verbatim, with
  // the product's publicValue $-reference and digit-only values excluded (the product keeps those).
  ["product_secret_assignment_anywhere", String.raw`(?:(?<![A-Za-z0-9_])|(?<=\\[nrt]))([A-Z0-9_]{0,64}(?:SECRET|TOKEN|PASSWORD|PASSWD|PASSPHRASE|API_?KEY|ACCESS_?KEY|PRIVATE_?KEY|CREDENTIALS?)[A-Z0-9_]{0,64}[ \t]*=[ \t]*)(?!\$|[0-9]+(?:[\s"'` + "`" + String.raw`;&|)]|$))(?:(\\+)(["'])|("[^"\r\n]*"|'[^'\r\n]*'|"[^"'\s{}[\],:][^"'\r\n]*(?=[\r\n]|$)|'[^"'\s{}[\],:][^"'\r\n]*(?=[\r\n]|$)|(?:[^\s"'` + "`" + String.raw`;&|)\\]|\\+(?![\\"']))+))`, ""],
  // AUTHORIZATION_OTHER_SCHEME_RE verbatim: the product keeps only a plain word after a non-scheme word, so this flags
  // a value that is not a plain word, and any value after one of AUTH_SCHEME_RE's schemes.
  ["product_authorization_other_scheme", String.raw`((?<![A-Za-z0-9_-])[A-Za-z0-9_-]{0,64}authorization[A-Za-z0-9_-]{0,64}["']?[ \t]*[:=][ \t]*["']?[A-Za-z][A-Za-z0-9_-]{0,32}[ \t]+)(?![A-Za-z]+[.!?,:;]?(?![^\s"'` + "`" + String.raw`,;]))([^\s"'` + "`" + String.raw`,;]{6,})`, "i"],
  ["product_authorization_known_scheme", String.raw`((?<![A-Za-z0-9_-])[A-Za-z0-9_-]{0,64}authorization[A-Za-z0-9_-]{0,64}["']?[ \t]*[:=][ \t]*["']?(?:basic|bearer|digest|token|negotiate|ntlm|hoba|mutual|vapid|scram-sha-\d+|aws4-hmac-sha256|api-?key|key|ssws|oauth|mac|hawk|signature|genie-?key|splunk|sso-key|sharedkey|dsn)[ \t]+)([^\s"'` + "`" + String.raw`,;]{6,})`, "i"],
  // URL_PASSWORD_RE, AUTHORIZATION_CONTINUATION_RE, JSON_ARGV_SECRET_FLAG_RE and NESTED_SECRET_VALUE_RE verbatim.
  ["product_url_password", String.raw`((?<![a-z0-9+.-])[a-z][a-z0-9+.-]{0,31}:\/\/[^\s/@:'"]{1,256}:)([^\s@/'"]{1,512})(@)`, "i"],
  ["product_authorization_continuation", String.raw`((?<![A-Za-z0-9_-])[A-Za-z0-9_-]{0,64}authorization[A-Za-z0-9_-]{0,64}["']?[ \t]*[:=][ \t]*["']?\*\*\*REDACTED\*\*\*)(\r?\n[ \t]*)([^\s"'` + "`" + String.raw`,;]{8,})(?=["']?[ \t]*(?:\r?\n|$))`, "i"],
  ["product_json_argv_secret_flag", String.raw`("--?(?!-|no[-_])${SECRET_FIELD_NAME_PATTERN}"\s*,\s*")((?!-)(?:[^"\\\r\n]|\\.)+)(")`, "i"],
  ["product_nested_secret_value", String.raw`((?:"|')${SECRET_FIELD_NAME_PATTERN}(?:"|')\s*:\s*\{\s*(?:"|')(?:value|secret|token|key|password|plain)(?:"|')\s*:\s*(?:"|'))([^"'\r\n]+)((?:"|'))`, "i"],
  ["product_foundry_run_path", String.raw`(\/api\/mcp\/foundry-runs\/)[A-Za-z0-9_-]{16,}`, ""],
];
const PRODUCT_LINE = PRODUCT_ALTERNATIVES.map(([name, source, flags]) => ({ name, pattern: new RegExp(source, flags) }));
// command-redaction.ts: COMMAND_JWT_RE, redacted only where looksLikeCredentialJwt holds.
const JWT_CANDIDATE = /\b(?<![A-Za-z0-9_]-*)[A-Za-z0-9_-]{8,}(?:\.[A-Za-z0-9_-]{8,}){2}(?:\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,})?\b/g;

/** command-redaction.ts looksLikeCredentialJwt, verbatim in behavior. */
function looksLikeCredentialJwt(value: string): boolean {
  const segments = value.split(".");
  if (![3, 5].includes(segments.length)) return false;
  if (segments.some((part, index) => {
    if (segments.length === 5 && index === 1 && part === "") return false;
    return !/^[A-Za-z0-9_-]+$/.test(part);
  })) return false;
  if (segments[0]!.startsWith("eyJ")) return true;
  try {
    const header = JSON.parse(atob(segments[0]!.replace(/-/g, "+").replace(/_/g, "/")));
    return typeof header === "object" && header !== null && typeof header.alg === "string";
  } catch {
    return false;
  }
}

export const PRODUCT_PATTERNS_SHA256 = "67b283ef7c3f4e5119c9ca17a1d962106416fec5f4d12641562ccc2b1a5328c8";
const productSources = [...PRODUCT_ALTERNATIVES.map(([, source, flags]) => `${flags}:${source}`), JWT_CANDIDATE.source].join("\n");
if (createHash("sha256").update(productSources).digest("hex") !== PRODUCT_PATTERNS_SHA256) {
  throw new Error("trace_search_product_patterns_changed: update PRODUCT_PATTERNS_SHA256 with the list");
}

/** Names of the product patterns that match the text (never the matching text itself). */
export function productPatternMatches(text: string): string[] {
  // Over the whole text, as the product applies them (a match may span lines where its pattern allows).
  const names = PRODUCT_LINE.filter(({ pattern }) => pattern.test(text)).map(({ name }) => name);
  if ((text.match(JWT_CANDIDATE) ?? []).some(looksLikeCredentialJwt)) names.push("product_jwt");
  return names;
}

export const PRODUCT_PATTERN_NAMES = [...PRODUCT_ALTERNATIVES.map(([name]) => name), "product_jwt"];
