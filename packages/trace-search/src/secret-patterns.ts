import { createHash } from "node:crypto";

/**
 * Credential and PEM patterns a passage must NOT contain in anything the index stores.
 * The trace reader masks them before it emits a passage: it drops a PEM block whole, and
 * every line, at any length, that matches a credential, credential-line or credential-header
 * alternative or still carries its "[redacted]" marker. The ingest re-checks every stored field with the same patterns, per line, and
 * never writes a passage that still matches.
 *
 * This list mirrors the upstream trace reader's patterns, in the same order and with
 * the same case rules (its scoped (?i:...) groups are inline modifiers here, which
 * Node 24 supports). SECRET_PATTERNS_SHA256 is the sha256 of the pattern sources below,
 * joined by newlines, in order (PEM, credentials, credential lines, credential header, the
 * redaction marker); the
 * module refuses to load if the list changes without it.
 * One known difference: JavaScript's \b is ASCII-only, so next to a non-ASCII letter this
 * check can match where the reader would not. That errs toward refusing.
 */
/** The PEM block: from BEGIN to END, or to the end of the text. */
const PEM = /-----BEGIN [A-Z0-9 ]+-----[\s\S]*?(?:-----END [A-Z0-9 ]+-----|$)/;

/** The credential alternatives, applied per line as the reader does. */
const SECRET_ALTERNATIVES: Array<[string, string]> = [
  ["aws_access_key", String.raw`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`],
  ["private_key_header", String.raw`-----BEGIN [A-Z ]*PRIVATE KEY-----`],
  ["github_token", String.raw`\bgh[pousr]_[A-Za-z0-9]{30,}`],
  ["github_pat", String.raw`\bgithub_pat_[A-Za-z0-9_]{30,}`],
  ["gitlab_pat", String.raw`\bglpat-[A-Za-z0-9_-]{20,}`],
  ["sk_key", String.raw`\bsk-[A-Za-z0-9_-]{20,}`],
  ["slack_token", String.raw`\bxox[abprs]-[A-Za-z0-9-]{10,}`],
  ["google_api_key", String.raw`\bAIza[0-9A-Za-z_-]{35}`],
  ["npm_token", String.raw`\bnpm_[A-Za-z0-9]{36}`],
  ["jwt", String.raw`\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}`],
  ["bearer", String.raw`(?i:\bbearer)\s+[A-Za-z0-9._~+/-]{20,}`],
  ["assignment", String.raw`(?i:secret|passw(?:or)?d|api[_-]?key|access[_-]?key|private[_-]?key|token|credential)s?["']?\s*[:=]\s*["']?`
    + String.raw`[A-Za-z0-9/+_.~-]{16,}`],
];
const SECRET_LINE = SECRET_ALTERNATIVES.map(([name, source]) => ({ name, pattern: new RegExp(source) }));

/** Names that make a key, header or flag sensitive, whatever its value looks like (the product's names included). */
const SENSITIVE = String.raw`(?:(?:token|secret|passw(?:or)?d|pwd|passphrase|api[_-]?key|access[_-]?key|private[_-]?key`
  + String.raw`|client[_-]?secret|credentials?|auth[_-]?token|session[_-]?(?:id|token|key)|refresh[_-]?token|cookie|jwt`
  + String.raw`|connectionstring|browser[_-]?code|login[_-]?url|bearer|authorization(?:[_-]?code)?|auth)`
  + String.raw`(?:[_-]?(?:value|header|prod(?:uction)?|dev(?:elopment)?|test|staging|primary|secondary))*)`;
/** Lines carrying a credential by its NAME, whatever the value; applied per line. */
const CREDENTIAL_LINE_ALTERNATIVES: Array<[string, string]> = [
  ["credential_header", String.raw`(?i:\b(?:proxy-)?authorization|\b(?:set-)?cookie|\bx-[a-z0-9-]*(?:key|token|auth|secret)[a-z0-9-]*)`
    + String.raw`\\*["']?\s*[:=]\s*(?:\\*["'])?(?![\s,;}\])\\"']|$)\S`],
  ["sensitive_value", String.raw`(?i:(?<![A-Za-z0-9])[A-Za-z0-9_.-]*` + SENSITIVE + String.raw`s?)\\*["']?\s*[:=]\s*(?:\\*["'])?(?![\s,;}\])\\"']|$)\S`],
  ["sensitive_flag", String.raw`(?i:(?<![A-Za-z0-9])--?[A-Za-z0-9_-]*` + SENSITIVE + String.raw`s?)(?:=|\s+)(?!-)\S`],
  ["user_flag", String.raw`(?i:(?<![A-Za-z0-9-])(?:--user|--proxy-user|-u)(?:=|\s+)\S*:)`],
  ["bearer_any", String.raw`(?i:\bbearer)\s+\S`],
  ["url_userinfo", String.raw`[A-Za-z][A-Za-z0-9+.-]*://[^/\s:@]*:[^/\s@]+@`],
];
const CREDENTIAL_LINE = CREDENTIAL_LINE_ALTERNATIVES.map(([name, source]) => ({ name, pattern: new RegExp(source) }));
/** A complete credential header (a Cookie header holds several values): the whole line goes, at any length. */
const CREDENTIAL_HEADER_ALTERNATIVES: Array<[string, string]> = [
  ["credential_header_line", String.raw`(?i:(?<![A-Za-z0-9-])(?:(?:proxy-)?authorization|(?:set-)?cookie|x-[a-z0-9-]*(?:key|token`
    + String.raw`|auth|secret)[a-z0-9-]*|[a-z0-9_.-]*cookies?))\\*["']?\s*[:=]`],
];
/** The reader drops any line that still carries one of its own redaction markers. */
const REDACTED_MARKER = "[redacted]";
const CREDENTIAL_HEADER = CREDENTIAL_HEADER_ALTERNATIVES.map(([name, source]) => ({ name, pattern: new RegExp(source) }));

/**
 * The upstream reader's own pattern strings this list mirrors: sha256 of its compiled PEM,
 * SECRET, CREDENTIAL_LINE and CREDENTIAL_HEADER pattern strings (Python's re.Pattern.pattern),
 * in that order, joined by newlines, UTF-8 (the reader's own PATTERNS_SHA256). The ingest report records it next to this list's sha, so a reader whose
 * patterns differ from these is visible to whoever compares the two.
 */
export const READER_PATTERNS_SHA256 = "81b5b5e1c73cb7d4c980fdc57ec52e70eaee819194fc32e2e7b3b96c649b7ee4";
/** sha256 of the pattern sources, in order, joined by newlines (see the header). */
export const SECRET_PATTERNS_SHA256 = "ececba115e70fd965beeead20183b4c9eaf69e60a295bf7dce12349118cf599a";
const patternSources = [PEM.source, ...[...SECRET_ALTERNATIVES, ...CREDENTIAL_LINE_ALTERNATIVES, ...CREDENTIAL_HEADER_ALTERNATIVES]
  .map(([, source]) => source), REDACTED_MARKER].join("\n");
if (createHash("sha256").update(patternSources).digest("hex") !== SECRET_PATTERNS_SHA256) {
  throw new Error("trace_search_secret_patterns_changed: update SECRET_PATTERNS_SHA256 with the list");
}

/** Names of the patterns that match the text (never the matching text itself). */
export function secretPatternMatches(text: string): string[] {
  const names = new Set<string>();
  if (PEM.test(text)) names.add("pem");
  for (const line of text.split("\n")) {
    for (const { name, pattern } of [...SECRET_LINE, ...CREDENTIAL_LINE, ...CREDENTIAL_HEADER]) if (pattern.test(line)) names.add(name);
    if (line.includes(REDACTED_MARKER)) names.add("redacted_marker");
  }
  return [...names];
}

/** The pattern names, in the reader's order (for tests and reports). */
export const SECRET_PATTERN_NAMES = ["pem", ...[...SECRET_ALTERNATIVES, ...CREDENTIAL_LINE_ALTERNATIVES, ...CREDENTIAL_HEADER_ALTERNATIVES]
  .map(([name]) => name), "redacted_marker"];
