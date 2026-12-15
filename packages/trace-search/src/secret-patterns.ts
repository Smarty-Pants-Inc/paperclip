import { createHash } from "node:crypto";

/**
 * Credential and PEM patterns a passage must NOT contain in anything the index stores.
 * The trace reader masks them before it emits a passage (it drops a PEM block whole and
 * every line matching one of the alternatives); the ingest re-checks every stored field
 * with the same patterns and never writes a passage that still matches.
 *
 * This list mirrors the upstream trace reader's patterns, in the same order and with
 * the same case rules (its scoped (?i:...) groups are inline modifiers here, which
 * Node 24 supports). SECRET_PATTERNS_SHA256 is the sha256 of the pattern sources below,
 * joined by newlines, PEM first; the module refuses to load if the list changes without it.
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

/** sha256 of the pattern sources, PEM first, joined by newlines (see the header). */
export const SECRET_PATTERNS_SHA256 = "2d9d164e43e628177d911f0a1fd52b48a853096bb757247fc85d1ed664406ca3";
const patternSources = [PEM.source, ...SECRET_ALTERNATIVES.map(([, source]) => source)].join("\n");
if (createHash("sha256").update(patternSources).digest("hex") !== SECRET_PATTERNS_SHA256) {
  throw new Error("trace_search_secret_patterns_changed: update SECRET_PATTERNS_SHA256 with the list");
}

/** Names of the patterns that match the text (never the matching text itself). */
export function secretPatternMatches(text: string): string[] {
  const names = new Set<string>();
  if (PEM.test(text)) names.add("pem");
  for (const line of text.split("\n")) {
    for (const { name, pattern } of SECRET_LINE) if (pattern.test(line)) names.add(name);
  }
  return [...names];
}

/** The pattern names, in the reader's order (for tests and reports). */
export const SECRET_PATTERN_NAMES = ["pem", ...SECRET_ALTERNATIVES.map(([name]) => name)];
