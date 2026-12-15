/**
 * Credential and PEM patterns a passage must NOT contain when it reaches the index.
 * The trace reader masks them before it emits a passage (it drops a PEM block whole and
 * every line matching SECRET); the ingest re-checks every passage with the SAME
 * patterns and never writes one that still matches.
 *
 * SOURCE PIN: mirrored from the trace reader's passages.py at commit
 * 131cdfbf744f21ece723290de393393df035829a (sha256 e9cfefaf2248e7750c0977344d26c03b8a61e592a31b0d9b2664c1a8bf0d045f),
 * its PEM and SECRET regexes, in the same order. Python's scoped (?i:...) groups are
 * JavaScript inline modifiers here (Node 24 supports them). Change both together.
 * One known difference: JavaScript's \b is ASCII-only, so next to a non-ASCII letter
 * this check can match where Python would not. That errs toward refusing.
 */
export const SECRET_PATTERNS_SOURCE = "passages.py@131cdfbf744f21ece723290de393393df035829a";

/** passages.py PEM: a block from BEGIN to END, or to the end of the text. */
const PEM = /-----BEGIN [A-Z0-9 ]+-----[\s\S]*?(?:-----END [A-Z0-9 ]+-----|$)/;

/** passages.py SECRET, one alternative per entry, applied per line as the reader does. */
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

/** Names of the patterns that match the text (never the matching text itself). */
export function secretPatternMatches(text: string): string[] {
  const names = new Set<string>();
  if (PEM.test(text)) names.add("pem");
  for (const line of text.split("\n")) {
    for (const { name, pattern } of SECRET_LINE) if (pattern.test(line)) names.add(name);
  }
  return [...names];
}

/** The alternative names, in passages.py order (for tests and reports). */
export const SECRET_PATTERN_NAMES = ["pem", ...SECRET_ALTERNATIVES.map(([name]) => name)];
