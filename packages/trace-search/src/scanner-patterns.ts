import { createHash } from "node:crypto";

/**
 * Credential shapes the product's own redaction rules (product-patterns.ts, and the product functions credential-check.ts
 * runs for real) do not cover, taken from an open-source secret scanner: Gitleaks v8.30.1
 * (https://github.com/gitleaks/gitleaks, config/gitleaks.toml at commit 83d9cd684c87d95d656c1458ef04895a7f1cbd8e),
 * under its MIT licence, reproduced below. Each rule keeps its Gitleaks id, regular expression and entropy threshold.
 * Matching follows Gitleaks' detect/detect.go: every match is re-matched on its own text, the secret is the first non-empty
 * capture group (or the whole match), and a rule with an entropy threshold matches only when the secret's Shannon entropy
 * (detect/utils.go shannonEntropy) is above it.
 *
 * Changes for JavaScript, none of which makes a rule match less: a leading (?i) is the "i" flag; Go's \z is $ (no "m" flag);
 * "." is [^\n], as in Go (a JavaScript "." would also stop at \r). JavaScript's \s also matches non-ASCII spaces, so a rule
 * may match more. Gitleaks' allowlists and stopwords are not applied (a rule may match more, never less).
 *
 * SCANNER_PATTERNS_SHA256 is the sha256 of the rules (id, flags, entropy, source; one per line); the module refuses to
 * load if they change without it.
 *
 * ---
 * MIT License
 *
 * Copyright (c) 2019 Zachary Rice
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 * ---
 */
type ScannerRule = { id: string; flags: string; entropy: number; source: string };

const RULES: readonly ScannerRule[] = Object.freeze([
  { id: "private-key", flags: "i", entropy: 0,
    source: String.raw`-----BEGIN[ A-Z0-9_-]{0,100}PRIVATE KEY(?: BLOCK)?-----[\s\S-]{64,}?KEY(?: BLOCK)?-----` },
  { id: "npm-access-token", flags: "i", entropy: 2,
    source: String.raw`\b(npm_[a-z0-9]{36})(?:[\x60'"\s;]|\\[nr]|$)` },
  { id: "curl-auth-user", flags: "", entropy: 2,
    source: String.raw`\bcurl\b(?:[^\n]*|[^\n]*(?:[\r\n]{1,2}[^\n]*){1,5})[ \t\n\r](?:-u|--user)(?:=|[ \t]{0,5})`
      + String.raw`("(:[^"]{3,}|[^:"]{3,}:|[^:"]{3,}:[^"]{3,})"|'([^:']{3,}:[^']{3,})'|((?:"[^"]{3,}"|'[^']{3,}'|[\w$@.-]+)`
      + String.raw`:(?:"[^"]{3,}"|'[^']{3,}'|[\w$` + "{}" + String.raw`@.-]+)))(?:\s|$)` },
  { id: "generic-api-key", flags: "i", entropy: 3.5,
    source: String.raw`[\w.-]{0,50}?(?:access|auth|(?-i:[Aa]pi|API)|credential|creds|key|passw(?:or)?d|secret|token)(?:[ \t\w.-]{0,20})`
      + String.raw`[\s'"]{0,3}(?:=|>|:{1,3}=|\|\||:|=>|\?=|,)[\x60'"\s=]{0,5}([\w.=-]{10,150}|[a-z0-9][a-z0-9+/]{11,}={0,3})`
      + String.raw`(?:[\x60'"\s;]|\\[nr]|$)` },
  { id: "1password-secret-key", flags: "", entropy: 3.8,
    source: String.raw`\bA3-[A-Z0-9]{6}-(?:(?:[A-Z0-9]{11})|(?:[A-Z0-9]{6}-[A-Z0-9]{5}))-[A-Z0-9]{5}-[A-Z0-9]{5}-[A-Z0-9]{5}\b` },
  { id: "1password-service-account-token", flags: "", entropy: 4,
    source: String.raw`ops_eyJ[a-zA-Z0-9+/]{250,}={0,3}` },
]);

export const SCANNER_PATTERNS_SHA256 = "656e9012dbedba086f44befd1afeef5746834930bca083a0395d2cc1b5140f46";
const ruleSources = RULES.map(rule => `${rule.id} ${rule.flags} ${rule.entropy} ${rule.source}`).join("\n");
if (createHash("sha256").update(ruleSources).digest("hex") !== SCANNER_PATTERNS_SHA256) {
  throw new Error("trace_search_scanner_patterns_changed: update SCANNER_PATTERNS_SHA256 with the rules");
}

const COMPILED = RULES.map(rule => ({ ...rule, all: new RegExp(rule.source, `g${rule.flags}`), one: new RegExp(rule.source, rule.flags) }));

/** Gitleaks' shannonEntropy: over the characters, divided by the UTF-8 length (Go's len). */
function shannonEntropy(data: string): number {
  if (!data) return 0;
  const counts = new Map<string, number>();
  for (const char of data) counts.set(char, (counts.get(char) ?? 0) + 1);
  const inv = 1 / Buffer.byteLength(data, "utf8");
  let entropy = 0;
  for (const count of counts.values()) {
    const freq = count * inv;
    entropy -= freq * Math.log2(freq);
  }
  return entropy;
}

/** Names of the scanner rules that match the text, prefixed "scanner_" (never the matching text itself). */
export function scannerPatternMatches(text: string): string[] {
  const names: string[] = [];
  for (const rule of COMPILED) {
    for (const match of text.matchAll(rule.all)) {
      const groups = rule.one.exec(match[0]);
      const secret = groups && groups.length >= 2 ? groups.slice(1).find(group => group !== undefined && group.length > 0) ?? match[0] : match[0];
      if (rule.entropy !== 0 && shannonEntropy(secret) <= rule.entropy) continue;
      names.push(`scanner_${rule.id.replace(/-/g, "_")}`);
      break;
    }
  }
  return names;
}

export const SCANNER_PATTERN_NAMES = RULES.map(rule => `scanner_${rule.id.replace(/-/g, "_")}`);
