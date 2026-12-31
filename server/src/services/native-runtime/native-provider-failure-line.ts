import { redactSensitiveText } from "../../redaction.js";

/** The rendered provider-failure line never exceeds this many characters. */
export const NATIVE_PROVIDER_FAILURE_LINE_MAX = 300;

// Closed provider labels the Runner itself uses for a provider failure.
// The cause is free text, so it is redacted and bounded before it leaves here.
const PROVIDER_FAILURE_LINE = /(?:Codex|OpenCode|Pi|Claude|Antigravity|Cursor|Copilot|Grok|Kimi|Gemini|managed) provider failed: /;

/**
 * Fork: the last stderr line that names a provider failure, redacted and cut
 * to a bounded single line. Returns null when no line has the closed shape.
 */
export function nativeProviderFailureLineFromText(text: string): string | null {
  if (typeof text !== "string" || !text) return null;
  const lines = text.split(/\r?\n/);
  for (let index = lines.length - 1; index >= 0; index -= 1) {
    const line = lines[index]!.trim();
    const match = PROVIDER_FAILURE_LINE.exec(line);
    if (!match) continue;
    const candidate = line.slice(match.index).trim();
    if (candidate === match[0].trimEnd()) continue;
    const redacted = redactSensitiveText(candidate).replace(/[\u0000-\u001f\u007f-\u009f]+/g, " ").replace(/\s+/g, " ").trim();
    if (!redacted) continue;
    return Array.from(redacted).slice(0, NATIVE_PROVIDER_FAILURE_LINE_MAX).join("");
  }
  return null;
}

/** Appends the bounded provider failure line once, keeping the message on one line. */
export function appendNativeProviderFailureLine(message: string | null | undefined, line: string | null | undefined): string | null {
  const normalized = typeof line === "string" ? nativeProviderFailureLineFromText(line) : null;
  const base = typeof message === "string" ? message.trim() : "";
  if (!normalized) return typeof message === "string" ? message : null;
  if (!base) return normalized;
  if (base.includes(normalized)) return base;
  return `${base}: ${normalized}`;
}
