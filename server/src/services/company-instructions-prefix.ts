/**
 * A company's instructions prefix: Board-owned text that Paperclip puts first in a new agent's entry
 * instructions file, so every agent the company hires or creates starts from the same company rules,
 * whatever text its hirer supplied. `null` or blank turns it off.
 *
 * Idempotent:
 * - An entry that already starts with the prefix is returned unchanged (a hirer that pasted the current text).
 * - A leading older copy is replaced, not repeated. An older copy starts with the prefix's opening marker
 *   and runs through the first line equal to the prefix's last line. The opening marker is the prefix's
 *   first line up to and including its first ":" when it has one (for example "<!-- org block:"),
 *   otherwise the whole first line.
 * - Otherwise the prefix, a blank line, then the entry.
 */
export function withCompanyInstructionsPrefix(entry: string, prefix: string | null | undefined): string {
  const block = (prefix ?? "").trim();
  if (!block) return entry;
  if (entry.startsWith(block)) return entry;
  const lines = block.split("\n");
  const firstLine = lines[0]!.trim();
  const lastLine = lines[lines.length - 1]!.trim();
  const colon = firstLine.indexOf(":");
  const opening = colon > 0 ? firstLine.slice(0, colon + 1) : firstLine;
  const body = entry.replace(/^\s+/, "");
  if (lines.length > 1 && opening && lastLine && body.startsWith(opening)) {
    const bodyLines = body.split("\n");
    const end = bodyLines.findIndex((line, index) => index > 0 && line.trim() === lastLine);
    if (end > 0) {
      const rest = bodyLines.slice(end + 1).join("\n").replace(/^\s+/, "");
      return rest ? `${block}\n\n${rest}` : `${block}\n`;
    }
  }
  return body ? `${block}\n\n${body}` : `${block}\n`;
}
