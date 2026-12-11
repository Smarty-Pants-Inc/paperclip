/**
 * A company's instructions prefix: Board-owned text that Paperclip puts first in a new agent's entry
 * instructions file, so every agent the company hires or creates starts from the same company rules,
 * whatever text its hirer supplied. `null` or blank turns it off.
 *
 * Idempotent, and the entry's own bytes are kept exactly:
 * - An entry that already starts with the prefix is returned unchanged (a hirer that pasted the current text).
 * - A leading older copy is replaced, not repeated, only when the prefix has dedicated markers: a first line
 *   `<!-- NAME: … -->` and a last line `<!-- … -->`. An older copy starts with the same `<!-- NAME:` and runs
 *   through the first line equal to the prefix's last line; blank lines after it are dropped, nothing else.
 * - Otherwise the prefix, a blank line, then the entry as it was.
 */
export function withCompanyInstructionsPrefix(entry: string, prefix: string | null | undefined): string {
  const block = (prefix ?? "").trim();
  if (!block) return entry;
  if (entry.startsWith(block)) return entry;
  const lines = block.split("\n");
  const firstLine = lines[0]!.trim();
  const lastLine = lines[lines.length - 1]!.trim();
  const opening = /^<!--[^:\n]*:/.exec(firstLine)?.[0];
  const marked = lines.length > 1 && opening !== undefined && /^<!--.*-->$/.test(lastLine);
  if (marked) {
    const leading = /^(?:[ \t]*\r?\n)*/.exec(entry)![0];
    const body = entry.slice(leading.length);
    if (body.startsWith(opening)) {
      const bodyLines = body.split("\n");
      const end = bodyLines.findIndex((line, index) => index > 0 && line.trim() === lastLine);
      if (end > 0) {
        const rest = bodyLines.slice(end + 1).join("\n").replace(/^(?:[ \t]*\r?\n)*/, "");
        return rest ? `${block}\n\n${rest}` : `${block}\n`;
      }
    }
  }
  return entry ? `${block}\n\n${entry}` : `${block}\n`;
}
