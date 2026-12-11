/**
 * A company's instructions prefix: Board-owned text that Paperclip puts first in a new agent's entry
 * instructions file, so every agent the company hires or creates starts from the same company rules,
 * whatever text its hirer supplied. `null` or blank turns it off.
 *
 * Idempotent, and the entry's own bytes are kept exactly:
 * - An entry that already starts with the prefix is returned unchanged (a hirer that pasted the current text).
 * - A leading older copy is replaced, not repeated, only between dedicated markers. The prefix's first line must
 *   be one whole comment with a colon inside it (`<!-- NAME: … -->`) and its last line one whole comment
 *   (`<!-- … -->`). The entry's first non-blank line must be such a whole comment starting with the same
 *   `<!-- NAME:`. The older copy runs through the first line equal to the prefix's last line; blank lines
 *   after it are dropped, nothing else. Anything else is never replaced.
 * - Otherwise the prefix, a blank line, then the entry as it was.
 */
export function withCompanyInstructionsPrefix(entry: string, prefix: string | null | undefined): string {
  const block = (prefix ?? "").trim();
  if (!block) return entry;
  if (entry.startsWith(block)) return entry;
  const lines = block.split("\n");
  const opening = dedicatedOpener(lines[0]!);
  const lastLine = lines[lines.length - 1]!.trim();
  if (lines.length > 1 && opening && wholeComment(lastLine)) {
    const leading = /^(?:[ \t]*\r?\n)*/.exec(entry)![0];
    const bodyLines = entry.slice(leading.length).split("\n");
    if (dedicatedOpener(bodyLines[0]!) === opening) {
      const end = bodyLines.findIndex((line, index) => index > 0 && line.trim() === lastLine);
      if (end > 0) {
        const rest = bodyLines.slice(end + 1).join("\n").replace(/^(?:[ \t]*\r?\n)*/, "");
        return rest ? `${block}\n\n${rest}` : `${block}\n`;
      }
    }
  }
  return entry ? `${block}\n\n${entry}` : `${block}\n`;
}

/** A line that is one whole HTML comment, nothing before or after it. */
function wholeComment(line: string): boolean {
  return /^<!--(?:(?!-->)[\s\S])*-->$/.test(line.trim());
}

/** For a line that is one whole comment with a colon inside it, the comment up to and including that colon. */
function dedicatedOpener(line: string): string | null {
  const text = line.trim();
  if (!wholeComment(text)) return null;
  const colon = text.indexOf(":");
  return colon > 4 && colon < text.length - 3 ? text.slice(0, colon + 1) : null;
}
