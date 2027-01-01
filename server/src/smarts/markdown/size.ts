// What can be told of a text before anybody reads it as Markdown.

// A file header is one block, not a divider followed by a setext heading.
// Leave the newline following the closing delimiter to the next block.
export function headerLength(text: string) {
  const opening = /^\uFEFF?---[ \t]*(?:\r\n?|\n)/.exec(text);
  if (!opening) return 0;
  const closing = /^---[ \t]*$/gm;
  closing.lastIndex = opening[0].length;
  const match = closing.exec(text);
  return match ? closing.lastIndex : 0;
}

// Avoid feeding resource-amplifying inputs (deep containers, delimiter
// storms, or hundreds of thousands of blocks) to an unbounded parser.
export function expensive(text: string) {
  if (text.length > 2_000_000) return true;
  let lines = 0;
  let punctuation = 0;
  // The parser's time for a table grows with the square of its cells: 4,500 rows take three seconds.
  let bars = 0;
  for (const ch of text) {
    if (ch === "|" && ++bars > 8_000) return true;
    if ((ch === "\n" || ch === "\r") && ++lines > 20_000) return true;
    if ("*_`[~>|".includes(ch) && ++punctuation > 40_000) return true;
  }
  return /^[ \t]*(?:>[ \t]*){80}|^[ \t]*(?:[-+*][ \t]+){80}|[\[*_`~]{512}/m.test(text);
}

/**
 * About how many bytes a text takes once it is a page of lines, as it is stored: rather too many than too few. Infinity if it
 * would take too long to read. Ask this first: a thread that runs out of memory can take its whole process with it.
 */
export function storedBytes(markdown: string): number {
  if (expensive(markdown.slice(headerLength(markdown)))) return Infinity;
  let bytes = 3 * Buffer.byteLength(markdown);
  let fenced = false;
  for (const line of markdown.split("\n")) {
    if (/^\s*(```|~~~)/.test(line)) fenced = !fenced;
    if (fenced || !line.trim()) continue;
    bytes += (/^\s*\|/.test(line) ? 200 : 650) + 90 * (line.match(/[*_`[|~]/g)?.length ?? 0);
  }
  return bytes;
}
