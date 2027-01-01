// Whether a text on a task already says another one. In doubt it doesn't: a line that shows twice does less harm than an
// answer that nobody sees.

/** White space inside code is kept as written, by signs that no text has. */
const keep = (code: string) => code.replace(/\r\n?/g, "\n").replace(/[ \t]+(?=\n|$)/g, "")
  .replace(/ /g, "\uE000").replace(/\t/g, "\uE001").replace(/\n/g, "\uE002");

/** The lines of a text. Spacing doesn't count, except in code: a fenced or indented block, or a span between backticks. */
function linesOf(text: string): string[] {
  const lines: string[] = [];
  let code: string[] = [], fence: string | null = null, blank = true;
  const endCode = () => { if (code.length) lines.push(keep(code.join("\n").replace(/\n+$/, ""))); code = []; };
  for (const line of text.replace(/\r\n?/g, "\n").split("\n")) {
    const mark = /^ {0,3}(`{3,}|~{3,})/.exec(line)?.[1];
    if (fence) {
      code.push(line);
      if (mark && mark[0] === fence[0] && mark.length >= fence.length && !line.trim().slice(mark.length).trim()) { fence = null; endCode(); blank = true; }
    } else if (mark) {
      endCode(); fence = mark; code.push(line);
    } else if (/^(?: {4}| {0,3}\t)/.test(line) && (blank || code.length)) code.push(line);
    else if (!line.trim() && code.length) code.push("");
    else {
      endCode();
      const plain = line.replace(/(`+)(?!`)(.+?)(?<!`)\1(?!`)/g, keep).replace(/\s+/g, " ").trim();
      if (plain) lines.push(plain);
      blank = !plain;
    }
  }
  endCode();
  return lines;
}

/** Calls `fits` for each place where the part stands in the text, word for word. */
function found(text: string, part: string, fits: (all: string, from: number, to: number, starts: Set<number>, ends: Set<number>) => boolean): boolean {
  const lines = linesOf(text), all = lines.join(" "), whole = linesOf(part).join(" ");
  const starts = new Set<number>(), ends = new Set<number>();
  let at = 0;
  for (const line of lines) { starts.add(at); ends.add(at + line.length); at += line.length + 1; }
  for (let from = whole ? all.indexOf(whole) : -1; from >= 0; from = all.indexOf(whole, from + 1))
    if (fits(all, from, from + whole.length, starts, ends)) return true;
  return false;
}

/** The text holds the part on lines of its own. Other line breaks don't count. */
export const holdsOnItsOwn = (text: string, part: string) => found(text, part, (_all, from, to, starts, ends) => starts.has(from) && ends.has(to));

/** The same for two texts of one finish, where the part can also be whole sentences inside a line. A short one can't: "No. 42" doesn't say "No.". */
export const repeatsSentences = (text: string, part: string) => found(text, part, (all, from, to, starts, ends) =>
  (starts.has(from) && ends.has(to)) || (all.slice(from, to).split(" ").length >= 4 &&
    (starts.has(from) || /[.!?…。！？]["'”’)*_]* $/.test(all.slice(Math.max(0, from - 6), from))) &&
    (ends.has(to) || (all[to] === " " && /[.!?…。！？]["'”’)*_]*$/.test(all.slice(Math.max(0, to - 6), to))))));
