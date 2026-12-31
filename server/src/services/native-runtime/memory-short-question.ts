/// <reference lib="es2024.string" />
// The short-question trial scores sentences by title overlap, vocabulary and length.
const skip = new Set(`smarty paul agent agents hold place please read reader writer look your then their pass work
best call here reply test january december commit version using github soon task time message more only from that
first this which what where before hands send change case three again after program nothing will without calls
notice changes next until hour second always apply when with made line hours today tonight build astra date private
chatgpt claude xhigh public shipping code answer right says must goes name text server sunday correct mine last
about follows between them small begin there into they also clear full start enough once knows written author local
exactly earlier`.split(/\s+/));
const key = /(?<![\p{L}\p{N}_])(?:SMA-\d+|(?<!-)[\p{L}\p{N}_-]+#\d+|[a-f0-9]{8,40}|[\p{L}\p{N}]+(?:[._-][\p{L}\p{N}]+){2,})(?![\p{L}\p{N}_])/giu;
const reviewSuffix = /(?<![,.: ])[,.: ]+\b(?:PASS|by (?:Thu|Fri|Mon|Sat|Sun|Wed|Tues|Jan|Dec)|best by|one reader)\b/i;
const boilerplate = /public text|go to GitHub|not for GitHub|^(?:From |For |If you|By |Please read|Read |When:|You.re|Your |git |mkdir |written)|attached|http|\/home\/|sha256|\.zip/i;

// Count characters, not UTF-16 code units, without expanding a long description.
export function firstCharacters(text: string, limit: number) {
  return Array.from(text.slice(0, limit * 2)).slice(0, limit).join("").toWellFormed();
}

function clean(text: string) {
  return text.replace(/\[([^\[\]]+)\]\([^()]+\)/g, "$1")
    .replace(/\b([a-f0-9]{8})[a-f0-9]{20,}\b/gi, "$1")
    .replace(/\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b/gi, " ")
    .replace(/https?:\/\/\S+|\((?:GPT|Claude|one reader|PASS|carried from)[^()]*\)/gi, " ")
    .replace(/\b(?:PRIVATE|CLAUDE SEATS ONLY|Shipping Code|Build \d+|Astra|GPT-6.3|xhigh)\b[:,]*/gi, " ")
    .replace(/\*\*|`/g, "").replace(/\s+/g, " ").replace(/^[,: -]+|(?<![,: -])[,: -]+$/g, "");
}

function vocabulary(text: string) {
  return new Set((text.toLowerCase().match(/[a-z0-9_-]{4,}/g) ?? []).filter(word => !skip.has(word)));
}

// The trial extracts IDs from the wake text; the task's own identifier is not a search term.
export function shortMemoryQuestion({ title, comment, description }: {
  title: string; comment?: string | null; description?: string | null; identifier?: string | null;
}): string {
  const subject = clean(title).split(reviewSuffix, 1)[0]!;
  const body = comment || description || "";
  const header = !comment && body.match(/\bSubject:\s*([^\n]+)/)?.[1];
  if (header) return firstCharacters(`${clean(header)} ${subject}`.trim(), 300);

  const topic = vocabulary(subject);
  let best = -Infinity;
  let sentence = "";
  for (const row of body.split(/(?<=[.!?])\s+|\n+/)) {
    const line = clean(row);
    const length = Array.from(line).length;
    if (length <= 30 || boilerplate.test(line)) continue;
    const words = vocabulary(line);
    let overlap = 0;
    for (const word of words) if (topic.has(word)) overlap++;
    const merit = 3 * overlap + Math.min(words.size - overlap, 10) + (line.search(key) >= 0 ? 2 : 0)
      + (line.includes("?") ? 3 : 0) - length / 75;
    if (merit > best) { best = merit; sentence = line; }
  }
  const ids = (clean(firstCharacters(body, 900)).match(key) ?? [])
    .filter(id => /\d/.test(id) && !subject.includes(id) && !sentence.includes(id)).slice(0, 2);
  return firstCharacters([...ids, subject, sentence].filter(Boolean).join(" "), 300);
}
