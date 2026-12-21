/**
 * Fork: the page the Runner's tool authority gives load_skill and read_assigned_skill. Agents do not page, so a skill file is
 * returned whole when it fits, and otherwise in pages of up to this many UTF-16 characters. The tools' own defaults stay at their
 * tree's size, so its cells keep their meaning; the authority passes this page.
 */
export const SKILL_FILE_PAGE_CHARS = 64_000;

/**
 * What an agent reads when a file continues past a page. load_skill takes the versionId back for further pages; read_assigned_skill's
 * strict schema takes only skill, path and offset (the turn pins the version), so its line names no versionId.
 */
export const fileContinuesInstruction = (nextOffset: number, input: { versionId: boolean }) =>
  `The file continues: call again with offset ${nextOffset}${input.versionId ? " (and this versionId)" : ""} until nextOffset is null`;

/**
 * A page of a skill file: at most `chars` UTF-16 characters, and a COMPLETE item of at most `bytes` bytes as it is finally encoded for
 * the model. That encoding is JSON twice: the Runner writes the result into the tool item, and the direct MCP bridge writes the item as
 * a JSON string again (so a newline costs three bytes, a quote or backslash four, a control character seven). Fields on either side of
 * the text count, and nothing here depends on their order (the Runner's map sorts keys).
 */
export type SkillPage = { chars: number; bytes: number };
/** 19 KiB of final item sits under a harness's 20 KiB cut of one result, which loses what follows the cut. */
export const SKILL_FILE_PAGE: SkillPage = { chars: SKILL_FILE_PAGE_CHARS, bytes: 19 * 1024 };

/** The bytes of a value as it is finally encoded: JSON, then that JSON written as a JSON string. */
export const encodedItemBytes = (value: unknown): number => Buffer.byteLength(JSON.stringify(JSON.stringify(value)));

/**
 * What an item spends besides its text: every other field (at its longest: nextOffset, the continue line), the `text` key, and the
 * quotes around its content, as finally encoded. The text's own characters are counted by skillPageEnd.
 */
export const itemReserve = (item: Record<string, unknown>): number => encodedItemBytes({ ...item, text: "" });

const costs = new Map<number, number>();
/** The bytes one code point adds inside the text, as finally encoded. */
function encodedBytes(code: number): number {
  let size = costs.get(code);
  if (size === undefined) {
    // The two quotes of each string layer wrap the content: `"\"` before it and `\""` after it.
    size = Buffer.byteLength(JSON.stringify(JSON.stringify(String.fromCodePoint(code)))) - 6;
    costs.set(code, size);
  }
  return size;
}

/**
 * The end of the page that starts at `offset`: as far as both bounds allow, with `reserved` bytes (itemReserve) already spent and each
 * character counted as finally encoded, at a character boundary (a two-unit character is never split). A page always holds at least
 * one character, so a reader following nextOffset always advances.
 */
export function skillPageEnd(text: string, offset: number, page: SkillPage, reserved = 0): number {
  const limit = Math.min(offset + page.chars, text.length);
  let end = offset, used = 0;
  while (end < limit) {
    const code = text.codePointAt(end)!;
    const units = code > 0xffff ? 2 : 1;
    const size = encodedBytes(code);
    if (end + units > limit || (reserved + used + size > page.bytes && end > offset)) break;
    end += units;
    used += size;
  }
  return end;
}

/**
 * A list of entries cut to those whose final encoding fits `bytes` (at least one entry), for a field after the text that would
 * otherwise use up the page's room. The caller reports where the list continues.
 */
export function fitEntries<T>(entries: readonly T[], bytes: number): T[] {
  const fit: T[] = [];
  let used = 2;
  for (const entry of entries) {
    const size = encodedItemBytes(entry) + 2;
    if (fit.length > 0 && used + size > bytes) break;
    fit.push(entry);
    used += size;
  }
  return fit;
}
