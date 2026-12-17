/**
 * Fork: the page size the Runner's tool authority gives load_skill and read_assigned_skill. Agents do not page, so a skill file is
 * returned whole up to this many UTF-16 characters. The tools' own defaults stay at upstream's (6,000 and 24,000), so upstream's
 * cells keep their meaning; the authority passes this size.
 */
export const SKILL_FILE_PAGE_CHARS = 64_000;

/**
 * What an agent reads when a file continues past a page. load_skill takes the versionId back for further pages; read_assigned_skill's
 * strict schema takes only skill, path and offset (the turn pins the version), so its line names no versionId.
 */
export const fileContinuesInstruction = (nextOffset: number, input: { versionId: boolean }) =>
  `The file continues: call again with offset ${nextOffset}${input.versionId ? " (and this versionId)" : ""} until nextOffset is null`;

/**
 * A page of a skill file: at most `chars` UTF-16 characters, and at most `bytes` serialized UTF-8 bytes of the result from its start
 * through the end of the text field (the fields before the text, the key, and the page as JSON escapes it).
 */
export type SkillPage = { chars: number; bytes: number };
/** 19 KiB through the end of the text field sits under a harness's 20 KiB cut of one result, which loses every field after the text. */
export const SKILL_FILE_PAGE: SkillPage = { chars: SKILL_FILE_PAGE_CHARS, bytes: 19 * 1024 };
/**
 * The serialized bytes a result spends before its escaped text content: its fields before the text, the comma, the `"text":` key
 * and the two quotes. Put every field that precedes `text` in `prefix`, with the longest values it can take (nextOffset, the
 * continue line), so the bound holds whichever page it turns out to be.
 */
export function textFieldReserve(prefix: Record<string, unknown>): number {
  const json = JSON.stringify(prefix);
  return Buffer.byteLength(json.slice(0, -1)) + (json.length > 2 ? 1 : 0) + Buffer.byteLength('"text":') + 2;
}
/** The serialized bytes of one code point inside a JSON string (JSON.stringify's escapes). */
function escapedBytes(code: number): number {
  if (code < 0x20) return code === 8 || code === 9 || code === 10 || code === 12 || code === 13 ? 2 : 6;
  if (code === 0x22 || code === 0x5c) return 2;
  if (code < 0x80) return 1;
  if (code < 0x800) return 2;
  if (code >= 0xd800 && code <= 0xdfff) return 6; // a lone surrogate is written as \udXXX
  return code < 0x10000 ? 3 : 4;
}
/**
 * The end of the page that starts at `offset`: as far as both bounds allow, counting each character as JSON writes it and `reserved`
 * bytes (textFieldReserve) already spent, at a character boundary (a two-unit character is never split). A page always holds at
 * least one character, so a reader following nextOffset always advances.
 */
export function skillPageEnd(text: string, offset: number, page: SkillPage, reserved = 0): number {
  const limit = Math.min(offset + page.chars, text.length);
  let end = offset, used = 0;
  while (end < limit) {
    const code = text.codePointAt(end)!;
    const units = code > 0xffff ? 2 : 1;
    const size = escapedBytes(code);
    if (end + units > limit || (reserved + used + size > page.bytes && end > offset)) break;
    end += units;
    used += size;
  }
  return end;
}
