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

/** A page of a skill file: at most `chars` UTF-16 characters and at most `bytes` bytes of UTF-8 text. */
export type SkillPage = { chars: number; bytes: number };
/** 19 KiB of serialized result, through the end of the text field, sits under a harness's 20 KiB cut. (Stub: the bound is still on the raw UTF-8 text.) */
export const SKILL_FILE_PAGE: SkillPage = { chars: SKILL_FILE_PAGE_CHARS, bytes: 19 * 1024 };
/** Stub: reserves nothing yet. */
export const textFieldReserve = (_prefix: Record<string, unknown>) => 0;
/**
 * The end of the page that starts at `offset`: as far as both bounds allow, at a character boundary (a surrogate pair is never
 * split). A page always holds at least one character, so a reader following nextOffset always advances.
 */
export function skillPageEnd(text: string, offset: number, page: SkillPage, _reserved = 0): number {
  const limit = Math.min(offset + page.chars, text.length);
  let end = offset, used = 0;
  while (end < limit) {
    const code = text.codePointAt(end)!;
    const units = code > 0xffff ? 2 : 1;
    const size = code < 0x80 ? 1 : code < 0x800 ? 2 : code < 0x10000 ? 3 : 4;
    if (end + units > limit || (used + size > page.bytes && end > offset)) break;
    end += units;
    used += size;
  }
  return end;
}
