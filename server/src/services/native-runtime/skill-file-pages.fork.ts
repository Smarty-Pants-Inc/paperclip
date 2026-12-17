/**
 * Fork: the page size the Runner's tool authority gives load_skill and read_assigned_skill. Agents do not page, so a skill file is
 * returned whole up to this many UTF-16 characters. The tools' own defaults stay at upstream's (6,000 and 24,000), so upstream's
 * cells keep their meaning; the authority passes this size.
 */
export const SKILL_FILE_PAGE_CHARS = 64_000;
