// Fork: what a save of the task's files left out because the sandbox's user has no right to read it. No imports: the
// archive, the check before a turn's end, the prompt and the notice all use it. Names are for the agent's text only.

export type ClosedEntry = { path: string; uid: number; mode: number };

/** The execution workspace's metadata key for the last save's list. It is never served to a person. */
export const UNREADABLE_FILES_KEY = "unreadableFiles";
/** A save that would leave out more than this is refused as a whole, as is one whose repository can't be read. */
export const MAX_LEFT_OUT = 300;
/** The agent's next turn hears whole names while they fit into this many characters, and the number of the rest. */
export const MAX_NAMED_CHARS = 4_000;

export function readClosedEntries(value: unknown): ClosedEntry[] {
  return (Array.isArray(value) ? value as Array<Record<string, unknown> | null> : []).flatMap(entry =>
    typeof entry?.path === "string" && Number.isSafeInteger(entry.uid) && Number.isSafeInteger(entry.mode)
      ? [{ path: entry.path, uid: entry.uid as number, mode: (entry.mode as number) & 0o777 }] : []);
}

export function closedEntryName({ path, uid, mode }: ClosedEntry): string {
  return `${JSON.stringify(path)} (owner ${uid === 0 ? "root" : `uid ${uid}`}, rights ${mode.toString(8).padStart(4, "0")})`;
}

/** What the next turn's agent hears of the last save: what to do and how many first, then the names. */
export function unreadableFilesNotice(entries: readonly ClosedEntry[]): string | null {
  if (!entries.length) return null;
  const named: string[] = [];
  let room = MAX_NAMED_CHARS;
  for (const entry of entries) {
    const name = closedEntryName(entry);
    if (name.length <= room) { named.push(name); room -= name.length; }
  }
  const more = entries.length - named.length;
  return "This is a Paperclip system notice, not a message from a person. The last save of your workspace left out "
    + `${entries.length === 1 ? "1 entry" : `${entries.length} entries`} that its user is not allowed to read; all other files were saved. `
    + "Nobody deleted these entries: one that is missing now was only not in the save this sandbox was made from. "
    + "Do not commit or report it as deleted; make it anew if you need it. One that is still here is lost when the sandbox is replaced: "
    + "if you need it, make it readable for your own user, but not a secret for others."
    + `${named.length ? ` From the workspace root: ${named.join(", ")}.` : ""}${more ? ` ${more}${named.length ? " more" : ""} not named; those still here: find . ! -readable` : ""}`;
}
