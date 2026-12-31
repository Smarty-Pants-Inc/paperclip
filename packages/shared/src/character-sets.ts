/**
 * Character sets beside Paperclip's own cap-v1. The fork ships none; a brand pack's build pass replaces this file.
 * `defaultVersion` is the set every agent wears when its record holds cap-v1; an uploaded picture still wins where it is shown.
 * `rolePalettes` gives an agent on that set the palette of its role, so that its colour says its job.
 */
export const PACK_CHARACTER_SETS: { versions: readonly string[]; defaultVersion: string | null; rolePalettes?: Readonly<Record<string, string>> } = { versions: [], defaultVersion: null };
