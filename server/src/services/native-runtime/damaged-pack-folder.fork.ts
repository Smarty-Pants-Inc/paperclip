// Fork: the unpacked folder of a later provider pack is damaged, and a sleeping conversation goes on with the pack it has. That costs nobody
// anything, so the start stays as it is. But it is said: once in the log, and in the full health answer until the folder is whole again.
import { logger } from "../../middleware/logger.js";

// By the pack's digest, as the last start that wanted it found it. Health reads it and looks at no file.
const packs = new Map<string, "ok" | "mismatch">();

export function packFolderDamaged(digest: string, root: string, error: unknown) {
  if (packs.get(digest) !== "mismatch") logger.error({ packDigest: digest, root, reason: error instanceof Error ? error.message : String(error) },
    "A provider pack's folder on the server is damaged. Starts go on, and a conversation can stay on the pack it has");
  packs.set(digest, "mismatch");
}

export function packFolderWhole(digest: string) {
  if (packs.get(digest) === "mismatch") logger.info({ packDigest: digest }, "The provider pack's folder on the server is whole again");
  packs.set(digest, "ok");
}

export const packFolderHealth = () => packs.size ? { providerPacks: [...packs].map(([digest, state]) => ({ digest, state })) } : {};
