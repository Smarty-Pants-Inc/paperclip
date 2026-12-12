import { loadConfig } from "../config.js";

export {
  BOARD_ROUTE_ROOTS,
  type InventedHostLinkContext,
  mayContainInventedHostLink,
  relativizeInventedHostLinks,
} from "@paperclipai/shared/agent-invented-host-links";

let cachedOwnOrigin: string | null | undefined;

/**
 * This instance's configured public origin. Read once per process, and only
 * when a candidate link appears, because loading the config reads its file.
 */
export function instancePublicOrigin(): string | null {
  if (cachedOwnOrigin !== undefined) return cachedOwnOrigin;
  try {
    const base = loadConfig().authPublicBaseUrl;
    cachedOwnOrigin = base ? new URL(base).origin : null;
  } catch {
    cachedOwnOrigin = null;
  }
  return cachedOwnOrigin;
}
