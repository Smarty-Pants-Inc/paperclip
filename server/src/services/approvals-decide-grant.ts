// Fork: approvals:decide is a person's own delegation to their CURRENT main agent.
// It is never carried by invitation defaults or company packages, it is granted and revoked only
// by that person for that agent through PATCH /agents/:id/permission-grants, and the binding is
// checked again when the grant is used.
import type { Db } from "@paperclipai/db";
import { primaryAgentOf } from "./primary-agent.js";

export const APPROVALS_DECIDE_PERMISSION = "approvals:decide";

export const APPROVALS_DECIDE_DROPPED_WARNING =
  "approvals:decide was removed: it is a person's own delegation to their current main agent, granted only with PATCH /agents/:id/permission-grants, never through invitation defaults or a package import.";

export async function isPersonsCurrentMainAgent(
  db: Db,
  companyId: string,
  userId: string,
  agentId: string,
): Promise<boolean> {
  return (await primaryAgentOf(db, companyId, userId)) === agentId;
}

/**
 * Invitation defaults never carry approvals:decide, whoever creates them. Returns the defaults
 * without any approvals:decide entry, and whether one was removed.
 */
export function stripApprovalsDecideFromDefaults<T>(defaults: T): { defaults: T; dropped: boolean } {
  let dropped = false;
  const walk = (value: unknown, depth: number): unknown => {
    if (depth > 8 || value === null || typeof value !== "object") return value;
    if (Array.isArray(value)) {
      const kept: unknown[] = [];
      for (const entry of value) {
        if (entry !== null && typeof entry === "object" && !Array.isArray(entry)
          && (entry as Record<string, unknown>).permissionKey === APPROVALS_DECIDE_PERMISSION) {
          dropped = true;
          continue;
        }
        kept.push(walk(entry, depth + 1));
      }
      return kept;
    }
    const out: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(value as Record<string, unknown>)) out[key] = walk(entry, depth + 1);
    return out;
  };
  const result = walk(defaults, 0) as T;
  return { defaults: dropped ? result : defaults, dropped };
}
