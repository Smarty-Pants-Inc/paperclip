// Fork: the one place that says what an environment_leases:read grant may be.
//
// environment_leases:read lets one named agent read its own company's environment lease rows
// through the board lease routes. The grant is unscoped only (scope: null), agent only, and is
// granted only by a board user with users:manage_permissions through
// PATCH /agents/:id/permission-grants. Invitation defaults and packages never carry it.
import { unprocessable } from "../errors.js";

export const ENVIRONMENT_LEASES_READ_PERMISSION = "environment_leases:read";

export const ENVIRONMENT_LEASES_READ_DROPPED_WARNING =
  "environment_leases:read was removed: it is granted only by a board user with users:manage_permissions, one agent at a time (PATCH /agents/:id/permission-grants), never through invitation defaults or a package import.";

type GrantLike = { permissionKey: string; scope?: unknown };

export function isEnvironmentLeasesReadGrant(grant: GrantLike): boolean {
  return grant.permissionKey === ENVIRONMENT_LEASES_READ_PERMISSION;
}

/** Refuses any scoped form: this grant is unscoped (null or absent, stored as null). */
export function assertEnvironmentLeasesReadGrantScopes(grants: GrantLike[]): void {
  for (const grant of grants) {
    if (!isEnvironmentLeasesReadGrant(grant)) continue;
    if (grant.scope !== undefined && grant.scope !== null) {
      throw unprocessable("An environment_leases:read grant is unscoped (scope: null); scoped grants are not supported");
    }
  }
}

/** The grant belongs to a named agent, never to a person or any other principal type. */
export function assertEnvironmentLeasesReadGrantPrincipals(principalType: string, grants: GrantLike[]): void {
  if (principalType === "agent") return;
  if (grants.some(isEnvironmentLeasesReadGrant)) {
    throw unprocessable("environment_leases:read can be granted only to an agent");
  }
}

/**
 * Invitation defaults never carry environment_leases:read, whoever creates them.
 * Returns the defaults without any environment_leases:read entry, and whether one was removed.
 */
export function stripEnvironmentLeasesReadFromDefaults<T>(defaults: T): { defaults: T; dropped: boolean } {
  let dropped = false;
  const walk = (value: unknown, depth: number): unknown => {
    if (depth > 8 || value === null || typeof value !== "object") return value;
    if (Array.isArray(value)) {
      const kept: unknown[] = [];
      for (const entry of value) {
        if (entry !== null && typeof entry === "object" && !Array.isArray(entry)
          && (entry as Record<string, unknown>).permissionKey === ENVIRONMENT_LEASES_READ_PERMISSION) {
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
