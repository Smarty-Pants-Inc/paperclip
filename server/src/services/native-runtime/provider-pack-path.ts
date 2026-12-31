import { isAbsolute } from "node:path";

type Env = Record<string, string | undefined>;

/** The path a `<setting>` map ({"<environment id>": "/absolute/path"}) gives this environment. A broken map fails for every environment. */
function pathByEnvironment(setting: string, what: string, environmentId: string | null | undefined, env: Env): string | undefined {
  const raw = env[setting]?.trim();
  if (!raw) return undefined;
  let map: unknown;
  try { map = JSON.parse(raw); } catch { map = null; }
  if (!map || typeof map !== "object" || Array.isArray(map)
    || Object.values(map).some(path => typeof path !== "string" || !path.trim() || !isAbsolute(path.trim()))) {
    throw new Error(`${setting} must map environment ids to absolute ${what} paths`);
  }
  return environmentId && Object.hasOwn(map, environmentId) ? (map as Record<string, string>)[environmentId]!.trim() : undefined;
}

/**
 * Smarty seam (11-28): the provider pack an environment's runs use.
 * PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT maps environment ids to pack paths
 * ({"<environment id>": "/srv/provider-pack/p124"}). An environment not in it keeps the server's
 * PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH, so a new pack can serve new environments while
 * every existing environment (and its conversations) keeps the pack it has.
 */
export function providerPackPathForEnvironment(
  environmentId: string | null | undefined,
  env: Env = process.env,
): string | undefined {
  return pathByEnvironment("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", "pack", environmentId, env)
    ?? (env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH?.trim() || undefined);
}

/**
 * The same for the Runner program (runnerd) that the server puts into an environment's sandboxes.
 * PAPERCLIP_RUNNER_REMOTE_BINARY_PATH_BY_ENVIRONMENT maps environment ids to program files, so a
 * changed program can serve one environment first. An environment not in it keeps the server's
 * PAPERCLIP_RUNNER_REMOTE_BINARY_PATH, and without that the program of the server's own release.
 */
export function runnerBinaryPathForEnvironment(
  environmentId: string | null | undefined,
  env: Env = process.env,
): string | undefined {
  return pathByEnvironment("PAPERCLIP_RUNNER_REMOTE_BINARY_PATH_BY_ENVIRONMENT", "Runner program", environmentId, env)
    ?? (env.PAPERCLIP_RUNNER_REMOTE_BINARY_PATH?.trim() || undefined);
}
