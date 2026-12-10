const REMOTE_EXECUTION_ENV_IDENTITY_KEYS = new Set([
  "PATH",
  "HOME",
  "PWD",
  "SHELL",
  "USER",
  "LOGNAME",
  "NVM_DIR",
  "TMPDIR",
  "TMP",
  "TEMP",
  "XDG_CONFIG_HOME",
  "XDG_CACHE_HOME",
  "XDG_DATA_HOME",
  "XDG_STATE_HOME",
  "XDG_RUNTIME_DIR",
]);

function readEnvValueCaseInsensitive(env: NodeJS.ProcessEnv, key: string): string | undefined {
  const direct = env[key];
  if (typeof direct === "string") return direct;
  const upper = key.toUpperCase();
  for (const [candidateKey, candidateValue] of Object.entries(env)) {
    if (candidateKey.toUpperCase() === upper && typeof candidateValue === "string") {
      return candidateValue;
    }
  }
  return undefined;
}

/**
 * Project only supplied adapter/runtime bindings. The caller keeps any
 * host-merged map separate. The inherited baseline is only a compatibility
 * filter for legacy identity entries; use an empty baseline when the caller
 * has separated the sources, so explicit guest identity values survive.
 */
export function sanitizeRemoteExecutionEnv(
  explicitEnv: NodeJS.ProcessEnv,
  inheritedEnv: NodeJS.ProcessEnv = process.env,
): Record<string, string> {
  return Object.fromEntries(Object.entries(explicitEnv).filter(
    (entry): entry is [string, string] => {
      const [key, value] = entry;
      if (typeof value !== "string") return false;
      return !REMOTE_EXECUTION_ENV_IDENTITY_KEYS.has(key.toUpperCase())
        || readEnvValueCaseInsensitive(inheritedEnv, key) !== value;
    },
  ));
}
import path from "node:path";

export function managedRemoteHomeEnvironment(home: string): Record<string, string> {
  return {
    HOME: home,
    XDG_CONFIG_HOME: path.posix.join(home, ".config"),
    XDG_DATA_HOME: path.posix.join(home, ".local", "share"),
    XDG_CACHE_HOME: path.posix.join(home, ".cache"),
    XDG_STATE_HOME: path.posix.join(home, ".local", "state"),
  };
}
