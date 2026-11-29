import { PROJECT_REPOSITORIES_DIR, PROJECT_REPOSITORY_PATH_PATTERN, isProjectRepositoryPath } from "@paperclipai/adapter-utils/git-workspace-sync";

/** Seed-only disqualifiers, not archive exclusions or a general secret detector.
 * Keep the controller and embedded scanner on this same name policy. Reject
 * before stat/open/readlink/descent; a selected baseline cannot waive it.
 * See workspace-repositories.md, "Publisher clean audit", for owners/reasons.
 */
export const NATIVE_WORKSPACE_SEED_PATH_POLICY = Object.freeze({
  names: [
    ".codex", ".claude", ".claude.json", ".pi", ".acpx",
    ".ssh", ".aws", ".netrc", ".gitconfig", ".git-credentials", ".npmrc", ".pypirc", "kubeconfig", "id_rsa", "id_ed25519",
    "sessions", "archived_sessions", "durable-sessions", "pi-sessions", "session_index.jsonl", "history.jsonl",
  ],
  prefixes: [".env", ".paperclip"],
  suffixes: [".pem", ".key", ".p12", ".pfx"],
  pairs: [[".config", "gh"], [".config", "git"], [".docker", "config.json"], [".kube", "config"]],
  patterns: ["^(?:state|thread_history)_.*\\.sqlite(?:-.*)?$"],
  managedRepositories: { directory: PROJECT_REPOSITORIES_DIR, pathPattern: PROJECT_REPOSITORY_PATH_PATTERN.source },
});

export function nativeWorkspaceSeedPathDisqualified(relative: string, kind?: "dir" | "file" | "symlink"): boolean {
  const raw = relative.split("/"), parts = relative.toLowerCase().split("/");
  const policy = NATIVE_WORKSPACE_SEED_PATH_POLICY;
  // Only the exact, top-level stock container is exempt. Its checkout child
  // uses the server's rule; ordinary descendants still receive every guard.
  const managed = raw[0] === policy.managedRepositories.directory
    && (raw.length === 1 || isProjectRepositoryPath(raw.slice(0, 2).join("/")));
  if (managed && raw.length <= 2 && kind !== undefined && kind !== "dir") return true;
  return parts.some((part, i) => !(managed && i === 0) && (policy.names.includes(part)
    || policy.prefixes.some(prefix => part.startsWith(prefix))
    || policy.suffixes.some(suffix => part.endsWith(suffix))
    || policy.patterns.some(pattern => new RegExp(pattern).test(part))
    || policy.pairs.some(([parent, child]) => i > 0 && parts[i - 1] === parent && part === child)));
}

/** A checkout declaration is one level; its contents may be arbitrarily nested. */
export function nativeWorkspaceSeedRepositoryPathDisqualified(relative: string): boolean {
  const directory = NATIVE_WORKSPACE_SEED_PATH_POLICY.managedRepositories.directory;
  return nativeWorkspaceSeedPathDisqualified(relative)
    || ((relative === directory || relative.startsWith(`${directory}/`)) && !isProjectRepositoryPath(relative));
}
