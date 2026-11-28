/** Seed-only disqualifiers, not archive exclusions or a general secret detector.
 * Keep the controller and embedded scanner on this same name policy. Reject
 * before stat/open/readlink/descent; a selected baseline cannot waive it.
 * See workspace-repositories.md, "Publisher clean audit", for owners/reasons.
 */
export const NATIVE_WORKSPACE_SEED_PATH_POLICY = Object.freeze({
  names: [
    ".paperclip", ".paperclip-runtime", ".codex", ".claude", ".claude.json", ".pi", ".acpx",
    ".ssh", ".aws", ".netrc", ".gitconfig", ".git-credentials", ".npmrc", ".pypirc", "kubeconfig", "id_rsa", "id_ed25519",
    "sessions", "archived_sessions", "durable-sessions", "pi-sessions", "session_index.jsonl", "history.jsonl",
  ],
  prefixes: [".env", ".paperclip-upload-"],
  suffixes: [".pem", ".key", ".p12", ".pfx"],
  pairs: [[".config", "gh"], [".config", "git"], [".docker", "config.json"], [".kube", "config"]],
  patterns: ["^(?:state|thread_history)_.*\\.sqlite(?:-.*)?$"],
});

export function nativeWorkspaceSeedPathDisqualified(relative: string): boolean {
  const parts = relative.toLowerCase().split("/");
  const policy = NATIVE_WORKSPACE_SEED_PATH_POLICY;
  return parts.some((part, i) => policy.names.includes(part)
    || policy.prefixes.some(prefix => part.startsWith(prefix))
    || policy.suffixes.some(suffix => part.endsWith(suffix))
    || policy.patterns.some(pattern => new RegExp(pattern).test(part))
    || policy.pairs.some(([parent, child]) => i > 0 && parts[i - 1] === parent && part === child));
}
