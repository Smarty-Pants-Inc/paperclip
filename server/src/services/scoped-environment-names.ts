import { isDeepStrictEqual } from "node:util";
import { envBindingSchema, type EnvBinding } from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import { canonicalizeBinding } from "./secrets.js";

/**
 * Fork: the names in a project's or a routine's environment that only a person
 * may set. They choose how a program starts or where a model's requests go, for
 * every run in that scope. One list, for every road that writes such an environment.
 * Compared without case, like the runner's own reserved names.
 */
const PERSON_SET_NAMES = new Set([
  // Shells and the programs they find.
  "BASH_ENV", "ENV", "ZDOTDIR", "PATH", "HOME", "SHELL",
  // Language runtimes.
  "NODE_OPTIONS", "NODE_PATH", "NODE_TLS_REJECT_UNAUTHORIZED",
  "PYTHONSTARTUP", "PYTHONPATH", "PYTHONHOME", "PERL5OPT", "PERL5LIB", "RUBYOPT", "RUBYLIB",
  // The C library and OpenSSL.
  "GCONV_PATH", "GLIBC_TUNABLES", "OPENSSL_CONF", "OPENSSL_ENGINES", "OPENSSL_MODULES",
  // Certificate trust.
  "SSL_CERT_FILE", "SSL_CERT_DIR", "GIT_SSL_CAINFO", "NODE_EXTRA_CA_CERTS", "DENO_CERT", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE",
  // Programs and settings Git and gh start with (GIT_CONFIG_* is below).
  "GIT_SSH", "GIT_SSH_COMMAND", "GIT_ASKPASS", "SSH_ASKPASS", "GIT_EDITOR", "GIT_SEQUENCE_EDITOR", "GIT_PAGER", "GIT_EXTERNAL_DIFF",
  "GIT_PROXY_COMMAND", "GIT_EXEC_PATH", "GIT_TEMPLATE_DIR", "GH_CONFIG_DIR",
  // Settings folders and routes of the model programs (*_BASE_URL and *_API_BASE are below).
  "CLAUDE_CONFIG_DIR", "CODEX_HOME", "GEMINI_HOME", "GROK_HOME", "HERMES_HOME", "KIMI_CODE_HOME",
  "OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR", "ANTHROPIC_CUSTOM_HEADERS",
  "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX", "CLAUDE_CODE_USE_FOUNDRY", "GOOGLE_GENAI_USE_VERTEXAI",
  "NODE_USE_ENV_PROXY",
]);
const PERSON_SET_PATTERN = /^(?:PAPERCLIP_|LD_|DYLD_|GIT_CONFIG_)|_(?:BASE_URL|API_BASE|PROXY)$/;

function isPersonSetName(name: string): boolean {
  const upper = name.toUpperCase();
  return PERSON_SET_NAMES.has(upper) || PERSON_SET_PATTERN.test(upper);
}

function entriesOf(env: unknown): Record<string, unknown> {
  return env !== null && typeof env === "object" && !Array.isArray(env) ? env as Record<string, unknown> : {};
}

/** A stored value may predate typed bindings; compare what both mean, not how they are written. */
function meaning(value: unknown): unknown {
  const parsed = envBindingSchema.safeParse(value);
  return parsed.success ? canonicalizeBinding(parsed.data as EnvBinding) : value;
}

/** Why an agent may not save `next` over `current`, or null. A value that stays as it is needs no one's right. */
export function agentScopedEnvRefusal(current: unknown, next: unknown, place = "a project's or a routine's environment"): string | null {
  const before = entriesOf(current), after = entriesOf(next);
  const names = [...new Set([...Object.keys(before), ...Object.keys(after)])]
    .filter(name => isPersonSetName(name) && !isDeepStrictEqual(meaning(before[name]), meaning(after[name])))
    .sort();
  return names.length === 0 ? null
    : `Only a person who manages it can set, change or remove these names in ${place}: ${names.join(", ")}.`;
}

export function assertAgentMaySaveScopedEnv(current: unknown, next: unknown, place?: string): void {
  const refusal = agentScopedEnvRefusal(current, next, place);
  if (refusal) throw forbidden(refusal, { code: "scoped_environment_name_person_only" });
}

/** The same for a task's settings for its agent (assigneeAdapterOverrides); undefined leaves them as they are. */
export function assertAgentMaySaveTaskEnv(current: unknown, next: unknown): void {
  if (next === undefined) return;
  const env = (overrides: unknown) => entriesOf(entriesOf(overrides).adapterConfig).env;
  assertAgentMaySaveScopedEnv(env(current), env(next), "a task's settings for its agent");
}
