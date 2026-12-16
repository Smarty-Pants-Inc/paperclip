import { isOpenRouterUrl, openRouterCodexHeaders } from "./openrouter-attribution.js";
import { randomUUID } from "node:crypto";
import { constants, readFileSync } from "node:fs";
import {
  chmod,
  cp,
  lstat,
  mkdir,
  open,
  readdir,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { hostname } from "node:os";
import { basename as pathBasename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { parse as parseToml } from "smol-toml";
import { codexObservabilityToml } from "./agent-observability.js";

import type { NativeRuntimeContextSnapshot } from "../contracts/runtime-context.js";

async function assertSafeTree(root: string, child = ""): Promise<void> {
  const directory = child ? join(root, child) : root;
  const directoryStat = await lstat(directory);
  if (directoryStat.isSymbolicLink()) {
    throw new Error(
      `runtime context asset contains a symlink: ${child || "."}`,
    );
  }
  if (!directoryStat.isDirectory()) {
    throw new Error("runtime context asset root must be a directory");
  }
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const childRelative = child ? `${child}/${entry.name}` : entry.name;
    const stat = await lstat(join(root, childRelative));
    if (stat.isSymbolicLink()) {
      throw new Error(
        `runtime context asset contains a symlink: ${childRelative}`,
      );
    }
    if (stat.isDirectory()) await assertSafeTree(root, childRelative);
    else if (!stat.isFile()) {
      throw new Error(
        `runtime context asset contains an unsupported file: ${childRelative}`,
      );
    }
  }
}

function safeMaterializationTarget(root: string, runtimeName: string): string {
  const segments = runtimeName.split("/");
  if (
    runtimeName.startsWith("/")
    || runtimeName.includes("\\")
    || runtimeName.includes("\0")
    || segments.some((segment) => /[<>:"|?*\u0000-\u001f\u007f]/u.test(segment))
    || segments.some((segment) => !segment || segment === "." || segment === "..")
    || segments.some((segment) => !segment.replace(/[ .]+$/u, ""))
    || segments.some(isWin32ReservedPathSegment)
  ) {
    throw new Error("runtime context skill name must be a safe relative path");
  }
  const target = resolve(root, runtimeName);
  const relation = relative(resolve(root), target);
  if (
    relation === ""
    || relation === ".."
    || relation.startsWith(`..${sep}`)
    || isAbsolute(relation)
  ) {
    throw new Error("runtime context skill name must stay inside the skills home");
  }
  return target;
}

function isWin32ReservedPathSegment(segment: string): boolean {
  const basename = segment
    .normalize("NFC")
    .split(".", 1)[0]!
    .replace(/[ .]+$/u, "")
    .toUpperCase();
  return /^(?:CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|COM[1-9¹²³]|LPT[1-9¹²³])$/u.test(
    basename,
  );
}

function yamlNameValue(name: string): string {
  return /^[A-Za-z0-9._-]+$/u.test(name) ? name : JSON.stringify(name);
}

async function alignSkillRuntimeName(
  skillRoot: string,
  runtimeName: string,
): Promise<void> {
  const skillFile = join(skillRoot, "SKILL.md");
  const markdown = await readFile(skillFile, "utf8").catch(
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT" || error.code === "EISDIR") return null;
      throw error;
    },
  );
  if (markdown === null) return;
  const opening = /^---\r?\n/u.exec(markdown);
  if (!opening) return;
  const rest = markdown.slice(opening[0].length);
  const closing = /^---(?:\r?\n|$)/mu.exec(rest);
  if (!closing) return;
  const lines = rest.slice(0, closing.index).match(/[^\n]*\n|[^\n]+$/gu) ?? [];
  const firstField = lines.find((line) => line.trim() && !line.trimStart().startsWith("#"));
  if (!firstField) return;
  const indent = firstField.match(/^ */u)![0];
  const nameIndex = lines.findIndex((line) =>
    line.startsWith(indent) && /^name[ \t]*:/u.test(line.slice(indent.length)),
  );
  if (nameIndex < 0) return;
  let nameEnd = nameIndex + 1;
  for (let index = nameEnd; index < lines.length; index += 1) {
    const line = lines[index]!;
    if (!line.trim() || line.trimStart().startsWith("#")) continue;
    if (line.match(/^ */u)![0].length <= indent.length) break;
    nameEnd = index + 1;
  }
  const eol = lines[nameIndex]!.endsWith("\r\n") ? "\r\n" : "\n";
  lines.splice(nameIndex, nameEnd - nameIndex, `${indent}name: ${yamlNameValue(runtimeName)}${eol}`);
  const aligned = opening[0] + lines.join("") + rest.slice(closing.index);
  if (aligned === markdown) return;
  await chmod(skillFile, 0o644);
  await writeFile(skillFile, aligned, { mode: 0o644 });
}

function portableRuntimeNameKey(runtimeName: string): string {
  // Skill assignments must remain unambiguous when the same context is moved
  // between the case-sensitive Linux runner and the case-insensitive default
  // filesystems on macOS or Windows. NFC also catches composed/decomposed
  // aliases, while per-segment trimming matches Win32's treatment of trailing
  // dots and spaces before either spelling reaches the staging tree.
  return runtimeName
    .normalize("NFC")
    .split("/")
    .map((segment) => segment.replace(/[ .]+$/u, ""))
    .join("/")
    .toLowerCase();
}

async function protectStagedTree(root: string): Promise<void> {
  const rootHandle = await open(
    root,
    constants.O_RDONLY
      | (constants.O_NOFOLLOW ?? 0)
      | (constants.O_DIRECTORY ?? 0),
  );
  try {
    const opened = await rootHandle.stat();
    if (!opened.isDirectory()) {
      throw new Error("staged runtime context root must be a directory");
    }
    for (const entry of await readdir(root, { withFileTypes: true })) {
      const child = join(root, entry.name);
      if (entry.isDirectory()) {
        await protectStagedTree(child);
        continue;
      }
      const childHandle = await open(
        child,
        constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0),
      );
      try {
        const openedChild = await childHandle.stat();
        if (!openedChild.isFile()) {
          throw new Error("staged runtime context asset must be a regular file");
        }
        await childHandle.chmod(openedChild.mode & 0o555);
      } finally {
        await childHandle.close();
      }
    }
    // Seal directories only after their descendants. Traversal needs execute
    // permission, but provider processes must not be able to rewrite assigned
    // skills after the immutable snapshot has been published.
    await rootHandle.chmod(0o555);
  } finally {
    await rootHandle.close();
  }
}

async function unprotectMaterializedTree(root: string): Promise<void> {
  const rootHandle = await open(
    root,
    constants.O_RDONLY
      | (constants.O_NOFOLLOW ?? 0)
      | (constants.O_DIRECTORY ?? 0),
  );
  try {
    const opened = await rootHandle.stat();
    if (!opened.isDirectory()) {
      throw new Error("materialized runtime context root must be a directory");
    }
    // Restore directory mutation before descending so every child can be
    // unlinked. Handles plus O_NOFOLLOW keep cleanup inside the sealed tree.
    await rootHandle.chmod(0o700);
    for (const entry of await readdir(root, { withFileTypes: true })) {
      const child = join(root, entry.name);
      if (entry.isDirectory()) {
        await unprotectMaterializedTree(child);
        continue;
      }
      const childHandle = await open(
        child,
        constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0),
      );
      try {
        const openedChild = await childHandle.stat();
        if (!openedChild.isFile()) {
          throw new Error("materialized runtime context asset must be a regular file");
        }
        await childHandle.chmod(0o600);
      } finally {
        await childHandle.close();
      }
    }
  } finally {
    await rootHandle.close();
  }
}

async function removeMaterializedTree(
  skillsHome: string,
  removeTree: (path: string) => Promise<void>,
): Promise<void> {
  const exists = await lstat(skillsHome).then(
    () => true,
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return false;
      throw error;
    },
  );
  if (!exists) return;
  await unprotectMaterializedTree(skillsHome);
  await removeTree(skillsHome);
}

/** Removes a previously sealed skills snapshot at an explicit lifecycle boundary. */
export async function releaseMaterializedNativeRuntimeSkills(
  skillsHome: string,
): Promise<void> {
  await removeMaterializedTree(
    skillsHome,
    (path) => rm(path, { recursive: true, force: true }),
  );
}

export async function materializeNativeRuntimeSkills(
  context: NativeRuntimeContextSnapshot | null,
  skillsHome: string,
  dependencies: {
    /** Internal test seam for failed staging cleanup coverage. */
    removeTree?: (path: string) => Promise<void>;
    /** Internal test seam for publication failure coverage. */
    renameTree?: (source: string, destination: string) => Promise<void>;
    /** Runs once the destination is known fresh, immediately before publication. */
    beforePublish?: () => Promise<void>;
  } = {},
): Promise<void> {
  const removeTree =
    dependencies.removeTree ??
    ((path: string) => rm(path, { recursive: true, force: true }));
  const renameTree = dependencies.renameTree ?? rename;
  if (context) {
    const runtimeNames = new Set<string>();
    for (const skill of context.skills) {
      safeMaterializationTarget(skillsHome, skill.runtimeName);
      const runtimeName = portableRuntimeNameKey(skill.runtimeName);
      if (runtimeNames.has(runtimeName)) {
        throw new Error("runtime context skill names must not overlap");
      }
      runtimeNames.add(runtimeName);
    }
    for (const runtimeName of runtimeNames) {
      const segments = runtimeName.split("/");
      for (let length = 1; length < segments.length; length += 1) {
        if (runtimeNames.has(segments.slice(0, length).join("/"))) {
          throw new Error("runtime context skill names must not overlap");
        }
      }
    }
    for (const skill of context.skills) {
      await assertSafeTree(skill.bundle.rootPath);
    }
  }

  const skillsHomeExists = await lstat(skillsHome).then(
    () => true,
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return false;
      throw error;
    },
  );
  if (skillsHomeExists) {
    throw new Error(
      "runtime context skills home must be a fresh destination",
    );
  }

  const parent = dirname(skillsHome);
  const nonce = randomUUID();
  const stagingHome = join(parent, `.paperclip-skills-staging-${nonce}`);
  await mkdir(parent, { recursive: true, mode: 0o700 });
  await chmod(parent, 0o700);
  await mkdir(stagingHome, { mode: 0o700 });
  try {
    for (const skill of context?.skills ?? []) {
      const target = safeMaterializationTarget(stagingHome, skill.runtimeName);
      await cp(skill.bundle.rootPath, target, {
        recursive: true,
        force: false,
        errorOnExist: true,
        dereference: false,
        verbatimSymlinks: true,
      });
      await assertSafeTree(target);
      await alignSkillRuntimeName(target, skill.runtimeName);
      await protectStagedTree(target);
    }

    // The caller supplies a new isolated home for each provider launch. Never
    // move an existing assignment out of its canonical path: a failed bounded
    // rollback cannot portably guarantee that name is restored on every
    // filesystem. Publication therefore targets only a fresh destination.
    await dependencies.beforePublish?.();
    await renameTree(stagingHome, skillsHome);
  } catch (error) {
    // Cleanup is best effort and must not replace the publication failure that
    // explains why no runtime snapshot was installed.
    await removeMaterializedTree(stagingHome, removeTree).catch(() => undefined);
    throw error;
  }
}

const SKILLS_OWNER_FILE = ".paperclip-skills-owner.json";
const SKILLS_OWNER_SCHEMA = "paperclip.runner.skills-owner.v1";
// Held once per process even if this module is loaded more than once, so a
// second copy cannot mistake this process's live launch for another process's.
const skillsOwnership = ((globalThis as Record<symbol, unknown>)[
  Symbol.for("paperclip.runner.skills-ownership.v1")
] ??= {
  /** Another value in an owner record names another controller process. */
  controllerInstance: randomUUID(),
  /** Launches of this process that may still use the snapshot they staged. */
  liveLaunches: new Set<string>(),
  homeQueues: new Map<string, Promise<unknown>>(),
}) as {
  controllerInstance: string;
  liveLaunches: Set<string>;
  homeQueues: Map<string, Promise<unknown>>;
};

type SkillsOwnerRecord = {
  schema: typeof SKILLS_OWNER_SCHEMA;
  launch: string;
  controllerInstance: string;
  host: string;
  bootId: string | null;
  pid: number;
  processStartedAt: string | null;
  stagedAt: string;
};

/**
 * The launch that stages a Codex skills snapshot. The snapshot stays in the
 * retained session home after the launch ends, so the next start must be able
 * to tell a snapshot nobody can still be using from one a live launch holds.
 */
export interface NativeRuntimeSkillsOwner {
  readonly launch: string;
  /** Call only once this launch can no longer use its snapshot. */
  release(): void;
}

export function createNativeRuntimeSkillsOwner(): NativeRuntimeSkillsOwner {
  const launch = randomUUID();
  skillsOwnership.liveLaunches.add(launch);
  return { launch, release: () => { skillsOwnership.liveLaunches.delete(launch); } };
}

function kernelBootId(): string | null {
  try {
    return readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim() || null;
  } catch {
    return null;
  }
}

/** Kernel start time of a live process, so a reused pid is not mistaken for it. */
function processStartedAt(pid: number): string | null {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
    // Field 22 of proc(5) stat; the command name before it may contain spaces.
    return stat.slice(stat.lastIndexOf(")") + 2).split(" ")[19] || null;
  } catch {
    return null;
  }
}

async function readSkillsOwner(codexHome: string): Promise<SkillsOwnerRecord | null> {
  try {
    const stored = await readSourceCodexAuth(join(codexHome, SKILLS_OWNER_FILE));
    if (!stored || stored.length > 4096) return null;
    const owner = JSON.parse(stored.toString("utf8")) as Partial<SkillsOwnerRecord> | null;
    if (
      owner?.schema !== SKILLS_OWNER_SCHEMA
      || typeof owner.launch !== "string" || !owner.launch
      || typeof owner.controllerInstance !== "string" || !owner.controllerInstance
      || typeof owner.host !== "string"
      || (owner.bootId !== null && typeof owner.bootId !== "string")
      || typeof owner.pid !== "number" || !Number.isSafeInteger(owner.pid) || owner.pid <= 1
      || (owner.processStartedAt !== null && typeof owner.processStartedAt !== "string")
    ) return null;
    return owner as SkillsOwnerRecord;
  } catch {
    return null;
  }
}

/**
 * True only on proof. A snapshot with no readable record, a record from
 * another host, or a controller process that may still run keeps its owner.
 */
function skillsOwnerProvablyGone(owner: SkillsOwnerRecord): boolean {
  if (owner.controllerInstance === skillsOwnership.controllerInstance) {
    return !skillsOwnership.liveLaunches.has(owner.launch);
  }
  // Another controller process staged it. Its pid means nothing elsewhere.
  if (owner.host !== hostname()) return false;
  const bootId = kernelBootId();
  if (owner.bootId !== null && bootId !== null && owner.bootId !== bootId) return true;
  try {
    process.kill(owner.pid, 0);
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === "ESRCH";
  }
  // The pid is in use, possibly by this restarted controller itself. It is
  // the recorded process unless the kernel says it started at another time.
  const startedAt = processStartedAt(owner.pid);
  return owner.processStartedAt !== null && startedAt !== null
    && startedAt !== owner.processStartedAt;
}

/**
 * A start that died after staging leaves its snapshot in the retained home,
 * and publication refuses an existing destination. Move that snapshot aside,
 * unsealed and under a name no launch reads, only when its owner is provably
 * gone. Anything else is left for the fresh-destination refusal.
 */
async function moveAsideOrphanedSkills(skillsHome: string): Promise<string | null> {
  const stat = await lstat(skillsHome).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (!stat?.isDirectory()) return null;
  const owner = await readSkillsOwner(dirname(skillsHome));
  if (!owner || !skillsOwnerProvablyGone(owner)) return null;
  const stale = `${skillsHome}.stale-${new Date().toISOString().replace(/[-:.]/gu, "")}-${randomUUID().slice(0, 8)}`;
  await rename(skillsHome, stale);
  // Ordinary removal of the session home must not trip over a sealed tree.
  await unprotectMaterializedTree(stale).catch(() => undefined);
  // Bounded keep: a home that meets a stale snapshot on every start must not
  // grow without limit. Never fails the start.
  await pruneStaleSkills(skillsHome, stale).catch(() => undefined);
  return stale;
}

/** Stale snapshots kept per Codex home, the one just moved aside included. */
const STALE_SKILLS_KEPT = 2;
/** Exactly the suffix `moveAsideOrphanedSkills` gives a snapshot it moves aside. */
const STALE_SKILLS_SUFFIX = /^\.stale-(\d{8}T\d{9}Z)-[0-9a-f]{8}$/u;

/**
 * Removes the older `skills.stale-*` snapshots beside `skillsHome`, keeping
 * the newest `STALE_SKILLS_KEPT`. Only real directories directly in the same
 * Codex home whose name is exactly one this module gives are candidates. They
 * hold copies of assigned skill bundles and nothing else, and no code reads
 * them. One that cannot be removed is left where it is.
 */
async function pruneStaleSkills(skillsHome: string, justMoved: string): Promise<void> {
  const codexHome = dirname(skillsHome);
  const prefix = pathBasename(skillsHome);
  const candidates: Array<{ path: string; movedAt: string; changedAtMs: number }> = [];
  for (const name of await readdir(codexHome)) {
    if (!name.startsWith(prefix)) continue;
    const movedAt = STALE_SKILLS_SUFFIX.exec(name.slice(prefix.length))?.[1];
    if (!movedAt) continue;
    const path = join(codexHome, name);
    if (path === justMoved) continue;
    const stat = await lstat(path).catch(() => null);
    if (!stat?.isDirectory() || stat.isSymbolicLink()) continue;
    candidates.push({ path, movedAt, changedAtMs: stat.ctimeMs });
  }
  // Newest first: the time in the name, then the rename time, then the name.
  candidates.sort((a, b) =>
    b.movedAt.localeCompare(a.movedAt) || b.changedAtMs - a.changedAtMs || b.path.localeCompare(a.path));
  for (const { path } of candidates.slice(STALE_SKILLS_KEPT - 1)) {
    await removeMaterializedTree(path, target => rm(target, { recursive: true, force: true }))
      .catch(() => undefined);
  }
}

async function recordSkillsOwner(
  codexHome: string,
  owner: NativeRuntimeSkillsOwner | undefined,
): Promise<void> {
  const path = join(codexHome, SKILLS_OWNER_FILE);
  // A snapshot staged without an owner must not inherit an earlier record.
  if (!owner) return rm(path, { force: true });
  const record: SkillsOwnerRecord = {
    schema: SKILLS_OWNER_SCHEMA,
    launch: owner.launch,
    controllerInstance: skillsOwnership.controllerInstance,
    host: hostname(),
    bootId: kernelBootId(),
    pid: process.pid,
    processStartedAt: processStartedAt(process.pid),
    stagedAt: new Date().toISOString(),
  };
  const temporary = join(codexHome, `.skills-owner-${randomUUID()}.tmp`);
  try {
    await writeFile(temporary, `${JSON.stringify(record)}\n`, { mode: 0o600, flag: "wx" });
    await rename(temporary, path);
  } finally {
    await rm(temporary, { force: true });
  }
}

/** One staging at a time per home, so a record always names its snapshot. */
async function withSkillsHome<T>(skillsHome: string, work: () => Promise<T>): Promise<T> {
  const key = resolve(skillsHome);
  const queues = skillsOwnership.homeQueues;
  const turn = (queues.get(key) ?? Promise.resolve()).then(work, work);
  const settled = turn.catch(() => undefined);
  queues.set(key, settled);
  try {
    return await turn;
  } finally {
    if (queues.get(key) === settled) queues.delete(key);
  }
}

async function readSourceCodexAuth(sourceAuth: string): Promise<Buffer | null> {
  const handle = await open(
    sourceAuth,
    constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0),
  ).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT" || error.code === "ELOOP") return null;
    throw error;
  });
  if (!handle) return null;
  try {
    const stat = await handle.stat();
    if (!stat.isFile()) return null;
    if (stat.size > 1024 * 1024) {
      throw new Error("source Codex auth file exceeds the 1 MiB limit");
    }
    return await handle.readFile();
  } finally {
    await handle.close();
  }
}

/** Copy only Paperclip's value-free provider projection, never host tools or hooks. */
async function managedCodexProviderConfig(sourceHome?: string | null): Promise<string> {
  if (!sourceHome?.trim()) return "";
  const source = await readSourceCodexAuth(join(sourceHome, "config.toml"));
  if (!source) return "";
  let parsed;
  try { parsed = parseToml(source.toString("utf8")); } catch { return ""; }
  if (parsed.model_provider !== "paperclip") return "";
  const providers = parsed.model_providers as Record<string, unknown> | undefined;
  const provider = providers?.paperclip as Record<string, unknown> | undefined;
  if (!provider || typeof provider.base_url !== "string" || provider.wire_api !== "responses"
    || provider.requires_openai_auth !== false
    || (provider.env_key !== undefined && provider.env_key !== "PAPERCLIP_AI_PROVIDER_KEY")) {
    throw new Error("Invalid managed Codex provider configuration");
  }
  const url = new URL(provider.base_url);
  if (url.username || url.password || url.search || url.hash
    || (url.protocol !== "https:" && !(url.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)))) {
    throw new Error("Invalid managed Codex provider URL");
  }
  return `model_provider = "paperclip"\n[model_providers.paperclip]\nname = "Paperclip connection"\nbase_url = ${JSON.stringify(provider.base_url)}\nwire_api = "responses"\nrequires_openai_auth = false\n${provider.env_key ? 'env_key = "PAPERCLIP_AI_PROVIDER_KEY"\n' : ""}${isOpenRouterUrl(provider.base_url) ? openRouterCodexHeaders() : ""}`;
}

export async function prepareIsolatedCodexHome(input: {
  observability?: import("./agent-observability.js").ProviderObservabilityLaunch;
  context: NativeRuntimeContextSnapshot | null;
  codexHome: string;
  sourceCodexHome?: string | null;
  apiKey?: string | null;
  /** The launch staging this home; without it an existing snapshot is never moved. */
  skillsOwner?: NativeRuntimeSkillsOwner;
  onStaleSkillsMovedAside?: (stalePath: string) => void;
}): Promise<void> {
  const skillsHome = join(input.codexHome, "skills");
  await withSkillsHome(skillsHome, async () => {
    if (input.skillsOwner) {
      const stale = await moveAsideOrphanedSkills(skillsHome);
      if (stale) input.onStaleSkillsMovedAside?.(stale);
    }
    await materializeNativeRuntimeSkills(input.context, skillsHome, {
      beforePublish: () => recordSkillsOwner(input.codexHome, input.skillsOwner),
    });
  });

  const providerConfig = await managedCodexProviderConfig(input.sourceCodexHome);
  await writeIsolatedCodexConfig(input, providerConfig);
  await writeIsolatedCodexAuth(input, providerConfig);
}

async function writeIsolatedCodexConfig(input: CodexAuthInput, providerConfig: string): Promise<void> {
  const configPath = join(input.codexHome, "config.toml");
  await mkdir(input.codexHome, { recursive: true, mode: 0o700 });
  await chmod(input.codexHome, 0o700);
  const temporaryConfig = join(input.codexHome, `.config-${randomUUID()}.tmp`);
  try {
    await writeFile(temporaryConfig, [
      'cli_auth_credentials_store = "file"',
      providerConfig,
      codexObservabilityToml(input.observability?.otelConfig),
      // Codex shell snapshots serialize the provider process environment. The
      // native runner injects short-lived provider and MCP bindings, so a
      // snapshot would turn ephemeral credentials into durable session state.
      "[features]",
      "shell_snapshot = false",
      "",
    ].join("\n"), { mode: 0o600, flag: "wx" });
    await rename(temporaryConfig, configPath);
    await chmod(configPath, 0o600);
  } finally { await rm(temporaryConfig, { force: true }); }
}

type CodexAuthInput = {
  codexHome: string;
  sourceCodexHome?: string | null;
  apiKey?: string | null;
  observability?: import("./agent-observability.js").ProviderObservabilityLaunch;
};

export async function prepareIsolatedCodexRecoveryHome(input: CodexAuthInput): Promise<void> {
  const providerConfig = await managedCodexProviderConfig(input.sourceCodexHome);
  await writeIsolatedCodexConfig(input, providerConfig);
  await writeIsolatedCodexAuth(input, providerConfig);
}

async function writeIsolatedCodexAuth(input: CodexAuthInput, providerConfig: string): Promise<void> {
  await mkdir(input.codexHome, { recursive: true, mode: 0o700 });
  const targetAuth = join(input.codexHome, "auth.json");
  await rm(targetAuth, { force: true });
  if (providerConfig) return;
  const apiKey = input.apiKey?.trim();
  if (apiKey) {
    // The pinned Codex app-server authenticates API-key automation through its
    // login cache rather than the CLI-only CODEX_API_KEY path. Keep this file
    // owner-only in the disposable session home.
    await writeFile(
      targetAuth,
      JSON.stringify({ OPENAI_API_KEY: apiKey }),
      { mode: 0o600 },
    );
    await chmod(targetAuth, 0o600);
    return;
  }

  const sourceHome = input.sourceCodexHome?.trim();
  if (!sourceHome) return;
  const sourceAuth = await readSourceCodexAuth(join(sourceHome, "auth.json"));
  if (!sourceAuth) return;
  await writeFile(targetAuth, sourceAuth, { mode: 0o600 });
  await chmod(targetAuth, 0o600);
}
