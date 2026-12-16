// Fork: keep a warm Pi Runner when a selected company skill gets a new version.
//
// Pi lists each skill's name, description and path in its system prompt at startup and reads SKILL.md from that
// path each time it uses the skill (Pi 1.10.0: core/skills.js keeps the given path, utils/paths.js resolves it without
// following links, and /skill:name reads the file at use). A remote Pi launch therefore presents every skill at a
// stable per-session link, context/skills/<index>-live, that points at the content-addressed bundle directory staged
// beside it, context/skills/<index>-<digest12>. A new version whose SKILL.md frontmatter is unchanged leaves Pi's
// startup listing unchanged, so swapping the link (one rename) reaches the live Pi without a restart. Anything else
// changes what Pi listed at startup and still retires the Runner.
import { readFile } from "node:fs/promises";
import { posix } from "node:path";
import {
  canonicalNativeRuntimeContextDigest,
  type NativeRuntimeContextSnapshot,
} from "../../vendor/paperclip-runner/index.js";

export type PiSkillLink = { link: string; target: string };

export function piSkillsRoot(filesystemRoot: string): string {
  return posix.join(filesystemRoot, "context", "skills");
}

/**
 * The context a remote Pi reads: each skill at its stable link. `staged` names each skill by its staged bundle
 * directory under context/skills; each link target is that directory's name, relative, so a restore of the session
 * filesystem under another root still resolves.
 */
export function presentPiSkillLinks(staged: NativeRuntimeContextSnapshot, filesystemRoot: string): {
  presented: NativeRuntimeContextSnapshot;
  links: PiSkillLink[];
} {
  const root = piSkillsRoot(filesystemRoot);
  const links = staged.skills.map((skill, index) => {
    const target = posix.relative(root, skill.bundle.rootPath);
    if (!target || target === "." || target === ".." || target.includes("/")) throw new Error("pi_skill_link_target_invalid");
    return { link: posix.join(root, `${index}-live`), target };
  });
  return {
    presented: { ...staged, skills: staged.skills.map((skill, index) => ({
      ...skill, bundle: { ...skill.bundle, rootPath: links[index]!.link } })) },
    links,
  };
}

export type PiSkillLinkSwap =
  | { compatible: true; changed: number[] }
  | { compatible: false; reason: string };

/**
 * Whether a warm Pi may be kept across this runtime-context change: the same skills (key and runtime name, in the
 * same order), at least one new version, every other skill with its exact bytes, each new version's SKILL.md
 * frontmatter equal to the old one's (`frontmatter` returns null when it cannot be read), and every other runtime
 * context input unchanged.
 */
export function piSkillLinkSwapCompatible(
  before: NativeRuntimeContextSnapshot,
  after: NativeRuntimeContextSnapshot,
  frontmatter: (bundleDigest: string) => unknown,
): PiSkillLinkSwap {
  const refuse = (reason: string): PiSkillLinkSwap => ({ compatible: false, reason });
  if (before.skills.length !== after.skills.length) return refuse("skill_set_changed");
  const changed: number[] = [];
  for (const [index, previous] of before.skills.entries()) {
    const next = after.skills[index]!;
    if (next.key !== previous.key || next.runtimeName !== previous.runtimeName) return refuse("skill_set_changed");
    if (next.versionId === previous.versionId) {
      // An unchanged version, or an unversioned skill, keeps its exact bytes.
      if (next.bundle.digest !== previous.bundle.digest) return refuse("skill_bytes_changed");
      continue;
    }
    if (next.versionId === null || previous.versionId === null) return refuse("skill_bytes_changed");
    const old = frontmatter(previous.bundle.digest), current = frontmatter(next.bundle.digest);
    if (old === null || old === undefined || current === null || current === undefined
      || JSON.stringify(old) !== JSON.stringify(current)) return refuse("skill_frontmatter_changed");
    changed.push(index);
  }
  if (changed.length === 0) return refuse("no_skill_version_changed");
  if (canonicalNativeRuntimeContextDigest({ ...before, skills: after.skills }) !== after.aggregateDigest) {
    return refuse("runtime_context_changed");
  }
  return { compatible: true, changed };
}

/**
 * The frontmatter text Pi parses for a skill's startup listing (its utils/frontmatter.js: a leading BOM removed,
 * line endings normalized, the text between the opening `---` and the next line starting with `---`). Equal text
 * means an equal name, description and every other field Pi reads at startup. Null when the bundle has no readable
 * SKILL.md or no frontmatter.
 */
export async function piSkillFrontmatter(bundleRoot: string): Promise<string | null> {
  const raw = await readFile(posix.join(bundleRoot, "SKILL.md"), "utf8").catch(() => null);
  if (raw === null) return null;
  const normalized = raw.replace(/^\uFEFF/, "").replace(/\r\n/g, "\n").replace(/\r/g, "\n");
  if (!normalized.startsWith("---")) return null;
  const end = normalized.indexOf("\n---", 3);
  return end === -1 ? null : normalized.slice(4, end);
}

/**
 * In-box program: point each link at its target in one rename, after checking every link first, so a refusal
 * changes nothing. argv[1] is the JSON list of links. A target is a directory beside its link, named by one path
 * segment; a link path is absent or already a link.
 *
 * argv[2], when given, is a swap for a live Pi: `{ runtimeContextPath }`. The saved runtime context there must present
 * exactly these link paths (the live Pi was launched reading them). After the links are swapped, stdin replaces that
 * file in one rename.
 */
export const piSkillLinkProgram = `
const fs = require("node:fs"), p = require("node:path");
const fail = code => { process.stderr.write(code + "\\n"); process.exit(3); };
let links, options;
try { links = JSON.parse(process.argv[1]); options = process.argv[2] ? JSON.parse(process.argv[2]) : null; }
catch { fail("pi_skill_link_input_invalid"); }
if (!Array.isArray(links) || links.length === 0) fail("pi_skill_link_input_invalid");
for (const entry of links) {
  const link = entry && entry.link, target = entry && entry.target;
  if (typeof link !== "string" || !p.isAbsolute(link) || typeof target !== "string" || !target || target === "."
    || target === ".." || target.includes("/") || target.includes("\\0")) fail("pi_skill_link_target_invalid");
  let stat = null;
  try { stat = fs.lstatSync(p.join(p.dirname(link), target)); } catch {}
  if (!stat || !stat.isDirectory()) fail("pi_skill_link_target_missing");
  let current = null;
  try { current = fs.lstatSync(link); } catch (error) { if (!error || error.code !== "ENOENT") fail("pi_skill_link_unreadable"); }
  if (current && !current.isSymbolicLink()) fail("pi_skill_link_occupied");
}
let saved = null;
if (options) {
  if (typeof options.runtimeContextPath !== "string" || !p.isAbsolute(options.runtimeContextPath)) fail("pi_skill_link_input_invalid");
  let context = null;
  try { context = JSON.parse(fs.readFileSync(options.runtimeContextPath, "utf8")); } catch {}
  const paths = context && Array.isArray(context.skills) ? context.skills.map(skill => skill && skill.bundle && skill.bundle.rootPath) : null;
  if (!paths || JSON.stringify(paths) !== JSON.stringify(links.map(entry => entry.link))) fail("pi_skill_link_not_presented");
  saved = options.runtimeContextPath + ".swap-" + process.pid;
  try { fs.writeFileSync(saved, fs.readFileSync(0), { mode: 0o600 }); }
  catch { try { fs.rmSync(saved, { force: true }); } catch {} fail("pi_skill_link_context_write_failed"); }
}
for (const { link, target } of links) {
  const temporary = link + ".swap-" + process.pid;
  try { fs.rmSync(temporary, { force: true }); fs.symlinkSync(target, temporary); fs.renameSync(temporary, link); }
  catch {
    try { fs.rmSync(temporary, { force: true }); } catch {}
    if (saved) try { fs.rmSync(saved, { force: true }); } catch {}
    fail("pi_skill_link_swap_failed");
  }
}
if (saved) {
  try { fs.renameSync(saved, options.runtimeContextPath); }
  catch { try { fs.rmSync(saved, { force: true }); } catch {} fail("pi_skill_link_context_write_failed"); }
}
`;
