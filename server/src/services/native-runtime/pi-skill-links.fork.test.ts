// Fork-only RED: keep a warm Pi Runner when a company skill gets a new version.
//
// Pi puts each skill's name, description and path into its system prompt at startup and reads SKILL.md from that path
// when it uses the skill (Pi 1.10.0: core/skills.js keeps the given path as the skill location, utils/paths.js
// resolvePath does not resolve symlinks, and /skill:name re-reads the file each time). So a Pi skill path that is a
// stable per-session link, swapped atomically to the new version's content-addressed bundle, reaches the live Pi
// without a restart. A change of name, description or skill set still changes the system prompt and must retire.
//
// The module under test does not exist yet. These cases define its contract; the fix may reshape the API.
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  canonicalNativeRuntimeContextDigest,
  type NativeRuntimeContextSnapshot,
} from "../../vendor/paperclip-runner/index.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const piSkillLinks = () => import("./pi-skill-links.js");

type Skill = NativeRuntimeContextSnapshot["skills"][number];
const digest = (seed: string) => seed.repeat(64).slice(0, 64);
function skill(index: number, key: string, versionId: string | null, bundleSeed: string): Skill {
  return {
    key, runtimeName: key, versionId,
    bundle: { ...nativeRuntimeContextFixture().instructions.bundle, digest: digest(bundleSeed), manifestDigest: digest(bundleSeed),
      rootPath: `/server/assets/bundles/${digest(bundleSeed)}` },
  } as Skill;
}
function context(skills: Skill[], overrides: Partial<NativeRuntimeContextSnapshot> = {}): NativeRuntimeContextSnapshot {
  const base = { ...nativeRuntimeContextFixture(), skills, ...overrides };
  const { aggregateDigest: _ignored, ...rest } = base;
  return { ...rest, aggregateDigest: canonicalNativeRuntimeContextDigest(rest) } as NativeRuntimeContextSnapshot;
}
const frontmatter = (entries: Record<string, { name: string; description: string }>) =>
  (bundleDigest: string) => entries[bundleDigest] ?? null;

describe("Pi skill links: the presented runtime context", () => {
  it("presents each skill at a stable per-session link and stages the content-addressed bundle as before", async () => {
    const { presentPiSkillLinks } = await piSkillLinks();
    const staged = context([skill(0, "org", "v1", "a"), skill(1, "hiring", "v7", "b")]);
    const remote = { ...staged, skills: staged.skills.map((entry, index) => ({ ...entry,
      bundle: { ...entry.bundle, rootPath: `/box/session/filesystem/context/skills/${index}-${entry.bundle.digest.slice(0, 12)}` } })) };
    const { presented, links } = presentPiSkillLinks(remote, "/box/session/filesystem");
    expect(presented.skills.map(entry => entry.bundle.rootPath)).toEqual([
      "/box/session/filesystem/context/skills/0-live", "/box/session/filesystem/context/skills/1-live"]);
    // Everything else is the staged context: digests, versions, the aggregate.
    expect({ ...presented, skills: presented.skills.map(entry => ({ ...entry, bundle: { ...entry.bundle, rootPath: "" } })) })
      .toEqual({ ...remote, skills: remote.skills.map(entry => ({ ...entry, bundle: { ...entry.bundle, rootPath: "" } })) });
    // Relative targets inside the skills directory, so a restore under another root still resolves.
    expect(links).toEqual([
      { link: "/box/session/filesystem/context/skills/0-live", target: `0-${digest("a").slice(0, 12)}` },
      { link: "/box/session/filesystem/context/skills/1-live", target: `1-${digest("b").slice(0, 12)}` },
    ]);
  });
});

describe("Pi skill links: when a warm Runner may be kept", () => {
  const before = context([skill(0, "org", "v1", "a"), skill(1, "hiring", "v7", "b")]);
  const same = frontmatter({ [digest("a")]: { name: "org", description: "Org rules" }, [digest("c")]: { name: "org", description: "Org rules" },
    [digest("b")]: { name: "hiring", description: "Hiring" } });

  it("keeps it for a new version of a skill whose name and description are unchanged", async () => {
    const { piSkillLinkSwapCompatible } = await piSkillLinks();
    const after = context([skill(0, "org", "v2", "c"), skill(1, "hiring", "v7", "b")]);
    expect(piSkillLinkSwapCompatible(before, after, same)).toEqual({ compatible: true, changed: [0] });
  });

  it.each([
    ["a changed description", { [digest("c")]: { name: "org", description: "Org rules, now longer" } }, [skill(0, "org", "v2", "c"), skill(1, "hiring", "v7", "b")]],
    ["a changed name", { [digest("c")]: { name: "org-rules", description: "Org rules" } }, [skill(0, "org", "v2", "c"), skill(1, "hiring", "v7", "b")]],
    ["a removed skill", {}, [skill(0, "org", "v1", "a")]],
    ["an added skill", { [digest("d")]: { name: "new", description: "New" } }, [skill(0, "org", "v1", "a"), skill(1, "hiring", "v7", "b"), skill(2, "new", "v1", "d")]],
    ["a skill whose frontmatter cannot be read", { [digest("c")]: undefined }, [skill(0, "org", "v2", "c"), skill(1, "hiring", "v7", "b")]],
    ["an unversioned skill whose bytes changed", { [digest("e")]: { name: "org", description: "Org rules" } }, [skill(0, "org", null, "e"), skill(1, "hiring", "v7", "b")]],
  ] as const)("retires as today for %s", async (_case, extra, skills) => {
    const { piSkillLinkSwapCompatible } = await piSkillLinks();
    const before2 = _case === "an unversioned skill whose bytes changed" ? context([skill(0, "org", null, "a"), skill(1, "hiring", "v7", "b")]) : before;
    const lookup = (bundleDigest: string) => (bundleDigest in extra ? (extra as Record<string, { name: string; description: string } | undefined>)[bundleDigest] ?? null : same(bundleDigest));
    expect(piSkillLinkSwapCompatible(before2, context([...skills]), lookup).compatible).toBe(false);
  });

  it("retires as today when anything else in the runtime context changed", async () => {
    const { piSkillLinkSwapCompatible } = await piSkillLinks();
    const after = context([skill(0, "org", "v2", "c"), skill(1, "hiring", "v7", "b")],
      { mcp: { assignmentSetId: "other", digest: digest("f"), bindingId: null } });
    expect(piSkillLinkSwapCompatible(before, after, same).compatible).toBe(false);
  });
});

describe("Pi skill links: the in-box link program", () => {
  let root: string;
  beforeEach(async () => { root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pi-skill-links-"))); });
  afterEach(async () => { await fs.rm(root, { recursive: true, force: true }); });
  const run = async (links: Array<{ link: string; target: string }>) => {
    const { piSkillLinkProgram } = await piSkillLinks();
    return spawnSync(process.execPath, ["-e", piSkillLinkProgram, JSON.stringify(links)], { encoding: "utf8" });
  };

  it("creates each link, then swaps it atomically to a new bundle and leaves the old bundle untouched", async () => {
    const skills = path.join(root, "context", "skills");
    await fs.mkdir(path.join(skills, "0-aaaaaaaaaaaa"), { recursive: true });
    await fs.writeFile(path.join(skills, "0-aaaaaaaaaaaa", "SKILL.md"), "old body\n");
    await fs.mkdir(path.join(skills, "0-cccccccccccc"), { recursive: true });
    await fs.writeFile(path.join(skills, "0-cccccccccccc", "SKILL.md"), "new body\n");
    const link = path.join(skills, "0-live");
    expect((await run([{ link, target: "0-aaaaaaaaaaaa" }])).status).toBe(0);
    expect(await fs.readFile(path.join(link, "SKILL.md"), "utf8")).toBe("old body\n");
    expect(await fs.readlink(link)).toBe("0-aaaaaaaaaaaa");
    expect((await run([{ link, target: "0-cccccccccccc" }])).status).toBe(0);
    expect(await fs.readFile(path.join(link, "SKILL.md"), "utf8")).toBe("new body\n");
    expect(await fs.readFile(path.join(skills, "0-aaaaaaaaaaaa", "SKILL.md"), "utf8")).toBe("old body\n");
    expect((await fs.readdir(skills)).filter(name => name.includes(".tmp"))).toEqual([]);
  });

  it("refuses a link path that is not a symlink, and a target outside the skills directory, changing nothing", async () => {
    const skills = path.join(root, "context", "skills");
    await fs.mkdir(path.join(skills, "0-live"), { recursive: true });
    await fs.writeFile(path.join(skills, "0-live", "keep.txt"), "kept\n");
    await fs.mkdir(path.join(skills, "1-bbbbbbbbbbbb"), { recursive: true });
    expect((await run([{ link: path.join(skills, "0-live"), target: "1-bbbbbbbbbbbb" }])).status).not.toBe(0);
    expect(await fs.readFile(path.join(skills, "0-live", "keep.txt"), "utf8")).toBe("kept\n");
    expect((await run([{ link: path.join(skills, "1-live"), target: "../../outside" }])).status).not.toBe(0);
    await expect(fs.lstat(path.join(skills, "1-live"))).rejects.toMatchObject({ code: "ENOENT" });
    expect((await run([{ link: path.join(skills, "2-live"), target: "2-missing" }])).status).not.toBe(0);
    await expect(fs.lstat(path.join(skills, "2-live"))).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("swaps a live Pi's links only when its saved runtime context presents them, then replaces that context", async () => {
    const skills = path.join(root, "context", "skills");
    const saved = path.join(root, "runtime-context.json");
    await fs.mkdir(path.join(skills, "0-aaaaaaaaaaaa"), { recursive: true });
    await fs.mkdir(path.join(skills, "0-cccccccccccc"), { recursive: true });
    const link = path.join(skills, "0-live");
    await fs.symlink("0-aaaaaaaaaaaa", link);
    const swap = async (presentedPath: string) => {
      await fs.writeFile(saved, `${JSON.stringify({ skills: [{ bundle: { rootPath: presentedPath } }] })}\n`);
      const { piSkillLinkProgram } = await piSkillLinks();
      return spawnSync(process.execPath, ["-e", piSkillLinkProgram, JSON.stringify([{ link, target: "0-cccccccccccc" }]),
        JSON.stringify({ runtimeContextPath: saved })], { encoding: "utf8", input: "{\"next\":true}\n" });
    };
    // A Pi launched reading the bundle directory itself would not see a swapped link: refused, nothing changed.
    const refused = await swap(path.join(skills, "0-aaaaaaaaaaaa"));
    expect(refused.status).not.toBe(0);
    expect(refused.stderr.trim()).toBe("pi_skill_link_not_presented");
    expect(await fs.readlink(link)).toBe("0-aaaaaaaaaaaa");
    expect(JSON.parse(await fs.readFile(saved, "utf8")).skills[0].bundle.rootPath).toBe(path.join(skills, "0-aaaaaaaaaaaa"));
    const swapped = await swap(link);
    expect(swapped.status).toBe(0);
    expect(await fs.readlink(link)).toBe("0-cccccccccccc");
    expect(await fs.readFile(saved, "utf8")).toBe("{\"next\":true}\n");
    expect((await fs.readdir(root)).filter(name => name.includes(".swap-"))).toEqual([]);
  });
});

describe("Pi skill links: a remote launch", () => {
  let root: string;
  beforeEach(async () => { root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pi-skill-launch-"))); });
  afterEach(async () => {
    spawnSync("chmod", ["-R", "u+w", root]);
    await fs.rm(root, { recursive: true, force: true });
  });

  it("links each staged skill before the runtime context that names the links is staged", async () => {
    const { stageRemoteLaunchAssets } = await import("./remote-launch-assets.js");
    const { presentPiSkillLinks } = await piSkillLinks();
    const local = path.join(root, "server"), filesystemRoot = path.join(root, "box", "filesystem");
    await fs.mkdir(path.join(local, "instructions"), { recursive: true });
    await fs.writeFile(path.join(local, "instructions", "AGENTS.md"), "Instructions.\n");
    await fs.mkdir(path.join(local, "skill"), { recursive: true });
    await fs.writeFile(path.join(local, "skill", "SKILL.md"), "---\nname: org\ndescription: Org rules\n---\nBody.\n");
    const source = context([{ ...skill(0, "org", "v1", "a"), bundle: { ...skill(0, "org", "v1", "a").bundle, rootPath: path.join(local, "skill") } }]);
    source.instructions.bundle.rootPath = path.join(local, "instructions");
    const target = { ...source,
      instructions: { ...source.instructions, bundle: { ...source.instructions.bundle, rootPath: path.join(filesystemRoot, "context", "instructions") } },
      skills: source.skills.map((entry, index) => ({ ...entry, bundle: { ...entry.bundle,
        rootPath: path.join(filesystemRoot, "context", "skills", `${index}-${entry.bundle.digest.slice(0, 12)}`) } })) };
    const { presented, links } = presentPiSkillLinks(target, filesystemRoot);
    await fs.writeFile(path.join(local, "runtime-context.json"), `${JSON.stringify(presented)}\n`);
    const linkAtContextStage: string[] = [];
    await stageRemoteLaunchAssets({
      root: local, transport: "sandbox", persistenceDirectories: [], caBundleMapping: null,
      runtimeContext: { source, target, filesystemRoot, skillLinks: links },
      runner: { execute: async input => {
        const result = spawnSync(input.command, input.args ?? [], { input: input.stdin ?? undefined, encoding: "utf8" });
        return { exitCode: result.status ?? 1, signal: null, pid: null, startedAt: new Date().toISOString(), timedOut: false,
          stdout: result.stdout ?? "", stderr: result.stderr ?? "" };
      } },
      stageDirectory: async ({ sourcePath, targetPath }) => { await fs.cp(sourcePath, targetPath, { recursive: true }); },
      stageFile: async ({ sourcePath, targetPath }) => {
        if (targetPath.endsWith("runtime-context.json")) linkAtContextStage.push(await fs.readlink(links[0]!.link));
        await fs.mkdir(path.dirname(targetPath), { recursive: true });
        await fs.copyFile(sourcePath, targetPath);
      },
    });
    expect(linkAtContextStage).toEqual([links[0]!.target]);
    expect(await fs.readFile(path.join(links[0]!.link, "SKILL.md"), "utf8")).toContain("Body.");
    const saved = JSON.parse(await fs.readFile(path.join(filesystemRoot, "runtime-context.json"), "utf8")) as NativeRuntimeContextSnapshot;
    expect(saved.skills.map(entry => entry.bundle.rootPath)).toEqual([links[0]!.link]);
  });
});
