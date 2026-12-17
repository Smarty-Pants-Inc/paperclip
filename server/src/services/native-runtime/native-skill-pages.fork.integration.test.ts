import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { companies, companySkills, companySkillVersions, createDb } from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import type { AuthorizationActor } from "../authorization.js";
import { materializeAsset } from "./runtime-context.js";
import { SkillLibraryReadCache, executeSkillLibraryTool } from "./native-skill-library-tools.js";
import { executeWorkspaceTool, readAssignedSkill } from "./runner-bridge-tools.js";

// Agents do not page: load_skill and read_assigned_skill cut every file at a few thousand characters, so a skill's text past the
// cut was never read. Both now return the whole file up to 64,000 UTF-16 characters, still page above that at a character-safe
// boundary, and say plainly when a file continues. workspace_read keeps its page size.
const WHOLE = 64_000;
const continues = (offset: number) => `The file continues: call again with offset ${offset} (and this versionId) until nextOffset is null`;
type Page = { text: string; nextOffset: number | null; versionId?: string; instruction?: string; sha256: string | null };

describe("a skill file is returned whole up to 64,000 characters (read_assigned_skill)", () => {
  const roots: string[] = [];
  afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });
  const skill = async (text: string) => {
    const bundle = await materializeAsset([{ path: "SKILL.md", content: Buffer.from(text), mode: 0o444 }]);
    return { skills: [{ key: "paging", runtimeName: "paging", versionId: "version-7", bundle }] } as any;
  };
  const read = async (context: unknown, offset = 0) => await readAssignedSkill(context as never, { skill: "paging", offset }) as Page & { versionId: string };

  it("returns a 16,366 character file whole in one call, with no continue line", async () => {
    const text = `# Typical\n\n${"line of guidance\n".repeat(1000)}`.slice(0, 16_366);
    const page = await read(await skill(text));
    expect({ length: page.text.length, nextOffset: page.nextOffset, instruction: page.instruction }).toEqual({ length: 16_366, nextOffset: null, instruction: undefined });
    expect(page.text).toBe(text);
  });

  it("pages a 70,000 character file once: 64,000, then the rest, and says it continues", async () => {
    const text = "x".repeat(70_000);
    const context = await skill(text);
    const first = await read(context);
    expect({ length: first.text.length, nextOffset: first.nextOffset }).toEqual({ length: WHOLE, nextOffset: WHOLE });
    expect(first.instruction).toContain(continues(WHOLE));
    const second = await read(context, first.nextOffset!);
    expect({ length: second.text.length, nextOffset: second.nextOffset, instruction: second.instruction }).toEqual({ length: 6000, nextOffset: null, instruction: undefined });
    expect(first.text + second.text).toBe(text);
  });

  it("never splits a character at the 64,000 boundary", async () => {
    const text = "a".repeat(WHOLE - 1) + "🌍" + "z".repeat(10);
    const context = await skill(text);
    const first = await read(context);
    expect(first.nextOffset).toBe(WHOLE - 1);
    expect(first.text).toBe("a".repeat(WHOLE - 1));
    expect(first.instruction).toContain(continues(WHOLE - 1));
    const second = await read(context, first.nextOffset!);
    expect(first.text + second.text).toBe(text);
    await expect(read(context, WHOLE)).rejects.toThrow("offset_splits_character");
  });

  it("control: workspace_read keeps its 6,000 character pages", async () => {
    const directory = await mkdtemp(join(tmpdir(), "dot-skill-pages-"));
    roots.push(directory);
    await writeFile(join(directory, "big.txt"), "y".repeat(20_000));
    const page = await executeWorkspaceTool(directory, "workspace_read", { path: "big.txt", offset: 0 }, async () => {}) as Page;
    expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 6000, nextOffset: 6000 });
  });
});

describe("a skill file is returned whole up to 64,000 characters (load_skill)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | null = null;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const actor: AuthorizationActor = { type: "board", userId: "user-1", isInstanceAdmin: true, companyIds: [companyId] };
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("native-skill-pages-fork-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Skill pages", issuePrefix: `K${companyId.slice(0, 7)}`, issueCounter: 1 });
  });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  const seed = async (markdown: string) => {
    const skillId = randomUUID(), versionId = randomUUID(), slug = `s-${skillId.slice(0, 8)}`;
    await db.insert(companySkills).values({ id: skillId, companyId, key: `company/${slug}`, slug, name: slug, markdown, sharingScope: "company" });
    await db.insert(companySkillVersions).values({ id: versionId, companyId, companySkillId: skillId, revisionNumber: 1,
      fileInventory: [{ path: "SKILL.md", kind: "skill", content: markdown, encoding: "utf8" }] });
    await db.update(companySkills).set({ currentVersionId: versionId }).where(eq(companySkills.id, skillId));
    return skillId;
  };
  const load = async (cache: SkillLibraryReadCache, skill: string, extra: Record<string, unknown> = {}) =>
    await executeSkillLibraryTool({ db, companyId, tool: "load_skill", arguments: { skill, ...extra }, cache, authorize: async () => actor }) as Page & { versionId: string };

  it("returns a 16,366 character file whole in one call, with the existing guidance and no continue line", async () => {
    const markdown = `# Typical\n\n${"line of guidance\n".repeat(1000)}`.slice(0, 16_366);
    const page = await load(new SkillLibraryReadCache(), await seed(markdown));
    expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 16_366, nextOffset: null });
    expect(page.text).toBe(markdown);
    expect(page.instruction).toContain("Loading a skill does not grant tool or connection access");
    expect(page.instruction).not.toContain("The file continues");
  });

  it("returns a 40,000 character file whole (it paged at 24,000 before)", async () => {
    const markdown = "w".repeat(40_000);
    const page = await load(new SkillLibraryReadCache(), await seed(markdown));
    expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 40_000, nextOffset: null });
  });

  it("pages a 70,000 character file once: 64,000, then the rest, and says it continues with its versionId", async () => {
    const markdown = "x".repeat(70_000);
    const cache = new SkillLibraryReadCache(), skill = await seed(markdown);
    const first = await load(cache, skill);
    expect({ length: first.text.length, nextOffset: first.nextOffset }).toEqual({ length: WHOLE, nextOffset: WHOLE });
    expect(first.instruction).toContain(continues(WHOLE));
    expect(first.instruction).toContain("Loading a skill does not grant tool or connection access");
    const second = await load(cache, skill, { versionId: first.versionId, offset: first.nextOffset });
    expect({ length: second.text.length, nextOffset: second.nextOffset }).toEqual({ length: 6000, nextOffset: null });
    expect(second.instruction).not.toContain("The file continues");
    expect(first.text + second.text).toBe(markdown);
    expect(createHash("sha256").update(markdown).digest("hex")).toBe(first.sha256);
  });

  it("never splits a character at the 64,000 boundary", async () => {
    const markdown = "a".repeat(WHOLE - 1) + "🌍" + "z".repeat(10);
    const cache = new SkillLibraryReadCache(), skill = await seed(markdown);
    const first = await load(cache, skill);
    expect(first.nextOffset).toBe(WHOLE - 1);
    expect(first.instruction).toContain(continues(WHOLE - 1));
    const second = await load(cache, skill, { versionId: first.versionId, offset: first.nextOffset });
    expect(first.text + second.text).toBe(markdown);
  });
});
