import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, companySkills, companySkillVersions, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import type { AuthorizationActor } from "../authorization.js";
import { materializeAsset } from "./runtime-context.js";
import { SkillLibraryReadCache, executeSkillLibraryTool } from "./native-skill-library-tools.js";
import { executeWorkspaceTool, readAssignedSkill } from "./runner-bridge-tools.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { SKILL_FILE_PAGE_CHARS } from "./skill-file-pages.fork.js";

// Agents do not page: load_skill and read_assigned_skill cut every file at a few thousand characters, so a skill's text past the
// cut was never read. The Runner's tool authority now has both return the whole file up to 64,000 UTF-16 characters (a fork page
// size: the tools' own default stays at this tree's, 6,000, so the existing cells keep their meaning), still page above that at a
// character-safe boundary, and say plainly when a file continues. workspace_read keeps its page size.
const WHOLE = 64_000;
// load_skill takes versionId for further pages; read_assigned_skill's strict schema takes only skill, path and offset (the turn
// pins the version), so its line must not ask for a versionId.
const continuesLibrary = (offset: number) => `The file continues: call again with offset ${offset} (and this versionId) until nextOffset is null`;
const continuesAssigned = (offset: number) => `The file continues: call again with offset ${offset} until nextOffset is null`;
type Page = { text: string; nextOffset: number | null; versionId?: string; instruction?: string; sha256: string | null };

describe("a skill file is returned whole up to 64,000 characters (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | null = null;
  let db: ReturnType<typeof createDb>;
  const roots: string[] = [];
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const actor: AuthorizationActor = { type: "board", userId: "user-1", isInstanceAdmin: true, companyIds: [companyId] };
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("native-skill-pages-fork-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Skill pages", issuePrefix: `K${companyId.slice(0, 7)}`, issueCounter: 1 });
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner agent", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, issueNumber: 1, identifier: "K-1", title: "Skill pages", status: "in_progress",
      workMode: "standard", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });
  afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

  /** The Runner's tool authority for this run, as production wires it: it owns the page size. */
  const authorityFor = (skills: unknown[] = []) => new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId,
    ...(skills.length ? { runtimeContext: { skills } as never } : {}) });

  describe("read_assigned_skill", () => {
    const assigned = async (text: string) => {
      const bundle = await materializeAsset([{ path: "SKILL.md", content: Buffer.from(text), mode: 0o444 }]);
      return { key: "paging", runtimeName: "paging", versionId: "version-7", bundle };
    };
    // Exactly the arguments the continue line asks for: skill, path and offset.
    const args = (offset: number) => ({ skill: "paging", path: "SKILL.md", offset });
    const throughAuthority = (skill: unknown) => async (offset = 0) =>
      await authorityFor([skill]).execute({ tool: "read_assigned_skill", callId: randomUUID(), arguments: args(offset) }) as Page;
    const direct = (skill: unknown) => async (offset = 0) =>
      await readAssignedSkill({ skills: [skill] } as never, args(offset), SKILL_FILE_PAGE_CHARS) as Page;

    it.each([["the tool authority", throughAuthority], ["the handler with the fork page size", direct]] as const)(
      "returns a 16,366 character file whole in one call, with no continue line (%s)", async (_name, reader) => {
        const text = `# Typical\n\n${"line of guidance\n".repeat(1000)}`.slice(0, 16_366);
        const page = await reader(await assigned(text))();
        expect({ length: page.text.length, nextOffset: page.nextOffset, instruction: page.instruction }).toEqual({ length: 16_366, nextOffset: null, instruction: undefined });
        expect(page.text).toBe(text);
      });

    it.each([["the tool authority", throughAuthority], ["the handler with the fork page size", direct]] as const)(
      "pages a 70,000 character file once: 64,000, then the rest, and the line names no versionId (%s)", async (_name, reader) => {
        const text = "x".repeat(70_000);
        const read = reader(await assigned(text));
        const first = await read();
        expect({ length: first.text.length, nextOffset: first.nextOffset }).toEqual({ length: WHOLE, nextOffset: WHOLE });
        expect(first.instruction).toBe(continuesAssigned(WHOLE));
        expect(first.instruction).not.toContain("versionId");
        const second = await read(first.nextOffset!);
        expect({ length: second.text.length, nextOffset: second.nextOffset, instruction: second.instruction }).toEqual({ length: 6000, nextOffset: null, instruction: undefined });
        expect(first.text + second.text).toBe(text);
      });

    it("never splits a character at the 64,000 boundary", async () => {
      const text = "a".repeat(WHOLE - 1) + "🌍" + "z".repeat(10);
      const read = throughAuthority(await assigned(text));
      const first = await read();
      expect(first.nextOffset).toBe(WHOLE - 1);
      expect(first.text).toBe("a".repeat(WHOLE - 1));
      expect(first.instruction).toBe(continuesAssigned(WHOLE - 1));
      const second = await read(first.nextOffset!);
      expect(first.text + second.text).toBe(text);
      // The authority settles a read failure into a failed receipt that names it.
      expect(await read(WHOLE)).toMatchObject({ outcome: "failed", code: "runner_bridge_offset_splits_character" });
    });

    it("control: the handler's own default page stays at 6,000 (upstream's), and workspace_read keeps its 6,000 character pages", async () => {
      const skill = await assigned("y".repeat(20_000));
      const page = await readAssignedSkill({ skills: [skill] } as never, args(0)) as Page;
      expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 6000, nextOffset: 6000 });
      const directory = await mkdtemp(join(tmpdir(), "dot-skill-pages-"));
      roots.push(directory);
      await writeFile(join(directory, "big.txt"), "y".repeat(20_000));
      const workspace = await executeWorkspaceTool(directory, "workspace_read", { path: "big.txt", offset: 0 }, async () => {}) as Page;
      expect({ length: workspace.text.length, nextOffset: workspace.nextOffset }).toEqual({ length: 6000, nextOffset: 6000 });
    });
  });

  describe("load_skill", () => {
    const seed = async (markdown: string) => {
      const skillId = randomUUID(), versionId = randomUUID(), slug = `s-${skillId.slice(0, 8)}`;
      await db.insert(companySkills).values({ id: skillId, companyId, key: `company/${slug}`, slug, name: slug, markdown, sharingScope: "company" });
      await db.insert(companySkillVersions).values({ id: versionId, companyId, companySkillId: skillId, revisionNumber: 1,
        fileInventory: [{ path: "SKILL.md", kind: "skill", content: markdown, encoding: "utf8" }] });
      await db.update(companySkills).set({ currentVersionId: versionId }).where(eq(companySkills.id, skillId));
      return skillId;
    };
    /** The Runner's authority loads through its own cache, as the Runner does; the handler cell passes the fork page size itself. */
    const throughAuthority = () => {
      const authority = authorityFor();
      return async (skill: string, extra: Record<string, unknown> = {}) =>
        await authority.execute({ tool: "load_skill", callId: randomUUID(), arguments: { skill, ...extra } }) as Page & { versionId: string };
    };
    const direct = () => {
      const cache = new SkillLibraryReadCache();
      return async (skill: string, extra: Record<string, unknown> = {}) =>
        await executeSkillLibraryTool({ db, companyId, tool: "load_skill", arguments: { skill, ...extra }, cache, authorize: async () => actor,
          pageChars: SKILL_FILE_PAGE_CHARS }) as Page & { versionId: string };
    };
    const readers = [["the tool authority", throughAuthority], ["the handler with the fork page size", direct]] as const;

    it.each(readers)("returns a 16,366 character file whole in one call, with the existing guidance and no continue line (%s)", async (_name, reader) => {
      const markdown = `# Typical\n\n${"line of guidance\n".repeat(1000)}`.slice(0, 16_366);
      const page = await reader()(await seed(markdown));
      expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 16_366, nextOffset: null });
      expect(page.text).toBe(markdown);
      expect(page.instruction).toContain("Loading a skill does not grant tool or connection access");
      expect(page.instruction).not.toContain("The file continues");
    });

    it.each(readers)("returns a 40,000 character file whole (it paged at 6,000 before) (%s)", async (_name, reader) => {
      const page = await reader()(await seed("w".repeat(40_000)));
      expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 40_000, nextOffset: null });
    });

    it.each(readers)("pages a 70,000 character file once: 64,000, then the rest, and says it continues with its versionId (%s)", async (_name, reader) => {
      const markdown = "x".repeat(70_000);
      const load = reader(), skill = await seed(markdown);
      const first = await load(skill);
      expect({ length: first.text.length, nextOffset: first.nextOffset }).toEqual({ length: WHOLE, nextOffset: WHOLE });
      expect(first.instruction).toContain(continuesLibrary(WHOLE));
      expect(first.instruction).toContain("Loading a skill does not grant tool or connection access");
      const second = await load(skill, { versionId: first.versionId, offset: first.nextOffset });
      expect({ length: second.text.length, nextOffset: second.nextOffset }).toEqual({ length: 6000, nextOffset: null });
      expect(second.instruction).not.toContain("The file continues");
      expect(first.text + second.text).toBe(markdown);
      expect(createHash("sha256").update(markdown).digest("hex")).toBe(first.sha256);
    });

    it("never splits a character at the 64,000 boundary", async () => {
      const markdown = "a".repeat(WHOLE - 1) + "🌍" + "z".repeat(10);
      const load = throughAuthority(), skill = await seed(markdown);
      const first = await load(skill);
      expect(first.nextOffset).toBe(WHOLE - 1);
      expect(first.instruction).toContain(continuesLibrary(WHOLE - 1));
      const second = await load(skill, { versionId: first.versionId, offset: first.nextOffset });
      expect(first.text + second.text).toBe(markdown);
    });

    it("control: the handler's own default page stays at 6,000 (this tree's)", async () => {
      const page = await executeSkillLibraryTool({ db, companyId, tool: "load_skill", arguments: { skill: await seed("v".repeat(30_000)) },
        cache: new SkillLibraryReadCache(), authorize: async () => actor }) as Page;
      expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 6000, nextOffset: 6000 });
    });
  });
});
