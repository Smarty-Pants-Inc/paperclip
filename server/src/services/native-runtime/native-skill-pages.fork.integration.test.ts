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
import { SKILL_FILE_PAGE, skillPageEnd } from "./skill-file-pages.fork.js";

// Agents do not page: load_skill and read_assigned_skill cut every file at a few thousand characters, so a skill's text past the
// cut was never read. The Runner's tool authority now has both return a page of up to 64,000 UTF-16 characters and at most 18 KiB
// of UTF-8 (a harness cuts a result near 20 KiB, and a cut loses every field after the text), at a character-safe boundary. In
// both results nextOffset and the continue line come BEFORE text, so any cut keeps them. A file of 16,366 characters (a real
// organization skill, with non-ASCII) still comes back whole in one call. workspace_read keeps its page size.
const PAGE_BYTES = SKILL_FILE_PAGE.bytes;
// load_skill takes versionId for further pages; read_assigned_skill's strict schema takes only skill, path and offset (the turn
// pins the version), so its line must not ask for a versionId.
const continuesLibrary = (offset: number) => `The file continues: call again with offset ${offset} (and this versionId) until nextOffset is null`;
const continuesAssigned = (offset: number) => `The file continues: call again with offset ${offset} until nextOffset is null`;
type Page = { text: string; nextOffset: number | null; versionId?: string; instruction?: string; sha256: string | null };
const bytes = (text: string) => Buffer.byteLength(text);
/** A 16,366 character SKILL.md with non-ASCII characters, the size of the organization skill (16,369 bytes here). */
const orgSkill = () => `# Org skill\n\n${"line of guidance\n".repeat(1000)}`.slice(0, 16_364) + "—é";

describe("a skill file is returned in pages bounded in characters and bytes, whole when it fits (fork)", () => {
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

  /** Every result, whole or paged: nextOffset (and the continue line, when there is one) precede the text, so a cut keeps them. */
  const expectCutSafe = (result: object, continues: string | null) => {
    const keys = Object.keys(result);
    expect(keys.indexOf("nextOffset")).toBeGreaterThanOrEqual(0);
    expect(keys.indexOf("nextOffset")).toBeLessThan(keys.indexOf("text"));
    const json = JSON.stringify(result), beforeText = json.slice(0, json.indexOf('"text"'));
    expect(beforeText).toContain('"nextOffset"');
    if (continues) {
      expect(keys.indexOf("instruction")).toBeLessThan(keys.indexOf("text"));
      expect(beforeText).toContain(continues);
    } else {
      expect(beforeText).not.toContain("The file continues");
    }
  };

  /** Reads every page by following the line, and returns them. Each page is within both bounds. */
  const readAll = async (read: (offset: number) => Promise<Page>) => {
    const pages: Page[] = [];
    let next: number | null = 0;
    while (next !== null) {
      const page = await read(next);
      expect(bytes(page.text)).toBeLessThanOrEqual(PAGE_BYTES);
      expect(page.text.length).toBeLessThanOrEqual(SKILL_FILE_PAGE.chars);
      expect(page.text).not.toMatch(/^[\uDC00-\uDFFF]|[\uD800-\uDBFF]$/u);
      pages.push(page);
      next = page.nextOffset;
    }
    return pages;
  };

  describe("the page bound", () => {
    it("is the smaller of the character and the byte bound, and never splits a character", () => {
      expect(skillPageEnd("a".repeat(100), 0, { chars: 10, bytes: 1000 })).toBe(10);
      expect(skillPageEnd("a".repeat(100), 0, { chars: 1000, bytes: 10 })).toBe(10);
      expect(skillPageEnd("é".repeat(100), 0, { chars: 1000, bytes: 11 })).toBe(5);
      expect(skillPageEnd("a".repeat(8) + "🌍" + "z".repeat(20), 0, { chars: 1000, bytes: 10 })).toBe(8);
      expect(skillPageEnd("a".repeat(8) + "🌍" + "z".repeat(20), 0, { chars: 9, bytes: 1000 })).toBe(8);
      expect(skillPageEnd("a".repeat(5), 2, { chars: 1000, bytes: 1000 })).toBe(5);
      expect(skillPageEnd("a".repeat(100), 90, { chars: 1000, bytes: 4 })).toBe(94);
    });
  });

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
      await readAssignedSkill({ skills: [skill] } as never, args(offset), SKILL_FILE_PAGE) as Page;
    const readers = [["the tool authority", throughAuthority], ["the handler with the fork page", direct]] as const;

    it.each(readers)("returns the 16,366 character skill with non-ASCII whole in one call, with no continue line (%s)", async (_name, reader) => {
      const text = orgSkill();
      expect({ chars: text.length, bytes: bytes(text) }).toEqual({ chars: 16_366, bytes: 16_369 });
      const page = await reader(await assigned(text))();
      expect({ length: page.text.length, nextOffset: page.nextOffset, instruction: page.instruction }).toEqual({ length: 16_366, nextOffset: null, instruction: undefined });
      expect(page.text).toBe(text);
      expectCutSafe(page, null);
    });

    it.each(readers)("pages a 40,000 character file by the 18 KiB byte bound, and the line names no versionId (%s)", async (_name, reader) => {
      const text = "x".repeat(40_000);
      const read = reader(await assigned(text));
      const first = await read();
      expect({ length: first.text.length, nextOffset: first.nextOffset }).toEqual({ length: PAGE_BYTES, nextOffset: PAGE_BYTES });
      expect(first.instruction).toBe(continuesAssigned(PAGE_BYTES));
      expect(first.instruction).not.toContain("versionId");
      expectCutSafe(first, continuesAssigned(PAGE_BYTES));
      const pages = await readAll(read);
      expect(pages.map(page => page.text.length)).toEqual([PAGE_BYTES, PAGE_BYTES, 40_000 - 2 * PAGE_BYTES]);
      expect(pages.map(page => page.text).join("")).toBe(text);
      expect(pages.at(-1)!.instruction).toBeUndefined();
    });

    it("bounds a page of two-byte characters by bytes, and reassembles the file", async () => {
      const text = "é".repeat(20_000);
      const pages = await readAll(throughAuthority(await assigned(text)));
      expect(pages[0]!.text.length).toBe(PAGE_BYTES / 2);
      expect(pages.map(page => page.text).join("")).toBe(text);
    });

    it("never splits a character at the byte bound", async () => {
      const text = "a".repeat(PAGE_BYTES - 2) + "🌍" + "z".repeat(10);
      const read = throughAuthority(await assigned(text));
      const first = await read();
      expect(first.nextOffset).toBe(PAGE_BYTES - 2);
      expect(first.text).toBe("a".repeat(PAGE_BYTES - 2));
      expect(first.instruction).toBe(continuesAssigned(PAGE_BYTES - 2));
      expect((await readAll(read)).map(page => page.text).join("")).toBe(text);
      // The authority settles a read failure into a failed receipt that names it.
      expect(await read(PAGE_BYTES - 1)).toMatchObject({ outcome: "failed", code: "runner_bridge_offset_splits_character" });
    });

    it("control: the handler's own default page is 6,000 characters, and workspace_read keeps its 6,000 character pages", async () => {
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
    /** The Runner's authority loads through its own cache, as the Runner does; the handler cell passes the fork page itself. */
    const throughAuthority = () => {
      const authority = authorityFor();
      return async (skill: string, extra: Record<string, unknown> = {}) =>
        await authority.execute({ tool: "load_skill", callId: randomUUID(), arguments: { skill, ...extra } }) as Page & { versionId: string };
    };
    const direct = () => {
      const cache = new SkillLibraryReadCache();
      return async (skill: string, extra: Record<string, unknown> = {}) =>
        await executeSkillLibraryTool({ db, companyId, tool: "load_skill", arguments: { skill, ...extra }, cache, authorize: async () => actor,
          page: SKILL_FILE_PAGE }) as Page & { versionId: string };
    };
    const readers = [["the tool authority", throughAuthority], ["the handler with the fork page", direct]] as const;
    /** Follows the line: the first page, then each next page with the returned versionId. */
    const loadAll = async (load: ReturnType<typeof throughAuthority>, skill: string) => {
      const first = await load(skill);
      return readAll(async offset => offset === 0 ? first : await load(skill, { versionId: first.versionId, offset }));
    };

    it.each(readers)("returns the 16,366 character skill with non-ASCII whole in one call, with the existing guidance and no continue line (%s)", async (_name, reader) => {
      const markdown = orgSkill();
      const page = await reader()(await seed(markdown));
      expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 16_366, nextOffset: null });
      expect(page.text).toBe(markdown);
      expect(page.instruction).toContain("Loading a skill does not grant tool or connection access");
      expect(page.instruction).not.toContain("The file continues");
      expectCutSafe(page, null);
    });

    it.each(readers)("pages a 40,000 character file by the 18 KiB byte bound, with the line and its versionId (%s)", async (_name, reader) => {
      const markdown = "x".repeat(40_000);
      const load = reader(), skill = await seed(markdown);
      const first = await load(skill);
      expect({ length: first.text.length, nextOffset: first.nextOffset }).toEqual({ length: PAGE_BYTES, nextOffset: PAGE_BYTES });
      expect(first.instruction).toContain(continuesLibrary(PAGE_BYTES));
      expect(first.instruction).toContain("Loading a skill does not grant tool or connection access");
      expectCutSafe(first, continuesLibrary(PAGE_BYTES));
      const pages = await loadAll(load, skill);
      expect(pages.map(page => page.text.length)).toEqual([PAGE_BYTES, PAGE_BYTES, 40_000 - 2 * PAGE_BYTES]);
      expect(pages.map(page => page.text).join("")).toBe(markdown);
      expect(pages.at(-1)!.instruction).not.toContain("The file continues");
      expect(createHash("sha256").update(markdown).digest("hex")).toBe(first.sha256);
    });

    it("bounds a page of two-byte characters by bytes, and never splits a character at the byte bound", async () => {
      const load = throughAuthority();
      const twoByte = "é".repeat(20_000);
      const pages = await loadAll(load, await seed(twoByte));
      expect(pages[0]!.text.length).toBe(PAGE_BYTES / 2);
      expect(pages.map(page => page.text).join("")).toBe(twoByte);
      const emoji = "a".repeat(PAGE_BYTES - 2) + "🌍" + "z".repeat(10);
      const emojiPages = await loadAll(load, await seed(emoji));
      expect(emojiPages[0]!.nextOffset).toBe(PAGE_BYTES - 2);
      expect(emojiPages[0]!.instruction).toContain(continuesLibrary(PAGE_BYTES - 2));
      expect(emojiPages.map(page => page.text).join("")).toBe(emoji);
    });

    it("control: the handler's own default page stays at 6,000 characters (this tree's)", async () => {
      const page = await executeSkillLibraryTool({ db, companyId, tool: "load_skill", arguments: { skill: await seed("v".repeat(30_000)) },
        cache: new SkillLibraryReadCache(), authorize: async () => actor }) as Page;
      expect({ length: page.text.length, nextOffset: page.nextOffset }).toEqual({ length: 6000, nextOffset: 6000 });
    });
  });
});
