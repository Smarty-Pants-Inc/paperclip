// The company's activity feed, a task's own activity page and a person's profile (services/activity-task-text.ts): a task that its
// reader may not open is named by its number, never by its words. There and in the log of agent actions, an entry about a private
// project says that it took place, and nothing of the project. A written list of cases, through the assembled server with its
// production sign-in and key checks and PostgreSQL. People, agents, tasks, projects and texts are made up.
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { projects } from "@paperclipai/db";
import { asAdministrator, startClosedTaskLog, word, wordsIn, type ClosedTaskLog } from "./helpers/closed-task-log.js";

type Entry = { action: string; entityType: string; entityId: string; details: Record<string, unknown> | null };
type Profile = { recentIssues: Array<{ id: string; identifier: string | null; title: string }>; recentActivity: Entry[]; stats: unknown; daily: unknown; topAgents: unknown; topProviders: unknown };
const READERS = ["viewer", "operator", "agent"] as const;

describe("the pages that show what happened, for a reader who may open one task and not the other", () => {
  let w: ClosedTaskLog;
  /** A private project without any task, one that everybody may open, and one that is gone. */
  const project = { private: "", public: "", deleted: "" };
  beforeAll(async () => {
    w = await startClosedTaskLog();
    // The profile shows the tasks that a person had a hand in.
    for (const which of ["closed", "open"] as const) await w.done(w.request(w.owner, "POST", `/issues/${w.task[which]}/comments`, { body: "Thank you." }));
    for (const which of ["private", "public", "deleted"] as const) {
      const words = { name: word(which, "name"), description: word(which, "description") };
      ({ id: project[which] } = await w.done(w.request(w.owner, "POST", `/companies/${w.f.companyId}/projects`, { ...words, visibility: which === "private" ? "private" : "open" })));
      // The same as an agent leaves it, made while it worked on the open task.
      await w.log("project", project[which], { ...words, sourceIssueId: w.task.open, repositories: [{ id: "1", name: word(which, "repository"), url: "https://example.invalid/repository" }] }, "project.created");
      await w.log("project", project[which], { workspaceId: project[which], name: word(which, "workspace"), cwd: `/work/${word(which, "path")}` }, "project.workspace_created");
    }
    await w.db.delete(projects).where(eq(projects.id, project.deleted));
  }, 180_000);
  afterAll(async () => { await w?.close(); });

  const pages: Array<[name: string, path: () => string, places: string[]]> = [
    ["the company's feed", () => `/companies/${w.f.companyId}/activity?limit=500`, ["answer", "description", "folder", "note", "output", "title"]],
    ["the company's feed, tasks only", () => `/companies/${w.f.companyId}/activity?entityType=issue&limit=500`, ["answer", "description", "title"]],
    ["the open task's own page", () => `/issues/${w.task.open}/activity`, ["answer", "description", "title"]],
    ["its last entries", () => `/issues/${w.task.open}/activity?view=recent`, ["answer", "description", "title"]],
    ["its entries for some comments", () => `/issues/${w.task.open}/activity?view=comment-inputs&commentIds=${w.naming}`, ["title"]],
  ];
  /** Every place where an entry of the open task names the closed one. */
  const linked = (text: string) => (JSON.parse(text) as Entry[]).filter(entry => entry.entityId === w.task.open)
    .flatMap(entry => Object.values(entry.details ?? {}).flatMap(value => Array.isArray(value) ? value as unknown[] : [])).filter((named): named is { id: string } => (named as { id?: string } | null)?.id === w.task.closed);

  describe.each(pages)("%s", (_name, path, places) => {
    it.each(READERS)("%s: the closed task's number, and none of its words", async who => {
      const { status, text } = await w.request(w[who], "GET", path()), named = linked(text);
      expect([status, wordsIn(text, "closed")]).toEqual([200, []]);
      expect(named.length).toBeGreaterThan(0);
      for (const task of named) expect(task).toEqual({ id: w.task.closed, identifier: w.number.closed });
      expect(places.filter(place => !wordsIn(text, "open").includes(place))).toEqual([]);
    });
    it("whoever may open the closed task still gets its title", async () => {
      const { status, text } = await w.request(w.owner, "GET", path()), named = linked(text);
      expect([status, named.length > 0]).toEqual([200, true]);
      for (const task of named) expect(task).toEqual({ id: w.task.closed, identifier: w.number.closed, title: word("closed", "title") });
    });
  });

  it.each(pages.slice(0, 4))("%s names a deleted task by its number, for everybody", async (_name, path) => {
    for (const who of [...READERS, "owner"] as const) {
      const { text } = await w.request(w[who], "GET", path());
      expect([text.includes(w.gone.identifier), wordsIn(text, "gone")], who).toEqual([true, []]);
    }
  });

  const NAMES = ["description", "name"], ALL = ["description", "name", "path", "repository", "workspace"], MADE = ["description", "name", "repository"];
  const audit = () => `/companies/${w.f.companyId}/audit/agent-actions`;
  /** Where an entry about a project shows, who gets the page, and which words of the public project stand there. */
  const projectPages: Array<[name: string, who: typeof READERS[number], path: () => string, words: string[]]> = [
    ["the agents' actions", "operator", () => `${audit()}?limit=200`, ALL],
    ["everybody's actions", "operator", () => `${audit()}?actorScope=all&limit=200`, ALL],
    ["everybody's actions", "viewer", () => `${audit()}?actorScope=all&limit=200`, []],
    ["everybody's actions", "agent", () => `${audit()}?actorScope=all&limit=200`, []],
    ["the file of everybody's actions", "operator", () => `${audit()}.csv?actorScope=all`, []],
    ...READERS.map(who => ["the company's feed", who, () => `/companies/${w.f.companyId}/activity?limit=500`, ALL] as [string, typeof who, () => string, string[]]),
    ...READERS.map(who => ["the open task's own page", who, () => `/issues/${w.task.open}/activity`, MADE] as [string, typeof who, () => string, string[]]),
    ...READERS.map(who => ["a person's profile", who, () => `/companies/${w.f.companyId}/users/${w.owner.id}/profile`, NAMES] as [string, typeof who, () => string, string[]]),
  ];
  it.each(projectPages)("a private project on %s, %s: none of its words", async (name, who, path, words) => {
    const { status, text } = await w.request(w[who], "GET", path());
    expect(status).toBe(200);
    // Its entry is there with its id. Only the feed leaves out a project that the reader may not open or that is gone (skill-access.ts, activityCondition).
    expect((["public", "private", "deleted"] as const).filter(which => text.includes(project[which]))).toEqual(name === "the company's feed" ? ["public"] : ["public", "private", "deleted"]);
    expect({ private: wordsIn(text, "private"), deleted: wordsIn(text, "deleted"), public: wordsIn(text, "public") }).toEqual({ private: [], deleted: [], public: words });
  });
  it("whoever may open the private project reads its words as before", async () => {
    for (const path of [`${audit()}?actorScope=all&limit=200`, `/companies/${w.f.companyId}/activity?limit=500`]) expect(wordsIn((await w.request(w.owner, "GET", path)).text, "private"), path).toEqual(ALL);
    expect(wordsIn((await w.request(w.owner, "GET", `/issues/${w.task.open}/activity`)).text, "private")).toEqual(MADE);
    expect(wordsIn((await w.request(w.owner, "GET", `/companies/${w.f.companyId}/users/${w.owner.id}/profile`)).text, "private")).toEqual(NAMES);
  });

  describe("a person's profile", () => {
    const profile = async (who: typeof READERS[number] | "owner") => {
      const { status, text } = await w.request(w[who], "GET", `/companies/${w.f.companyId}/users/${w.owner.id}/profile`);
      expect(status, text.slice(0, 200)).toBe(200);
      return { text, page: JSON.parse(text) as Profile };
    };
    it.each(READERS)("%s: the task list leaves the closed task out, and an entry names it by its number", async who => {
      const { text, page } = await profile(who);
      expect(wordsIn(text, "closed")).toEqual([]);
      expect(page.recentIssues.map(({ id, identifier, title }) => ({ id, identifier, title }))).toEqual([{ id: w.task.open, identifier: w.number.open, title: word("open", "title") }]);
      expect(page.recentActivity.filter(entry => entry.entityId === w.task.closed)).toEqual([]);
      expect(page.recentActivity.filter(entry => entry.entityId === w.task.open).length).toBeGreaterThan(1);
      const named = linked(JSON.stringify(page.recentActivity));
      expect(named.length).toBeGreaterThan(0);
      for (const task of named) expect(task).toEqual({ id: w.task.closed, identifier: w.number.closed });
    });
    it("whoever may open both sees both, and the counts and costs are the same for everybody", async () => {
      const { page } = await profile("owner");
      expect(page.recentIssues.map(issue => issue.title).sort()).toEqual([word("closed", "title"), word("open", "title")]);
      expect(page.recentActivity.some(entry => entry.entityId === w.task.closed)).toBe(true);
      expect(linked(JSON.stringify(page.recentActivity)).every(task => (task as { title?: string }).title === word("closed", "title"))).toBe(true);
      const counts = ({ stats, daily, topAgents, topProviders }: Profile) => ({ stats, daily, topAgents, topProviders });
      for (const who of READERS) expect(counts((await profile(who)).page), who).toEqual(counts(page));
    });
  });

  it("a server administrator's connected assistant gets a full page of the feed: an entry he may not read takes no place in it, and none in the count", async () => {
    for (const which of ["open", "open", "closed"] as const) await w.log("issue", w.task[which], {}, "place.kept");
    await asAdministrator(w, async get => {
      const feed = async (as: "session" | "mcp_oauth", query: string) => (JSON.parse((await get(as, `/companies/${w.f.companyId}/activity?${query}`)).text) as Array<{ entityId: string }>).map(entry => entry.entityId);
      expect({ administrator: await feed("session", "entityType=issue&limit=2"), assistant: await feed("mcp_oauth", "entityType=issue&limit=2") })
        .toEqual({ administrator: [w.task.closed, w.task.open], assistant: [w.task.open, w.task.open] });
      for (const as of ["session", "mcp_oauth"] as const) {
        const { status, text } = await get(as, `/agents/${w.worker}/activity-summary?since=2020-01-01T00:00:00.000Z&cap=500`);
        expect({ status, count: (JSON.parse(text) as { count: number }).count }, as).toEqual({ status: 200, count: (await feed(as, `agentId=${w.worker}&limit=500`)).length });
      }
    });
  });
});
