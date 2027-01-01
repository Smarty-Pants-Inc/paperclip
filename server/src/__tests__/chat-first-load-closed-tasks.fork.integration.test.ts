// The first load of a task's chat, for one task and for several (services/activity-task-text.ts): it brings the entries of the
// task's own activity page, by the same rule. A task that the reader may not open is named by its number, never by its words, and an
// entry about a private project says nothing of the project. A written list of cases, through the assembled server with its
// production sign-in and key checks and PostgreSQL. People, agents, tasks, projects and texts are made up.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startClosedTaskLog, word, wordsIn, type ClosedTaskLog } from "./helpers/closed-task-log.js";

type Entry = { action: string; entityType: string; entityId: string; details: Record<string, unknown> | null };
const READERS = ["viewer", "operator", "agent"] as const;

describe("the first load of an open task's chat, for a reader who may not open every task that it names", () => {
  let w: ClosedTaskLog, project: string, another: string;
  beforeAll(async () => {
    w = await startClosedTaskLog();
    ({ id: project } = await w.done(w.request(w.owner, "POST", `/companies/${w.f.companyId}/projects`, { name: word("private", "name"), visibility: "private" })));
    await w.log("project", project, { name: word("private", "name"), description: word("private", "description"), sourceIssueId: w.task.open }, "project.created");
    ({ id: another } = await w.done(w.request(w.owner, "POST", `/companies/${w.f.companyId}/issues`, { title: "Another open task", projectId: w.f.projectId })));
  }, 180_000);
  afterAll(async () => { await w?.close(); });

  const loads: Array<[name: string, path: () => string, entries: (body: unknown) => Entry[]]> = [
    ["one task", () => `/issues/${w.task.open}/chat-bootstrap`, body => (body as { recentActivity: Entry[] }).recentActivity],
    ["one task by its number", () => `/issues/${w.number.open}/chat-bootstrap`, body => (body as { recentActivity: Entry[] }).recentActivity],
    ["several tasks", () => `/companies/${w.f.companyId}/issues/chat-bootstrap?ids=${another},${w.task.open}`, body => { const { items } = body as { items: Array<{ recentActivity: Entry[] }> }; expect(items).toHaveLength(2); return items[1]!.recentActivity; }],
  ];
  const load = async (who: typeof READERS[number] | "owner", [, path, entries]: typeof loads[number]) => {
    const { status, text } = await w.request(w[who], "GET", path());
    expect(status, text.slice(0, 200)).toBe(200);
    const shown = entries(JSON.parse(text));
    /** Every place where an entry of the open task names the closed one. */
    const linked = shown.flatMap(entry => Object.values(entry.details ?? {}).flatMap(value => Array.isArray(value) ? value as unknown[] : [])).filter(named => (named as { id?: string } | null)?.id === w.task.closed);
    return { text: JSON.stringify(shown), shown, linked };
  };

  describe.each(loads)("%s", (...page) => {
    it.each(READERS)("%s: the closed task's number and the project's id, and none of their words", async who => {
      const { text, shown, linked } = await load(who, page);
      expect({ closed: wordsIn(text, "closed"), gone: wordsIn(text, "gone"), private: wordsIn(text, "private") }).toEqual({ closed: [], gone: [], private: [] });
      expect(linked.length).toBeGreaterThan(0);
      for (const task of linked) expect(task).toEqual({ id: w.task.closed, identifier: w.number.closed });
      expect(text).toContain(w.gone.identifier);
      expect(shown.filter(entry => entry.entityId === project).map(entry => entry.details)).toEqual([null]);
      // The open task's own words are all there.
      expect(["answer", "description", "title"].filter(place => !wordsIn(text, "open").includes(place))).toEqual([]);
    });
    it("whoever may open them reads both as before", async () => {
      const { text, linked } = await load("owner", page);
      expect(linked.length).toBeGreaterThan(0);
      for (const task of linked) expect(task).toEqual({ id: w.task.closed, identifier: w.number.closed, title: word("closed", "title") });
      expect(wordsIn(text, "private")).toEqual(["description", "name"]);
    });
    it.each([...READERS, "owner"] as const)("%s: the same entries as on the task's own activity page", async who => {
      const own = JSON.parse((await w.request(w[who], "GET", `/issues/${w.task.open}/activity?view=recent`)).text) as Entry[];
      expect((await load(who, page)).shown).toEqual(own);
    });
  });
});
