// The log of what agents did, as a list and as a file (services/activity-task-text.ts): an entry about a task that its reader may
// not open says who did what and when, with the task's number, and none of its words. A written list of cases, through the
// assembled server with its production sign-in and key checks and PostgreSQL. People, agents, tasks and texts are made up.
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import express from "express";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { errorHandler } from "../middleware/index.js";
import { activityRoutes } from "../routes/activity.js";
import { MARK, startClosedTaskLog, wordsIn, type ClosedTaskLog, type Reader } from "./helpers/closed-task-log.js";

type Item = { id: string; action: string; entityType: string; entityId: string; actorId: string | null; createdAt: string; details: Record<string, unknown> | null; entity: { issue: { id: string; identifier: string | null; title: string | null } | null; comment: unknown; document: unknown } };
const itemsOf = (text: string) => (JSON.parse(text) as { items: Item[] }).items;

describe("the log of what agents did, for a reader who may open one task and not the other", () => {
  let w: ClosedTaskLog, list: string, owner: Reader, operator: Reader & { id: string }, task: ClosedTaskLog["task"], number: ClosedTaskLog["number"], request: ClosedTaskLog["request"], done: ClosedTaskLog["done"];
  beforeAll(async () => { w = await startClosedTaskLog(); ({ owner, operator, task, number, request, done } = w); list = `/companies/${w.f.companyId}/audit/agent-actions`; }, 180_000);
  afterAll(async () => { await w?.close(); });

  const FULL = ["answer", "description", "document", "folder", "heading", "note", "output", "title"], ENTITY = ["answer", "document", "title"];
  type Case = [reader: "operator" | "viewer" | "agent", form: string, path: () => string, status: 200 | 403, open: string[]];
  const cases: Case[] = [
    ["operator", "agents' actions", () => "?limit=200", 200, FULL],
    ["operator", "everybody's actions", () => "?actorScope=all&limit=200", 200, FULL],
    ["operator", "the actions for one person", () => `?responsibleUserId=${w.f.responsibleUserId}&limit=200`, 200, ["answer", "description", "document"]],
    ["operator", "one agent's actions", () => `?agentId=${w.worker}&limit=200`, 200, FULL],
    ["operator", "the file of agents' actions", () => ".csv", 200, ENTITY],
    ["operator", "the file of everybody's actions", () => ".csv?actorScope=all", 200, ENTITY],
    ["viewer", "agents' actions", () => "?limit=200", 403, []],
    ["viewer", "everybody's actions", () => "?actorScope=all&limit=200", 200, ENTITY],
    ["viewer", "the file of agents' actions", () => ".csv", 403, []],
    ["viewer", "the file of everybody's actions", () => ".csv?actorScope=all", 403, []],
    ["agent", "agents' actions", () => "?limit=200", 403, []],
    ["agent", "everybody's actions", () => "?actorScope=all&limit=200", 200, ENTITY],
    ["agent", "the file of agents' actions", () => ".csv", 403, []],
    ["agent", "the file of everybody's actions", () => ".csv?actorScope=all", 403, []],
  ];
  it.each(cases)("%s, %s", async (who, _form, path, status, open) => {
    const reader = w[who];
    for (const [which, opens] of [["open", 200], ["closed", 404]] as const) expect((await request(reader, "GET", `/issues/${task[which]}`)).status, `opens the ${which} task`).toBe(opens);
    const answer = await request(reader, "GET", list + path());
    expect(answer.status, answer.text.slice(0, 200)).toBe(status);
    expect({ closed: wordsIn(answer.text, "closed"), missing: open.filter(place => !wordsIn(answer.text, "open").includes(place)) }).toEqual({ closed: [], missing: [] });
    if (status === 403) return;
    // The entries about the closed task are there, with its number.
    expect(answer.text).toContain(number.closed);
  });

  it("whoever may open both reads every word, and the others get the same entries in the same order", async () => {
    const own = await request(owner, "GET", `${list}?limit=200`), file = await request(owner, "GET", `${list}.csv`), others = await request(operator, "GET", `${list}?limit=200`);
    for (const which of ["closed", "open"] as const) {
      expect(wordsIn(own.text, which)).toEqual(which === "closed" ? [...FULL, "later"].sort() : FULL);
      expect(wordsIn(file.text, which).filter(place => ENTITY.includes(place))).toEqual(ENTITY);
    }
    const seen = (item: Item) => [item.id, item.action, item.entityType, item.entityId, item.actorId, item.createdAt, item.entity.issue?.id, item.entity.issue?.identifier];
    expect(itemsOf(others.text).map(seen)).toEqual(itemsOf(own.text).map(seen));
  });

  it("an entry about the closed task has its number and nothing else of it", async () => {
    const about = itemsOf((await request(operator, "GET", `${list}?limit=200`)).text).filter(item => item.entity.issue?.id === task.closed);
    expect(new Set(about.map(item => item.entityType))).toEqual(new Set(["issue", "issue_comment", "issue_document"]));
    for (const item of about) expect({ details: item.details, entity: item.entity }, item.action).toEqual({ details: null, entity: { issue: { id: task.closed, identifier: number.closed, title: null }, comment: null, document: null } });
  });

  it("an entry about the open task names the closed one by its number, whether it was written today or before", async () => {
    const linked = (text: string) => itemsOf(text).filter(item => item.entityId === task.open).flatMap(item => ["addedBlockedByIssues", "addedReferencedIssues", "currentReferencedIssues"].flatMap(member =>
      ((item.details?.[member] ?? []) as Array<{ id: string }>).map(named => ({ member, action: item.action, named }))));
    const [mine, others] = [linked((await request(owner, "GET", `${list}?actorScope=all&limit=200`)).text), linked((await request(operator, "GET", `${list}?actorScope=all&limit=200`)).text)];
    expect(mine.filter(({ named }) => named.id === task.closed).length).toBeGreaterThanOrEqual(3);
    expect(new Set(mine.map(({ member }) => member))).toEqual(new Set(["addedBlockedByIssues", "addedReferencedIssues", "currentReferencedIssues"]));
    expect(others).toEqual(mine.map(entry => entry.named.id === task.closed ? { ...entry, named: { id: task.closed, identifier: number.closed } } : entry));
  });

  it("an entry about the open task names a deleted one by its number, for everybody", async () => {
    for (const reader of [owner, operator]) {
      const { text } = await request(reader, "GET", `${list}?limit=200`), named = itemsOf(text).flatMap(item => (item.details?.removedReferencedIssues ?? []) as unknown[]);
      expect({ named, words: wordsIn(text, "gone") }, reader.name).toEqual({ named: [w.gone], words: [] });
    }
  });

  it("an entry of another kind keeps ids, codes and the names of changed fields, and a name of its own", async () => {
    const [approval, workspace, run, skills] = (["approval", "execution_workspace", "company_skill_test_run", "company_skill"] as const).map(kind => (items: Item[]) => items.filter(item => item.entityType === kind));
    const items = itemsOf((await request(operator, "GET", `${list}?limit=200`)).text), isOpen = (item: Item) => JSON.stringify(item).includes(`open-`);
    expect(approval!(items).find(item => !isOpen(item))!.details).toEqual({ type: "request_board_approval" });
    expect(workspace!(items).find(item => !isOpen(item))!.details).toEqual({ changedKeys: ["cleanupReason", "status"], cleanupWarnings: [] });
    expect(run!(items).find(item => !isOpen(item))!.details).toEqual({ issueId: task.closed, status: "succeeded" });
    expect(skills!(items).map(item => item.details!.name).sort()).toEqual([`skill-closed-${MARK}`, `skill-open-${MARK}`]);
  });

  it("asks the task's own question: the words come with a share and go with it", async () => {
    const read = async () => { const [all, file] = [await request(operator, "GET", `${list}?limit=200`), await request(operator, "GET", `${list}.csv`)]; return [wordsIn(all.text, "closed").length, wordsIn(file.text, "closed").length].map(Boolean); };
    expect(await read()).toEqual([false, false]);
    const { id } = await done(request(owner, "POST", `/issues/${task.closed}/access-grants`, { subjectType: "user", subjectId: operator.id }));
    expect(await read()).toEqual([true, true]);
    await done(request(owner, "POST", `/issues/${task.closed}/access-grants/${id}/revoke`, {}));
    expect(await read()).toEqual([false, false]);
  });

  it("a server administrator's connected assistant reads as that person, not as the administrator", async () => {
    let source = "session";
    const app = express();
    app.use((req, _res, next) => { req.actor = { type: "board", userId: operator.id, isInstanceAdmin: true, source, companyIds: [w.f.companyId], memberships: [{ companyId: w.f.companyId, membershipRole: "operator", status: "active" }] } as never; next(); });
    app.use("/api", activityRoutes(w.db));
    app.use(errorHandler);
    const http = app.listen(0, "127.0.0.1");
    await once(http, "listening");
    try {
      const read = async (as: string) => { source = as; const answer = await fetch(`http://127.0.0.1:${(http.address() as AddressInfo).port}/api${list}?actorScope=all&limit=200`); return [answer.status, wordsIn(await answer.text(), "closed").length > 0]; };
      expect([await read("session"), await read("mcp_oauth")]).toEqual([[200, true], [200, false]]);
    } finally { http.close(); }
  });
});
