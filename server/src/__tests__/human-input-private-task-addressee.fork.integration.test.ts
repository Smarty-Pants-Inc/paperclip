import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  authUsers, companyMemberships, heartbeatRuns, instanceUserRoles, issueAccessGrants, issues, issueThreadInteractions,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// Fork: a card an agent addresses to a person never shares a task with them. Real HTTP routes, real sign-ins, a
// signed agent token, the advertised runner tool and a real PostgreSQL; people read and answer through the routes.

const REFUSED = "interaction_addressee_task_private";
const CHAT_REFUSED = "interaction_chat_addressee_mismatch";
type Mode = "standard" | "planning" | "ask";
type Kind = "questions" | "confirmation" | "checkbox";
type Way = "tool" | "route";

if (!support.supported) console.warn(`Skipping private-task addressee tests: ${support.reason}`);

describe.skipIf(!support.supported)("a card an agent addresses to a person", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  // Sign-in is rate limited, so three people sign in once and join each test's own company.
  const owner = "rowan", reader = "hazel", stranger = "aspen";

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    await server.db.insert(authUsers).values([owner, reader, stranger].map(id => ({
      id, name: id, email: `${id}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    })));
    for (const id of [owner, reader, stranger]) await server.humanSession(id);
  }, 120_000);

  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  /** A company with an agent, the task's owner, a colleague the owner shares with, and a colleague left out. */
  async function garden() {
    const { companyId, agentId } = await server.fixture({ disableWakeOnDemand: true });
    const db = server.db;
    await db.insert(companyMemberships).values([owner, reader, stranger].map(principalId => ({
      companyId, principalType: "user", principalId, status: "active", membershipRole: "operator",
    })));

    const as = async (userId: string, method: "GET" | "POST", path: string, body?: unknown) => {
      const response = await fetch(`${server.apiUrl}/api${path}`, {
        method, headers: { "Content-Type": "application/json", Cookie: await server.humanSession(userId), Origin: server.apiUrl },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    const newTask = async (values: Record<string, unknown>) => {
      const made = await as(owner, "POST", `/companies/${companyId}/issues`, { title: "Plan the garden", ...values });
      expect(made.status, JSON.stringify(made.body)).toBe(201);
      return made.body as { id: string; visibility: string };
    };
    const share = async (taskId: string, userId: string) => {
      const shared = await as(owner, "POST", `/issues/${taskId}/access-grants`, { subjectType: "user", subjectId: userId });
      expect(shared.status, JSON.stringify(shared.body)).toBe(201);
    };

    /** The agent's live run on a task, and its two ways to make a card there. */
    const work = async (taskId: string, mode: Mode = "standard") => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({
        id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: taskId, responsibleUserId: owner,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: taskId },
      });
      await db.update(issues).set({ assigneeAgentId: agentId, status: "in_progress", workMode: mode, executionRunId: runId, checkoutRunId: runId })
        .where(and(eq(issues.companyId, companyId), eq(issues.id, taskId)));
      const tool = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId: taskId, runId, workMode: mode, apiUrl: server.apiUrl });
      const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, owner)!;
      const prompt = "Which plant should we grow?";
      const title = "Choose a plant";
      const options = [{ id: "sage", label: "Sage" }, { id: "mint", label: "Mint" }];
      const question = { id: "plant", prompt, selectionMode: "single", options };

      /** Resolves to the card, or to exactly what the agent reads when it is refused. */
      return async (way: Way, addresseeUserId: string | undefined, kind: Kind = "questions", idempotencyKey = "plant"):
        Promise<{ card: { id: string; addresseeUserId: string | null }; refusal?: undefined } | { card?: undefined; refusal: string }> => {
        const named = addresseeUserId === undefined ? {} : { addresseeUserId };
        if (way === "tool") {
          try {
            const result = await tool.execute({ tool: "request_human_input", callId: randomUUID(), arguments: {
              idempotencyKey, interactionKind: kind, title, prompt, continuationPolicy: "wake_assignee", ...named,
              payload: kind === "questions" ? { version: 1, questions: [question] } : kind === "checkbox" ? { options } : {},
            } }) as { interaction: { id: string; addresseeUserId: string | null } };
            return { card: result.interaction };
          } catch (error) {
            // Every provider hands the agent a refused tool call as its message alone.
            return { refusal: (error as Error).message };
          }
        }
        const response = await fetch(`${server.apiUrl}/api/issues/${taskId}/interactions`, {
          method: "POST", headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
          body: JSON.stringify({
            kind: kind === "questions" ? "ask_user_questions" : kind === "checkbox" ? "request_checkbox_confirmation" : "request_confirmation",
            idempotencyKey, title, summary: prompt, continuationPolicy: "wake_assignee", ...named,
            payload: kind === "questions" ? { version: 1, questions: [question] }
              : { version: 1, prompt, ...(kind === "checkbox" ? { options } : {}) },
          }),
        });
        const text = await response.text();
        return response.status === 201 ? { card: JSON.parse(text) } : { refusal: `${response.status} ${text}` };
      };
    };

    const cards = (taskId: string) => db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
      .where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, taskId)));
    /** Every grant in the company, on any task: a refusal may leave none, on the task or on its root. */
    const grants = async () => (await db.select({ id: issueAccessGrants.id, issueId: issueAccessGrants.issueId, subjectId: issueAccessGrants.subjectId })
      .from(issueAccessGrants).innerJoin(issues, eq(issues.id, issueAccessGrants.issueId))
      .where(eq(issues.companyId, companyId))).sort((a, b) => a.id.localeCompare(b.id));
    const reads = async (userId: string, taskId: string) => (await as(userId, "GET", `/issues/${taskId}`)).status;
    const answer = (userId: string, taskId: string, cardId: string) =>
      as(userId, "POST", `/issues/${taskId}/interactions/${cardId}/respond`, { answers: [{ questionId: "plant", optionIds: ["mint"] }] });
    const accept = (userId: string, taskId: string, cardId: string) =>
      as(userId, "POST", `/issues/${taskId}/interactions/${cardId}/accept`, {});

    /** A private task, or a private child of one, the owner shares on its root with the reader only. */
    const privateTask = async (shape: "task" | "child") => {
      const root = await newTask({ visibility: "private" });
      const task = shape === "task" ? root : await newTask({ title: "Order the seeds", parentId: root.id });
      expect(task.visibility).toBe("private");
      await share(root.id, reader);
      expect([await reads(owner, task.id), await reads(reader, task.id), await reads(stranger, task.id)]).toEqual([200, 200, 404]);
      return { root, task };
    };
    return { companyId, agentId, db, owner, reader, stranger, as, newTask, share, work, cards, grants, reads, answer, accept, privateTask };
  }

  function expectPrivateRefusal(refusal: string | undefined) {
    expect(refusal, "the card was made").toBeDefined();
    expect(refusal).toContain(REFUSED);
    expect(refusal).toContain("may not read this private task");
    expect(refusal).toContain("No card was made");
    expect(refusal).toContain("Ask your lead");
  }

  for (const shape of ["task", "child"] as const) {
    for (const way of ["tool", "route"] as const) {
      it.each(["questions", "confirmation", "checkbox"] as const)(
        `private ${shape}, by the ${way}: %s for a person who may not read it is refused, with no card and no grant`, async kind => {
          const g = await garden();
          const { root, task } = await g.privateTask(shape);
          const ask = await g.work(task.id);
          const before = await g.grants();

          const { refusal } = await ask(way, g.stranger, kind);

          expect.soft(await g.cards(task.id)).toEqual([]);
          expect.soft(await g.grants()).toEqual(before);
          expect.soft([await g.reads(g.stranger, task.id), await g.reads(g.stranger, root.id)]).toEqual([404, 404]);
          expectPrivateRefusal(refusal);
        });

      it(`private ${shape}, by the ${way}: a person who may read it is asked, gains no grant, and only they can answer`, async () => {
        const g = await garden();
        const { task } = await g.privateTask(shape);
        const ask = await g.work(task.id);
        const before = await g.grants();

        const { card, refusal } = await ask(way, g.reader);

        expect(refusal).toBeUndefined();
        expect(card!.addresseeUserId).toBe(g.reader);
        expect(await g.cards(task.id)).toEqual([{ id: card!.id }]);
        expect(await g.grants()).toEqual(before);
        expect((await g.answer(g.owner, task.id, card!.id)).status).toBe(403);
        expect((await g.answer(g.stranger, task.id, card!.id)).status).toBe(403);
        const answered = await g.answer(g.reader, task.id, card!.id);
        expect(answered.status, JSON.stringify(answered.body)).toBe(200);
        expect(answered.body).toMatchObject({ status: "answered", resolvedByUserId: g.reader });
      });
    }
  }

  it("the task's owner can be named without a grant", async () => {
    const g = await garden();
    const { task } = await g.privateTask("task");
    const ask = await g.work(task.id);
    const before = await g.grants();
    expect((await ask("tool", g.owner)).card?.addresseeUserId).toBe(g.owner);
    expect(await g.grants()).toEqual(before);
  });

  it("an instance admin, who may already read every task, can be named without a standing grant", async () => {
    const g = await garden();
    const { task } = await g.privateTask("task");
    const ask = await g.work(task.id);
    const before = await g.grants();
    await g.db.insert(instanceUserRoles).values({ userId: g.stranger, role: "instance_admin" });
    try {
      expect(await g.reads(g.stranger, task.id)).toBe(200);
      expect((await ask("tool", g.stranger)).card?.addresseeUserId).toBe(g.stranger);
    } finally {
      await g.db.delete(instanceUserRoles).where(eq(instanceUserRoles.userId, g.stranger));
    }
    expect(await g.grants()).toEqual(before);
    expect(await g.reads(g.stranger, task.id)).toBe(404);
  });

  it.each([["private", "tool"], ["private", "route"], ["ordinary", "tool"], ["ordinary", "route"]] as const)(
    "an instance admin who isn't an active member here can't be named (%s task, by the %s), since they could never answer", async (kind, way) => {
      const g = await garden();
      const other = await garden();
      const task = kind === "private" ? (await g.privateTask("task")).task : await g.newTask({});
      const ask = await g.work(task.id);
      // Has never belonged to any company. A person of this case's own, so nobody else's memberships are touched.
      const nobody = `sorrel-${randomUUID().slice(0, 8)}`;
      await g.db.insert(authUsers).values({ id: nobody, name: "sorrel", email: `${nobody}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      const membershipsOf = (userId: string, ...more: Parameters<typeof and>) =>
        and(eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, userId), ...more);
      const here = membershipsOf(g.stranger, eq(companyMemberships.companyId, g.companyId));
      expect(await g.db.select().from(companyMemberships).where(membershipsOf(g.stranger, eq(companyMemberships.companyId, other.companyId)))).toHaveLength(1);
      expect(await g.db.select().from(companyMemberships).where(membershipsOf(nobody))).toEqual([]);
      const before = await g.grants();
      for (const [leaves, person] of [["was never a member", g.stranger], ["left", g.stranger], ["belongs to no company", nobody]] as const) {
        await g.db.delete(companyMemberships).where(here);
        if (leaves === "left") await g.db.insert(companyMemberships).values({ companyId: g.companyId, principalType: "user", principalId: person, membershipRole: "owner", status: "archived" });
        await g.db.insert(instanceUserRoles).values({ userId: person, role: "instance_admin" });
        try {
          if (person === g.stranger) expect(await g.reads(person, task.id), "their own page").toBe(404);
          const { card, refusal } = await ask(way, person, "questions", `plant-${leaves}`);
          expect(card, leaves).toBeUndefined();
          expect(refusal).toContain("interaction_addressee_user_unavailable");
          expect(refusal).toContain("not an active member of this company");
        } finally {
          await g.db.delete(instanceUserRoles).where(eq(instanceUserRoles.userId, person));
        }
      }
      expect(await g.cards(task.id)).toEqual([]);
      expect(await g.grants()).toEqual(before);
    });

  it("the same call works once the owner shares the task, and is refused again after the share is taken back", async () => {
    const g = await garden();
    const { task } = await g.privateTask("task");
    const ask = await g.work(task.id);
    expectPrivateRefusal((await ask("tool", g.stranger)).refusal);

    await g.share(task.id, g.stranger);
    expect((await ask("tool", g.stranger)).card?.addresseeUserId).toBe(g.stranger);

    const [grant] = (await g.grants()).filter(row => row.subjectId === g.stranger);
    expect((await g.as(g.owner, "POST", `/issues/${task.id}/access-grants/${grant!.id}/revoke`, {})).status).toBe(200);
    expectPrivateRefusal((await ask("tool", g.stranger, "questions", "second-plant")).refusal);
    expect(await g.reads(g.stranger, task.id)).toBe(404);
  });

  it.each(["standard", "planning", "ask"] as const)("standard task in %s mode: any member can be named and only they can answer", async mode => {
    const g = await garden();
    const task = await g.newTask({});
    const ask = await g.work(task.id, mode);
    const { card, refusal } = await ask("tool", g.stranger);
    expect(refusal).toBeUndefined();
    expect(card!.addresseeUserId).toBe(g.stranger);
    expect(await g.grants()).toEqual([]);
    expect((await g.answer(g.owner, task.id, card!.id)).status).toBe(403);
    expect((await g.answer(g.stranger, task.id, card!.id)).body).toMatchObject({ status: "answered", resolvedByUserId: g.stranger });
  });

  it("a private task's card that names no one is still made and stays unaddressed", async () => {
    const g = await garden();
    const { task } = await g.privateTask("task");
    const ask = await g.work(task.id);
    const before = await g.grants();
    const { card, refusal } = await ask("tool", undefined);
    expect(refusal).toBeUndefined();
    expect(await g.cards(task.id)).toEqual([{ id: card!.id }]);
    expect(await g.db.select({ to: issueThreadInteractions.addresseeUserId }).from(issueThreadInteractions)
      .where(and(eq(issueThreadInteractions.companyId, g.companyId), eq(issueThreadInteractions.id, card!.id)))).toEqual([{ to: null }]);
    expect(await g.grants()).toEqual(before);
  });

  it("the refusal of someone outside the company carries its code to the agent too", async () => {
    const g = await garden();
    const task = await g.newTask({});
    const visitor = `juniper-${randomUUID().slice(0, 8)}`;
    await g.db.insert(authUsers).values({ id: visitor, name: "juniper", email: `${visitor}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    const ask = await g.work(task.id);
    expect((await ask("tool", visitor)).refusal).toContain("interaction_addressee_user_unavailable");
    expect(await g.cards(task.id)).toEqual([]);
  });

  describe("in a person's chat with the agent", () => {
    async function chat() {
      const g = await garden();
      const opened = await g.as(g.owner, "POST", `/companies/${g.companyId}/chats/${g.agentId}`, {});
      expect(opened.status, JSON.stringify(opened.body)).toBe(200);
      const chatId = opened.body.id as string;
      return { g, chatId, ask: await g.work(chatId) };
    }

    it.each([
      ["tool", "questions"], ["tool", "confirmation"], ["tool", "checkbox"],
      ["route", "questions"], ["route", "confirmation"], ["route", "checkbox"],
    ] as const)("by the %s: a %s card that names someone else is refused", async (way, kind) => {
      const { g, chatId, ask } = await chat();
      const before = await g.grants();
      const { refusal } = await ask(way, g.stranger, kind);
      expect.soft(await g.cards(chatId)).toEqual([]);
      expect.soft(await g.grants()).toEqual(before);
      expect(refusal, "the card was made").toBeDefined();
      expect(refusal).toContain(CHAT_REFUSED);
    });

    it.each(["tool", "route"] as const)("by the %s: a confirmation that names the chat's owner is made, and they can accept it", async way => {
      const { g, chatId, ask } = await chat();
      const { card, refusal } = await ask(way, g.owner, "confirmation");
      expect(refusal).toBeUndefined();
      expect(card!.addresseeUserId).toBe(g.owner);
      const accepted = await g.accept(g.owner, chatId, card!.id);
      expect(accepted.status, JSON.stringify(accepted.body)).toBe(200);
      expect(accepted.body).toMatchObject({ status: "accepted", resolvedByUserId: g.owner });
    });
  });

  it("a card a person makes for a colleague stays as it was", async () => {
    const g = await garden();
    const { task } = await g.privateTask("task");
    const made = await g.as(g.owner, "POST", `/issues/${task.id}/interactions`, {
      kind: "request_confirmation", idempotencyKey: "from-owner", title: "Choose a plant", continuationPolicy: "none",
      addresseeUserId: g.stranger, payload: { version: 1, prompt: "Grow mint?" },
    });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    expect(await g.reads(g.stranger, task.id)).toBe(200);
  });
});
