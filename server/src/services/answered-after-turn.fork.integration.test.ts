import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { agents, authUsers, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, personalCredentialHolders, runIdentityContexts, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createAutomaticGoalCommentSteering } from "../modules/wake-queue/application/automatic-goal-comment-steering.js";
import { reserveSteeredIdentity } from "./run-identity.js";

// The server reads its list once, when it starts. Drew, Eli and Finn are on it in every case; nobody else is.
const LISTED = vi.hoisted(() => {
  const ids = { drew: "drew-on-the-list", eli: "eli-on-the-list", finn: "finn-on-the-list" };
  process.env.PAPERCLIP_JOINED_TURN_USER_IDS = ` ${ids.drew},${ids.eli}, ${ids.finn} `;
  return ids;
});
const { commentJoinsRunningTurn, messagesAnsweredAfterThisTurn } = await import("./answered-after-turn.fork.js");

// Whether another person's message goes into the running turn. The whole way, with a server and a Runner: several-people-in-one-turn.
const support = await getEmbeddedPostgresTestSupport();
const dbIt = support.supported ? it : it.skip;
let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined, db: Db;
beforeAll(async () => { if (support.supported) { temp = await startEmbeddedPostgresTestDatabase("answered-after-turn-"); db = createDb(temp.connectionString); } }, 120_000);
afterAll(async () => { await db?.$client.end(); await temp?.cleanup(); });

/** A task whose agent works for `opener`. Anna has a sign-in of her own, unless `holders` names others; Ben and Cleo have none. */
async function turn(opener: "anna" | "ben" | keyof typeof LISTED | null, session: string | null = randomUUID(), holders: Array<"anna" | keyof typeof LISTED> = ["anna"]) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const people = { anna: `anna-${companyId}`, ben: `ben-${companyId}`, cleo: `cleo-${companyId}`, ...LISTED };
  type Name = keyof typeof people;
  await db.insert(authUsers).values(Object.values(people).map(id => ({ id, name: id, email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() }))).onConflictDoNothing();
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `T${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {} });
  await db.insert(issues).values({ id: issueId, companyId, title: "Example task", status: "in_progress", assigneeAgentId: agentId });
  await db.insert(personalCredentialHolders).values(holders.map(name => ({ companyId, userId: people[name] })));
  const run = async (id: string, person: Name | null, nativeSessionId: string | null, status = "succeeded") => {
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, status, runtimeMode: "native", nativeSessionId, nativeIssueId: issueId, invocationSource: "automation",
      responsibleUserId: person && people[person], contextSnapshot: { issueId } } as never);
  };
  await run(runId, opener, session, "running");
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  const says = async (person: Name | "agent") => (await db.insert(issueComments).values({ companyId, issueId, body: "Example",
    ...(person === "agent" ? { authorType: "agent", authorAgentId: agentId } : { authorType: "user", authorUserId: people[person] }) }).returning())[0]!.id;
  return { companyId, agentId, issueId, runId, people, run, session, says,
    async waits(person: Name | "agent") {
      const id = await says(person);
      const [held, joins] = [(await messagesAnsweredAfterThisTurn(db, { id: runId, companyId, agentId, nativeSessionId: session }, issueId, [id])).has(id),
        await commentJoinsRunningTurn(db, { companyId, issueId, commentId: id })];
      expect(joins).toBe(!held);
      return held;
    },
    /** A steered message of that person on this run. */
    joined: (person: Name, status: string) => db.insert(runIdentityContexts).values({ companyId, runId, revision: 2, status, cause: "steering", responsibleUserId: people[person],
      messageId: randomUUID(), correlationId: randomUUID() }) };
}

dbIt("lets a message wait when another person of the turn has a sign-in of their own", async () => {
  const anna = await turn("anna"), ben = await turn("ben");
  expect([await anna.waits("ben"), await anna.waits("anna"), await anna.waits("agent")]).toEqual([true, false, false]);
  expect([await ben.waits("cleo"), await ben.waits("ben"), await ben.waits("anna")]).toEqual([false, false, false]);
});

dbIt("counts everyone whose message has joined or can have joined, and nobody whose message was turned away", async () => {
  for (const [status, waits] of [["accepted", true], ["pending", true], ["rejected", false]] as const) {
    const t = await turn("ben");
    await t.joined("anna", status);
    expect(await t.waits("cleo"), status).toBe(waits);
    expect(await t.waits("ben"), status).toBe(waits);
  }
});

dbIt("counts the people of the conversation that the turn goes on with", async () => {
  const same = await turn("ben"), other = await turn("ben"), unknown = await turn("ben", null);
  await same.run(randomUUID(), "anna", same.session);
  await other.run(randomUUID(), "anna", randomUUID());
  await unknown.run(randomUUID(), "anna", randomUUID());
  expect([await same.waits("cleo"), await other.waits("cleo"), await unknown.waits("cleo")]).toEqual([true, false, true]);
  expect(await same.waits("ben"), "the turn is his alone").toBe(false);
});

dbIt("takes a turn that names nobody for a turn of anybody in the company", async () => {
  const t = await turn(null);
  expect([await t.waits("ben"), await t.waits("anna")], "Anna holds the only sign-in").toEqual([true, false]);
});

dbIt("lets people on the server's list write into each other's turns, and nobody else into theirs", async () => {
  const all = ["anna", "drew", "eli", "finn"] as const;
  const drew = await turn("drew", undefined, [...all]), finn = await turn("finn", undefined, [...all]), anna = await turn("anna", undefined, [...all]);
  expect([await drew.waits("eli"), await drew.waits("finn"), await finn.waits("drew"), await finn.waits("agent")]).toEqual([false, false, false, false]);
  expect([await drew.waits("ben"), await drew.waits("anna")], "the writer isn't on the list").toEqual([true, true]);
  expect(await anna.waits("drew"), "the turn's person isn't on the list").toBe(true);
});

dbIt("lets a message of a person on the list wait when somebody else with a sign-in was part of the turn or of its conversation", async () => {
  const both = ["anna", "drew"] as const;
  const joined = await turn("drew", undefined, [...both]), earlier = await turn("drew", undefined, [...both]), harmless = await turn("drew", undefined, [...both]);
  await joined.joined("anna", "accepted");
  await earlier.run(randomUUID(), "anna", earlier.session);
  await harmless.run(randomUUID(), "ben", harmless.session);
  expect([await joined.waits("eli"), await earlier.waits("eli"), await harmless.waits("eli")]).toEqual([true, true, false]);
});

dbIt("asks about everybody in the company where a run names nobody, for a person on the list, too", async () => {
  const only = await turn("drew", undefined, ["drew", "finn"]), withAnna = await turn("drew", undefined, ["anna", "drew", "finn"]);
  for (const t of [only, withAnna]) await t.run(randomUUID(), null, t.session);
  expect([await only.waits("eli"), await withAnna.waits("eli")]).toEqual([false, true]);
  expect(await only.waits("ben")).toBe(true);
});

dbIt("takes the message of a person on the list into the turn in that person's name", async () => {
  const t = await turn("drew", undefined, ["anna", "drew", "eli"]), messageId = await t.says("eli");
  await db.insert(runIdentityContexts).values({ companyId: t.companyId, runId: t.runId, revision: 1, status: "accepted", cause: "initial", responsibleUserId: t.people.drew,
    messageId: randomUUID(), correlationId: randomUUID() });
  await expect(reserveSteeredIdentity(db, { companyId: t.companyId, issueId: t.issueId, runId: t.runId, messageId })).resolves.toBeDefined();
  await expect(reserveSteeredIdentity(db, { companyId: t.companyId, issueId: t.issueId, runId: t.runId, messageId: await t.says("ben") }))
    .rejects.toMatchObject({ details: { code: "queued_comment_answered_after_turn" } });
});

dbIt("keeps no place in the turn for a message that waits", async () => {
  const t = await turn("anna"), reserve = async (person: "anna" | "ben") => reserveSteeredIdentity(db, { companyId: t.companyId, issueId: t.issueId, runId: t.runId, messageId: await t.says(person) });
  await expect(reserve("ben")).rejects.toMatchObject({ status: 409, details: { code: "queued_comment_answered_after_turn" } });
  await expect(reserve("anna")).resolves.toBeDefined();
  // One that the turn has already: the receipt is asked for again.
  const messageId = await t.says("ben");
  await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [messageId]: { status: "acknowledged" } } } }).where(eq(heartbeatRuns.id, t.runId));
  await expect(reserveSteeredIdentity(db, { companyId: t.companyId, issueId: t.issueId, runId: t.runId, messageId })).resolves.toBeDefined();
});

dbIt("settles a message that the agent has, also when its person would wait by now", async () => {
  const t = await turn("anna"), messageId = await t.says("ben");
  // The Runner's receipt is saved; the queue has not been told. The run began without an identity of its own.
  await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: t.runId, agentId: t.agentId, seq: 1, eventType: "item.completed", sourceInstanceId: "runner", sourceEventId: randomUUID(),
    sourceSeq: 1, payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:steer:${messageId}`, payload: { kind: "steering_acknowledgement" } } } });
  await expect(reserveSteeredIdentity(db, { companyId: t.companyId, issueId: t.issueId, runId: t.runId, messageId })).resolves.toBeDefined();
});

dbIt("lets a comment wait when the task has no turn to join", async () => {
  const t = await turn("ben"), commentId = await t.says("cleo");
  await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, t.issueId));
  expect(await commentJoinsRunningTurn(db, { companyId: t.companyId, issueId: t.issueId, commentId })).toBe(false);
});

it("sends no comment that waits into the turn of an active goal", async () => {
  const queueCommand = vi.fn(() => ({ runId: "run", completion: Promise.resolve() }));
  const steer = (joins: boolean) => createAutomaticGoalCommentSteering({ readGoal: async () => ({ goal: { status: "active" }, workingNow: true }), queueCommand,
    reportCommandFailure: () => undefined, joinsTurn: async () => joins })({ id: "task", companyId: "company", assigneeAgentId: "agent", externalConversationState: null } as never,
    { actorType: "user", actorId: "ben" }, { id: "comment", body: "Example" });
  expect(await steer(false)).toBe(false);
  expect(queueCommand).not.toHaveBeenCalled();
  expect(await steer(true)).toBe(true);
});
