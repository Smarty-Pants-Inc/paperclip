import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { toolAccessService } from "../services/tool-access.js";
import { createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { activityLog, createDb, toolInvocations, toolPolicies } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { notesServer, notesTask, sdkNotesServer, type Answer } from "./helpers/repeatable-writes-fixture.js";

const support = await getEmbeddedPostgresTestSupport();
const NOT_SENT = /^error: .*already failed in this run and was NOT sent again, because it may have gone through\..*changed arguments/;
const RUNNING = /^error: .*already sent in this run and has no result yet.*NOT sent again/;

/**
 * An agent's save fails, and it asks for exactly the same one again in the same run. It asks as a runner's agent does, through the
 * tool authority; the gateway, its HTTP client, PostgreSQL and the app on loopback are real.
 */
describe.skipIf(!support.supported)("the same save again in the same run", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let notes!: Awaited<ReturnType<typeof notesServer>>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-repeatable-writes-same-run-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterEach(async () => { await notes?.close(); });
  beforeAll(() => { vi.stubEnv("PAPERCLIP_API_URL", "http://127.0.0.1"); });
  afterAll(async () => { vi.unstubAllEnvs(); await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  async function task(marked: boolean | "by nobody", risk: "write" | "destructive" = "write", withSignIn = false) {
    notes = await notesServer();
    const fixture = await notesTask(db, notes, marked ? { stored: true, byPerson: marked === true } : null, risk, withSignIn);
    const run = await fixture.run();
    /** The first request for `text`, which ends as `answer` says. */
    const failed = async (text: string, answer: Answer, callId: string) => {
      notes.answers(answer);
      const heard = await run.asks(text, callId);
      expect(heard).toMatch(/^error: /);
      notes.answers("ok");
      if (answer === "401 opening") {
        expect(heard).toContain("before it was sent");
        // An authorization failure hides the connection until a successful live health check.
        const { connection } = await toolAccessService(db).checkHealth(fixture.connectionId);
        expect(connection.healthStatus).toBe("ok");
      }
    };
    return { ...fixture, run, failed };
  }

  it.each([[true, "each arrives once, with the app's answer"], [false, "each is refused in words"], ["by nobody", "each is refused in words"]] as const)(
    "the app goes down under five saves and starts again; marked %s: %s", async (marked, _what) => {
      const { run } = await task(marked), five = ["one", "two", "three", "four", "five"];
      expect(await run.asks("before")).toContain("kept: before");
      notes.answers("dies");
      for (const heard of await Promise.all(five.map(text => run.asks(text)))) expect(heard).toMatch(/^error: .*Remote MCP tool call failed/);
      expect(notes.saved).toEqual(["before"]);
      await notes.restart();
      const heard = await Promise.all(five.map(text => run.asks(text)));
      if (marked === true) {
        five.forEach((text, index) => expect(heard[index]).toContain(`kept: ${text}`));
        expect([...notes.saved].sort()).toEqual(["before", ...five].sort());
      } else {
        for (const answer of heard) expect(answer).toMatch(NOT_SENT);
        expect(notes.saved).toEqual(["before"]);
      }
    });

  it.each([400, 404, 429, 500, "cut"] as const)("goes out again after the app answered %s, as often as the agent asks", async answer => {
    const { run, failed } = await task(true);
    await failed("a note", answer, "first");
    await failed("a note", answer, "second");
    expect(notes.arrived).toHaveLength(2);
    expect(await run.asks("a note", "third")).toContain("kept: a note");
    expect(await run.asks("a note", "fourth"), "it has gone through: the agent reads the saved answer").toContain("kept: a note");
    expect(notes.arrived).toHaveLength(3);
  });

  for (const marked of [false, true]) {
    it.each([401, "session error", 404, 500] as const)(`redelivery after saving then answering %s; marked ${marked}`, async answer => {
      const { run, refreshes } = await task(marked, "write", answer === 401);
      const client = await run.mcpClient();
      try {
        notes.answers(answer);
        const first = await client.asks("a note", 7);
        expect(first).toContain("error");
        if (answer === 401) expect(refreshes()).toBe(1);
        notes.answers("ok");
        const repeated = await client.asks("a note", 7);
        expect(notes.saved).toEqual(["a note"]);
        expect(repeated).toContain("failed_call_not_repeated");
        if (answer === 401) expect(first).toContain(marked
          ? "Look whether it went through. If it did not, send it again."
          : "Look whether it went through. If it did not, send it with changed arguments.");
        expect(await client.asks("a note", 8)).toContain(marked ? "kept: a note" : "failed_call_not_repeated");
        expect(notes.saved).toHaveLength(marked ? 2 : 1);
      } finally { client.close(); }
    });

    it(`redelivery through the runner after refresh and a gateway restart; marked ${marked}`, async () => {
      const { run, failed, restart, refreshes } = await task(marked, "write", true);
      await failed("a note", 401, "first");
      expect(refreshes()).toBe(1);
      await restart();
      expect(notes.saved).toHaveLength(1);
      const heard = await run.asks("a note", "first");
      expect(notes.saved).toEqual(["a note"]);
      expect(heard).toMatch(NOT_SENT);
    });

    it.each([1, 2])(`after a 401 opening the session only one of %i repeats saves; marked ${marked}`, async count => {
      const { run, failed } = await task(marked);
      await failed("a note", "401 opening", "first");
      expect(notes.arrived).toHaveLength(0);
      const heard = await Promise.all(Array.from({ length: count }, () => run.asks("a note")));
      expect(heard.some(answer => answer.includes("kept: a note"))).toBe(true);
      expect(notes.saved).toEqual(["a note"]);
    });

    it.each([1, 2])(`after the SDK ends the session only one of %i repeats saves; marked ${marked}`, async count => {
      const sdk = await sdkNotesServer();
      try {
        const fixture = await notesTask(db, sdk, marked ? { stored: true, byPerson: true } : null);
        const run = await fixture.run();
        expect(await run.asks("before")).toContain("saved 1");
        await sdk.endSession();
        expect(await run.asks("a note")).toContain("session expired");
        expect(sdk.saves()).toBe(1);
        const heard = await Promise.all(Array.from({ length: count }, () => run.asks("a note")));
        expect(heard.some(answer => answer.includes("saved 2"))).toBe(true);
        expect(sdk.saves()).toBe(2);
      } finally { await sdk.close(); }
    });
  }

  it("stops at ten even if the app answers 401 after every save", async () => {
    const { run, refreshes } = await task(true, "write", true);
    notes.answers(401);
    for (let i = 0; i < 11; ++i) expect(await run.asks("a note")).toMatch(/^error: /);
    expect(notes.saved).toHaveLength(10);
    expect(refreshes()).toBe(10);
  });

  it("checks the request even when the marked call never reached the app", async () => {
    const { run, failed } = await task(true);
    await failed("a note", "401 opening", "first");
    expect(await run.asks("a note", "first")).toMatch(NOT_SENT);
    expect(notes.arrived).toHaveLength(0);
  });

  it("counts even unsuccessful attempts to open a session towards the marked limit", async () => {
    const { run, failed } = await task(true);
    for (let i = 1; i <= 10; ++i) await failed("another", "401 opening", String(i));
    expect(await run.asks("another", "11")).toMatch(NOT_SENT);
    expect(notes.arrived).toHaveLength(0);
  });

  it("goes out again after a time-out", async () => {
    const { run } = await task(true);
    notes.answers("silence");
    await expect(run.call("a note", { timeoutMs: 400, requestId: "first" })).rejects.toMatchObject({ status: 504 });
    notes.answers("ok");
    await expect(run.call("a note", { requestId: "second" })).resolves.toMatchObject({ status: "completed" });
    expect(notes.arrived).toHaveLength(2);
  });

  it("goes out ten times at most", async () => {
    const { run, failed } = await task(true);
    for (let request = 1; request <= 10; request += 1) await failed("a note", 500, `request ${request}`);
    for (const callId of ["request 11", "request 12", "request 1"]) expect(await run.asks("a note", callId)).toMatch(NOT_SENT);
    expect(notes.arrived).toHaveLength(10);
    expect(await run.asks("a note, changed")).toContain("kept: a note, changed");
  });

  it.each([true, false])("trusts no 404 that an earlier release saved as an ended session; marked %s", async marked => {
    const { run, failed } = await task(marked);
    await failed("a note", 404, "first");
    expect(notes.saved, "the app has saved it and answered with a 404 of its own").toEqual(["a note"]);
    // What that release wrote for every 404 in a session, and it kept no request.
    await db.update(toolInvocations).set({ errorCode: "mcp_remote_status", errorMessage: "Remote MCP session expired. Retry the action explicitly to start a new session.",
      policyExplanation: sql`${toolInvocations.policyExplanation} - 'agentRequests'` }).where(eq(toolInvocations.runId, run.id));
    for (const callId of ["first", "second"]) expect(await run.asks("a note", callId)).toMatch(NOT_SENT);
    expect(notes.saved).toEqual(["a note"]);
  });

  it("masks in the earlier error what the run has been handed since", async () => {
    const { run, failed, companyId } = await task(false);
    await failed("a note", 500, "first");
    await db.update(toolInvocations).set({ errorMessage: "The app said: made-up-value-4711 is wrong." }).where(eq(toolInvocations.runId, run.id));
    expect(await run.asks("a note")).toContain("made-up-value-4711");
    await createRunSecretRedactionRegistry(db).register(companyId, run.id, "made-up-value-4711");
    const heard = await run.asks("a note");
    expect(heard).toMatch(NOT_SENT);
    expect(heard).not.toContain("made-up-value-4711");
  });

  it("sends one request once, however often it is delivered, also to a server that has started again", async () => {
    const { run, failed, restart } = await task(true);
    await failed("a note", "cut", "first");
    expect(await run.asks("a note", "first")).toMatch(NOT_SENT);
    await restart();
    expect(await run.asks("a note", "first")).toMatch(NOT_SENT);
    expect(notes.arrived, "one request").toHaveLength(1);
    await failed("a note", "cut", "second");
    await restart();
    for (const callId of ["second", "first", "second"]) expect(await run.asks("a note", callId)).toMatch(NOT_SENT);
    expect(notes.arrived, "two requests").toHaveLength(2);
    expect(await run.asks("a note", "third")).toContain("kept: a note");
    await restart();
    for (const callId of ["third", "second", "first"]) expect(await run.asks("a note", callId)).toContain("kept: a note");
    expect(notes.arrived, "three requests").toHaveLength(3);
  });

  it.each([true, false])("tells a client's requests apart by their id at the gateway's own MCP address; marked %s", async marked => {
    const { run } = await task(marked), client = await run.mcpClient();
    try {
      notes.answers(500);
      expect(await client.asks("a note", 7)).toContain("error");
      notes.answers("ok");
      expect(await client.asks("a note", 7), "delivered again").toContain("failed_call_not_repeated");
      expect(notes.arrived).toHaveLength(1);
      expect(await client.asks("a note", 8)).toContain(marked ? "kept: a note" : "failed_call_not_repeated");
      expect(notes.arrived).toHaveLength(marked ? 2 : 1);
    } finally { client.close(); }
  });

  it("doesn't send again what a client asks for without an id: that may be the same request", async () => {
    const { run } = await task(true), refused = { status: 409, reasonCode: "failed_call_not_repeated" };
    notes.answers(500);
    await expect(run.call("a note")).rejects.toMatchObject({ status: 502 });
    await expect(run.call("another note", { requestId: "first" })).rejects.toMatchObject({ status: 502 });
    notes.answers("ok");
    await expect(run.call("a note", { requestId: "second" }), "nobody knows which request sent it first").rejects.toMatchObject(refused);
    for (const text of ["a note", "another note"]) await expect(run.call(text)).rejects.toMatchObject(refused);
    expect(notes.arrived).toEqual(["a note", "another note"]);
  });

  it.each([["two requests", ["second", "third"]], ["one request, delivered twice", ["second", "second"]]] as const)("sends one of %s at the same moment", async (_what, ids) => {
    const { run, failed } = await task(true);
    await failed("a note", 500, "first");
    notes.answers("slow");
    const heard = await Promise.all(ids.map(callId => run.asks("a note", callId)));
    expect(notes.arrived).toHaveLength(2);
    expect(heard.filter(answer => answer.includes("kept: a note"))).toHaveLength(1);
    expect(heard.filter(answer => RUNNING.test(answer) || NOT_SENT.test(answer))).toHaveLength(1);
  });

  it("doesn't send again a call that is still running, nor one that our server's stop has cut off", async () => {
    const { run, restart } = await task(true);
    notes.answers("slow");
    const first = run.asks("a note", "first");
    await expect.poll(() => notes.arrived.length, { timeout: 20_000 }).toBe(1);
    expect(await run.asks("a note", "second")).toMatch(RUNNING);
    expect(await first).toContain("kept: a note");
    await db.update(toolInvocations).set({ status: "executing", resultSummary: null, completedAt: null }).where(eq(toolInvocations.runId, run.id));
    await restart();
    expect(await run.asks("a note", "third")).toMatch(RUNNING);
    expect(notes.arrived).toHaveLength(1);
  });

  it.each(["provider_task_pending", "provider_input_required"])("doesn't start work anew that the app has taken on and not finished (%s)", async errorCode => {
    const { run, failed } = await task(true);
    await failed("a note", 500, "first");
    // As the gateway leaves a call whose task at the app is still open, here with nothing left to collect it by.
    await db.update(toolInvocations).set({ errorCode }).where(eq(toolInvocations.runId, run.id));
    expect(await run.asks("a note", "second")).toMatch(NOT_SENT);
    expect(notes.arrived).toHaveLength(1);
  });

  it("holds the same deletion back, and lets another one through", async () => {
    const { run, failed } = await task(true, "destructive");
    await failed("a note", "cut", "first");
    expect(await run.asks("a note", "second")).toMatch(NOT_SENT);
    expect(await run.asks("another note")).toContain("kept: another note");
    expect(notes.arrived).toEqual(["a note", "another note"]);
  });

  it("counts from the moment in which a person sets the mark, and until it is taken away", async () => {
    const { run, failed, personMarks, companyId, connectionId } = await task("by nobody");
    await failed("a note", 500, "first");
    expect(await run.asks("a note")).toMatch(NOT_SENT);
    const line = { companyId, entityType: "tool_connection", entityId: connectionId };
    await db.insert(activityLog).values({ ...line, actorType: "plugin", actorId: "a-plugin", action: "tool_connection.repeatable_writes_set" });
    expect(await run.asks("a note"), "a plugin's line is no person's word").toMatch(NOT_SENT);
    await personMarks();
    await failed("a note", 500, "third");
    expect(notes.arrived).toHaveLength(2);
    await db.insert(activityLog).values({ ...line, actorType: "user", actorId: "a-person", action: "tool_connection.repeatable_writes_removed" });
    expect(await run.asks("a note")).toMatch(NOT_SENT);
    expect(notes.arrived).toHaveLength(2);
  });

  it("asks today's rules first: a save that is forbidden by now stays here, one that was forbidden and is allowed goes out", async () => {
    const { run, failed, companyId } = await task(true);
    await failed("a note", 500, "first");
    const [rule] = await db.insert(toolPolicies).values({ companyId, name: "No saving", policyType: "block", selectors: { riskLevel: "write" } }).returning();
    for (const text of ["a note", "another note"]) expect(await run.asks(text)).toMatch(/^error: .*blocked by policy/);
    expect(notes.arrived).toEqual(["a note"]);
    await db.delete(toolPolicies).where(eq(toolPolicies.id, rule!.id));
    for (const text of ["a note", "another note"]) expect(await run.asks(text)).toContain(`kept: ${text}`);
    expect(notes.arrived).toEqual(["a note", "a note", "another note"]);
  });
});
