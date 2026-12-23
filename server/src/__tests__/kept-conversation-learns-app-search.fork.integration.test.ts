// Fork integration test (real Postgres and the real heartbeat; see helpers/settings-change-conversation.fork.ts for the provider).
// A conversation from before live app discovery knows its apps' tools by names that are no longer listed. Kept across the change, it is
// told once how it finds them now: also when it crossed several releases ago, and never when it began with live discovery.
import { randomUUID } from "node:crypto";
import { inspect } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issues, toolCatalogEntries, toolProfileEntries, toolProfiles } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { issueService } from "../services/issues.js";
import { LIVE_APP_CONTRACT } from "../services/native-runtime/app-tool-contract.js";
import { SEARCH_TOOL } from "../services/native-runtime/assigned-mcp-tools.js";
import { nativeToolContractFingerprintForTarget } from "../services/native-runtime/native-session-resume.js";
import { resolveNativeRuntimeMcpSnapshot } from "../services/native-runtime/runtime-context.js";
import { toolAccessService } from "../services/tool-access.js";
import { canonicalNativeRuntimeContextDigest, type NativeRuntimeContextSnapshot } from "../vendor/paperclip-runner/index.js";
import { settingsChangeFixture, support, toldAbout, type Ran, type Seeded } from "./helpers/settings-change-conversation.fork.js";

// The real one, which one case lets fail once.
vi.mock("../services/native-runtime/runtime-context.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/native-runtime/runtime-context.js")>();
  return { ...actual, resolveNativeRuntimeMcpSnapshot: vi.fn(actual.resolveNativeRuntimeMcpSnapshot) };
});

describe.skipIf(!support.supported)("a kept conversation is told that its apps' tools are found by search now (fork)", () => {
  const { seed, expectStarted, expectSameConversation } = settingsChangeFixture();
  // As a server runs unless it is switched on; the suites switch it on. With it a conversation from before isn't kept at all.
  beforeAll(() => { vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "false"); });
  afterAll(() => { vi.unstubAllEnvs(); });

  /** What the provider got in this turn, its own task text and events together. */
  const toldOfSearch = (ran: Ran) => ran.turn!.message.split(SEARCH_TOOL).length - 1;

  /** The run as a release from before the notice saved it: nothing says whether its conversation was told. */
  const withoutMark = (t: Seeded, ran: Ran) => t.db.update(heartbeatRuns).set({
    runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'nativeAppSearchKnownFrom'` }).where(eq(heartbeatRuns.id, ran.row.id));

  /** The run as a release from before live discovery saved it: the agent's assigned tools, each by its name. */
  async function asListedTools(t: Seeded, ran: Ran) {
    const [run] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ran.row.id));
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    const profile = structuredClone(run!.runnerProfileJson) as Record<string, unknown> & { nativeExecutionInput: { runtimeContext: NativeRuntimeContextSnapshot } };
    // As the server wrote it: the digest goes over the fields in their written order, which the database doesn't keep.
    const context = structuredClone((ran.turn!.program.launch as unknown as { runtimeContext: NativeRuntimeContextSnapshot }).runtimeContext);
    expect(context.mcp.assignmentSetId).toBe(LIVE_APP_CONTRACT);
    context.mcp = await resolveNativeRuntimeMcpSnapshot({ db: t.db, agent: agent!, runId: run!.id });
    context.aggregateDigest = canonicalNativeRuntimeContextDigest(context);
    profile.nativeExecutionInput.runtimeContext = context;
    profile.nativeToolContractFingerprint = nativeToolContractFingerprintForTarget("local", "pi_rpc", { codeModeEnabled: false, liveApps: false });
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: profile }).where(eq(heartbeatRuns.id, run!.id));
    await withoutMark(t, ran);
  }

  /** A conversation whose first turn ran before live discovery, with a connected app unless it says otherwise. */
  async function fromBefore(options: { app?: boolean } = {}) {
    const t = await seed();
    t.gate.accepts = true;
    const app = options.app === false ? null : await t.connectApp("Quiet app", null);
    const first = await t.run();
    expectStarted(first, t.first);
    await asListedTools(t, first);
    return { t, first, app };
  }
  const accepted = async (t: Seeded, ran: Ran) => (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, ran.row.id)))
    .some(event => event.eventType === "turn.accepted");

  it("tells it in the first turn after the change, and only there", async () => {
    const { t, first } = await fromBefore();
    const second = await t.run();
    expectSameConversation(first, second, t.first);
    expect(toldOfSearch(second)).toBe(1);
    // The setting's own line isn't there: nothing the person set has changed.
    expect(toldAbout(second)).toBeNull();
    const third = await t.run();
    expectSameConversation(second, third, t.first);
    expect(toldOfSearch(third)).toBe(0);
    const fourth = await t.run();
    expectSameConversation(third, fourth, t.first);
    expect(toldOfSearch(fourth)).toBe(0);
  }, 120_000);

  it("tells a conversation that crossed releases ago and was never told", async () => {
    const { t, first } = await fromBefore();
    let previous = first;
    // More turns than the server opens to look back: it must look at the oldest.
    for (let turn = 0; turn < 5; turn++) {
      const ran = await t.run();
      expectSameConversation(previous, ran, t.first);
      await withoutMark(t, ran);
      previous = ran;
    }
    const next = await t.run();
    expectSameConversation(previous, next, t.first);
    expect(toldOfSearch(next)).toBe(1);
    const after = await t.run();
    expectSameConversation(next, after, t.first);
    expect(toldOfSearch(after)).toBe(0);
  }, 120_000);

  it.each([false, true])("says nothing to a conversation that began with live discovery (begun before the notice existed: %s)", async old => {
    const t = await seed();
    t.gate.accepts = true;
    await t.connectApp("Quiet app", null);
    let previous = await t.run();
    expectStarted(previous, t.first);
    if (old) await withoutMark(t, previous);
    for (let turn = 0; turn < 2; turn++) {
      const ran = await t.run();
      expectSameConversation(previous, ran, t.first);
      expect(toldOfSearch(ran)).toBe(0);
      previous = ran;
    }
  }, 120_000);

  it("says nothing to a conversation without a connected app, and tells it when it gets the first one", async () => {
    const { t, first } = await fromBefore({ app: false });
    const second = await t.run();
    expectSameConversation(first, second, t.first);
    expect(toldOfSearch(second)).toBe(0);
    await t.connectApp("Quiet app", null);
    const third = await t.run();
    expectSameConversation(second, third, t.first);
    expect(toldOfSearch(third)).toBe(1);
    const fourth = await t.run();
    expectSameConversation(third, fourth, t.first);
    expect(toldOfSearch(fourth)).toBe(0);
  }, 120_000);

  it("says nothing while the only action of its connection is excluded, and tells it when it no longer is", async () => {
    const { t, first, app } = await fromBefore();
    const [action] = await t.db.select().from(toolCatalogEntries).where(eq(toolCatalogEntries.connectionId, app!.connection.id));
    const profiles = await t.db.select().from(toolProfiles).where(eq(toolProfiles.companyId, t.companyId));
    await t.db.insert(toolProfileEntries).values(profiles.flatMap(profile => [
      { companyId: t.companyId, profileId: profile.id, selectorType: "catalog_entry" as const, effect: "exclude" as const, catalogEntryId: action!.id }]));
    const second = await t.run();
    expectSameConversation(first, second, t.first);
    expect(toldOfSearch(second)).toBe(0);
    await t.db.delete(toolProfileEntries).where(and(eq(toolProfileEntries.companyId, t.companyId), eq(toolProfileEntries.effect, "exclude")));
    const third = await t.run();
    expectSameConversation(second, third, t.first);
    expect(toldOfSearch(third)).toBe(1);
  }, 120_000);

  it("says nothing while one app has no allowed action and the other is off, and tells it when that one is on again", async () => {
    const { t, first, app } = await fromBefore();
    const other = await t.connectApp("Other app", null);
    const access = toolAccessService(t.db);
    const [action] = await t.db.select().from(toolCatalogEntries).where(eq(toolCatalogEntries.connectionId, app!.connection.id));
    const profiles = await t.db.select().from(toolProfiles).where(eq(toolProfiles.companyId, t.companyId));
    await t.db.insert(toolProfileEntries).values(profiles.map(profile => (
      { companyId: t.companyId, profileId: profile.id, selectorType: "catalog_entry" as const, effect: "exclude" as const, catalogEntryId: action!.id })));
    await access.updateConnection(other.connection.id, { enabled: false });
    // Each app alone looks usable by half: the first is connected, and the other's action is allowed.
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    expect((await resolveNativeRuntimeMcpSnapshot({ db: t.db, agent: agent!, runId: first.row.id })).bindingId).toBeTruthy();
    expect((await access.getEffectiveToolAssignmentsForAgent(t.companyId, t.agentId)).allowedTools.map(tool => tool.connectionId)).toEqual([other.connection.id]);
    const second = await t.run();
    expectSameConversation(first, second, t.first);
    expect(toldOfSearch(second)).toBe(0);
    await access.updateConnection(other.connection.id, { enabled: true });
    const third = await t.run();
    expectSameConversation(second, third, t.first);
    expect(toldOfSearch(third)).toBe(1);
    const fourth = await t.run();
    expectSameConversation(third, fourth, t.first);
    expect(toldOfSearch(fourth)).toBe(0);
  }, 120_000);

  it("runs that ended before they had saved anything do not hide how the conversation began", async () => {
    const { t, first } = await fromBefore();
    await t.db.insert(heartbeatRuns).values(Array.from({ length: 6 }, (_, i) => ({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId,
      nativeSessionId: first.row.nativeSessionId, status: "failed", createdAt: new Date(first.row.createdAt.getTime() - 60_000 * (i + 1)),
      finishedAt: first.row.createdAt, contextSnapshot: { issueId: t.issueId } })));
    const [latest] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, t.issueId)).orderBy(sql`${heartbeatRuns.createdAt} desc`).limit(1);
    expect(latest!.id).toBe(first.row.id);
    const before = t.turns.length;
    await t.run();
    expect(t.turns.length).toBe(before + 1);
    expect(t.turns.at(-1)!.message.split(SEARCH_TOOL).length - 1).toBe(1);
  }, 120_000);

  it("a look that fails neither stops the run nor counts: the next turn tells it", async () => {
    const { t, first } = await fromBefore();
    // What a database or a provider says about a failure can hold a secret. The log gets its class and code, nothing it says.
    const secret = `key-${randomUUID()}`;
    const failure = Object.assign(new TypeError(`Failed query: ${secret}`, { cause: Object.assign(new Error(secret), { code: "57014", detail: secret }) }), { params: [secret] });
    vi.mocked(resolveNativeRuntimeMcpSnapshot).mockRejectedValueOnce(failure);
    const warn = vi.spyOn(logger, "warn");
    const second = await t.run();
    const logged = warn.mock.calls.filter(call => String(call[1]).startsWith("could not check whether the conversation knows"));
    const written = inspect(warn.mock.calls, { depth: 12, showHidden: true });
    warn.mockRestore();
    expect(written.includes(secret), "the log holds the secret").toBe(false);
    expect(logged.map(([fields]) => fields)).toEqual([{ runId: second.row.id, errorClass: "TypeError", errorCode: "57014" }]);
    expectSameConversation(first, second, t.first);
    expect(toldOfSearch(second)).toBe(0);
    const third = await t.run();
    expectSameConversation(second, third, t.first);
    expect(toldOfSearch(third)).toBe(1);
  }, 120_000);

  it("says nothing while all its connections are gone, and tells it when there is one again", async () => {
    const { t, first, app } = await fromBefore();
    await app!.disconnect();
    const second = await t.run();
    expectSameConversation(first, second, t.first);
    expect(toldOfSearch(second)).toBe(0);
    await t.connectApp("Another app", null);
    const third = await t.run();
    expectSameConversation(second, third, t.first);
    expect(toldOfSearch(third)).toBe(1);
    const fourth = await t.run();
    expectSameConversation(third, fourth, t.first);
    expect(toldOfSearch(fourth)).toBe(0);
  }, 120_000);

  it.each([
    ["before the provider took the turn", false, 1],
    ["after the provider took the turn", true, 0],
  ] as const)("the run that tells it is cut off %s", async (_when, accepts, again) => {
    const { t, first } = await fromBefore();
    t.gate.accepts = accepts;
    t.gate.duringTurn = async () => {
      t.gate.duringTurn = undefined;
      await t.heartbeat.cancelRun((await t.runs()).at(-1)!.id, "Stopped by a person");
    };
    const cut = await t.run();
    expect(cut.row).toMatchObject({ status: "cancelled", nativeSessionId: first.row.nativeSessionId });
    expect(toldOfSearch(cut)).toBe(1);
    expect(await accepted(t, cut)).toBe(accepts);
    t.gate.accepts = true;
    const next = await t.run();
    expectSameConversation(first, next, t.first);
    expect(toldOfSearch(next)).toBe(again);
    const after = await t.run();
    expectSameConversation(next, after, t.first);
    expect(toldOfSearch(after)).toBe(0);
  }, 120_000);

  it("a message's short turn carries it beside a changed setting, without the messages already answered", async () => {
    const t = await seed();
    t.gate.accepts = true;
    await t.connectApp("Quiet app", null);
    const first = (await t.message("Count the green boxes."))!;
    expectStarted(first, t.first);
    await asListedTools(t, first);
    const value = await t.rotate();
    const second = (await t.message("Now the red ones."))!;
    expectSameConversation(first, second, value);
    expect(toldOfSearch(second)).toBe(1);
    expect(toldAbout(second)).toMatch(/^environment variable given a new value: "DEPLOY_TOKEN"/);
    expect(second.turn!.message).toContain("Now the red ones.");
    expect(second.turn!.message).not.toContain("Count the green boxes.");
    const third = (await t.message("And the blue ones."))!;
    expectSameConversation(second, third, value);
    expect(toldOfSearch(third)).toBe(0);
  }, 120_000);

  it("a chat is told too, and the new conversation that /new begins is not", async () => {
    const t = await seed();
    t.gate.accepts = true;
    await t.db.update(issues).set({ projectId: null, conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    await t.connectApp("Quiet app", null);
    const say = async (text: string) => {
      const comment = await issueService(t.db).addComment(t.issueId, text, { userId: t.owner }, { clientRequestId: randomUUID(), authorType: "user" });
      return t.run({ wakeCommentId: comment.id, commentId: comment.id, wakeReason: "issue_commented" });
    };
    const first = await say("What is on today?");
    expectStarted(first, t.first);
    await asListedTools(t, first);
    const second = await say("And tomorrow?");
    expectSameConversation(first, second, t.first);
    expect(toldOfSearch(second)).toBe(1);
    const third = await say("And the day after?");
    expectSameConversation(second, third, t.first);
    expect(toldOfSearch(third)).toBe(0);
    await say("/new");
    const other = await say("Something else.");
    expect(other.row.nativeSessionId).not.toBe(third.row.nativeSessionId);
    expect(toldOfSearch(other)).toBe(0);
  }, 120_000);

  it("a Compact now turn, which sends no text, neither tells it nor counts as told", async () => {
    const { t, first } = await fromBefore();
    // This fixture's provider can't compact: only what the server prepared for the run and saved with it is looked at.
    const { row } = await t.run({ contextCompactionRequestId: randomUUID() });
    expect(row.nativeSessionId).toBe(first.row.nativeSessionId);
    expect(row.runnerProfileJson?.nativeExecutionInput).toBeTruthy();
    expect(JSON.stringify(row.runnerProfileJson!.nativeExecutionInput)).not.toContain(SEARCH_TOOL);
    expect(row.runnerProfileJson!.nativeAppSearchKnownFrom).toBeNull();
  }, 120_000);
});
