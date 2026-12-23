// Fork: a save made under one model opens the conversation in a new box after the model changed, as the old box does.
// Real queue, server process, PostgreSQL, executor and Runner. The sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, sandboxConversation } from "../../__tests__/helpers/sandbox-conversation.fork.js";
import { parseNativeExecutionInput, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { durableNativeHarnessStorage, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { verifyNativeHarnessBackupStreamed } from "./native-session-executor.js";

describeEmbeddedPostgres("a saved conversation after the model changed", () => {
  let t: Awaited<ReturnType<typeof sandboxConversation>>, controller: Awaited<ReturnType<typeof t.startController>>;
  const RULE = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE", ruleBefore = process.env[RULE];
  afterEach(async () => {
    if (ruleBefore === undefined) delete process.env[RULE]; else process.env[RULE] = ruleBefore;
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const succeeded = { status: "succeeded", errorCode: null }, saved = { closed: 1, busy: 0, failed: 0 };
  const SECOND = { model: "example/second" };
  const settings = (patch: Record<string, unknown>) => t.db.update(agents)
    .set({ adapterConfig: sql`${agents.adapterConfig} || ${JSON.stringify(patch)}::jsonb` }).where(eq(agents.companyId, t.companyId));
  const runs = () => t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.nativeIssueId, t.issueId)))
    .orderBy(asc(heartbeatRuns.createdAt));
  const turnedAway = () => t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.eventType, "runner.harness_backup.incompatible")));

  /** Every run with its model and its session, and what the model saw. */
  async function conversation() {
    const lines = (await runs()).map(run => {
      const provider = (run.runnerProfileJson as { nativeExecutionInput?: { provider?: Record<string, unknown> } } | null)?.nativeExecutionInput?.provider;
      return `RUN ${run.status} ${provider?.model} ${provider?.piRpcThinkingLevel} session=${run.nativeSessionId?.slice(0, 8)} ${run.error ?? ""}`;
    });
    return [...lines, `OPENS ${JSON.stringify(await t.opens())}`, `TURNS ${JSON.stringify(await t.turns())}`].join("\n");
  }
  async function secondPerson() {
    const id = randomUUID();
    await t.db.insert(authUsers).values({ id, name: "Second", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    return id;
  }
  /** Two finished turns, saved. */
  async function twoTurns() {
    t = await sandboxConversation(fixture);
    await settings({ env: { ANTHROPIC_API_KEY: "first" } });
    controller = await t.startController();
    expect(await controller.wake()).toMatchObject(succeeded);
    expect(await controller.say("Check April.")).toMatchObject(succeeded);
    expect(await controller.pause()).toMatchObject(saved);
  }
  /** The next two messages, and which of the turns before each of them the model knew. */
  async function nextTurns(by?: string) {
    const next = await controller.say("Check May.", by), after = await controller.say("Check June.", by);
    const seen = await conversation();
    process.stdout.write(`${seen}\n`);
    expect(next, seen).toMatchObject(succeeded);
    expect(after, seen).toMatchObject(succeeded);
    const turns = await t.turns();
    expect(new Set(turns.slice(2).map(turn => turn.thread)).size, seen).toBe(1);
    return { known: turns.map(turn => turn.before), sameThread: turns[2]!.thread === turns[0]!.thread };
  }
  const GOES_ON = { known: [0, 1, 2, 3], sameThread: true }, BEGINS_ANEW = { known: [0, 1, 0, 1], sameThread: false };

  boxIt.each([
    ["another model", () => settings(SECOND)],
    ["another model and thinking level", () => settings({ ...SECOND, piRpcThinkingLevel: "high" })],
    ["another model for this task alone", () => t.db.update(issues).set({ assigneeAdapterOverrides: { adapterConfig: SECOND } }).where(eq(issues.id, t.issueId))],
  ] as const)("goes on from the save in a new box: %s", async (_what, change) => {
    await twoTurns();
    await change();
    await t.loseBox();
    expect(await nextTurns()).toEqual(GOES_ON);
    expect(await turnedAway()).toEqual([]);
  }, 240_000);

  boxIt("takes the newest save when the model went to another one and back", async () => {
    await twoTurns();
    await settings(SECOND);
    expect(await controller.say("Check May.")).toMatchObject(succeeded);
    expect(await controller.pause()).toMatchObject(saved);
    await settings({ model: "example/first" });
    await t.loseBox();
    expect(await controller.say("Check June.")).toMatchObject(succeeded);
    expect((await t.turns()).map(turn => turn.before), await conversation()).toEqual([0, 1, 2, 3]);
    expect(await turnedAway()).toEqual([]);
  }, 240_000);

  boxIt.each([
    ["another person", async () => { await settings(SECOND); return secondPerson(); }],
    ["another AI account", async () => { await settings({ ...SECOND, env: { ANTHROPIC_API_KEY: "second" } }); }],
    ["another provider", async () => { await settings({ model: "elsewhere/second" }); }],
    // The keep rule ends that conversation before the save is asked for. Without the rule the save alone has to refuse it.
    ["another provider, with the keep rule off", async () => { await settings({ model: "elsewhere/second" }); }, "off"],
    ["a Reset", async () => { await settings(SECOND); await controller.reset(); }],
  ] as [string, () => Promise<string | void>, string?][])("begins anew in a new box when the model changed together with %s", async (_what, change, rule) => {
    if (rule) process.env[RULE] = rule;
    await twoTurns();
    const by = await change();
    await t.loseBox();
    expect(await nextTurns(by ?? undefined)).toEqual(BEGINS_ANEW);
  }, 240_000);

  boxIt("accepts no other difference beside the model", async () => {
    await twoTurns();
    const [copy] = await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, t.companyId),
      eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")));
    const root = await mkdtemp(join(tmpdir(), "model-change-"));
    try {
      await restoreDurableNativeHarnessBackup({ db: t.db, storage: durableNativeHarnessStorage()!, companyId: t.companyId,
        scopeDigest: copy!.scopeDigest, backupRoot: join(root, "failover-backups") });
      const before = (await runs()).at(-1)!, now = parseNativeExecutionInput(before.runnerProfileJson!.nativeExecutionInput);
      const accepts = async (patch: { [K in "binding" | "workspace" | "session" | "provider"]?: Record<string, unknown> }, runnerInstanceId = before.runnerInstanceId!) =>
        await verifyNativeHarnessBackupStreamed({ root, db: t.db, recordRefusal: false, runnerInstanceId, execution: { ...now,
          binding: { ...now.binding, ...patch.binding }, workspace: { ...now.workspace, ...patch.workspace }, session: { ...now.session, ...patch.session },
          provider: { ...now.provider, ...SECOND, ...patch.provider } } as NativeExecutionInput }) !== null;
      expect(await accepts({})).toBe(true);
      expect(await accepts({ provider: { piRpcThinkingLevel: "low" } })).toBe(true);
      const other = randomUUID();
      for (const patch of [{ binding: { companyId: other } }, { binding: { agentId: other } }, { binding: { issueId: other } }, { binding: { agentKeyId: other } },
        { workspace: { cwd: "/elsewhere" } }, { workspace: { branchName: "elsewhere" } }, { session: { normalizedSessionId: other } },
        { provider: { conversationMode: true } }, { provider: { sessionContinuity: undefined } }, { provider: { model: "no route" } },
        { provider: { model: "elsewhere/second" } },
        { provider: { kind: "codex" }, session: { driverKind: "codex_app_server" } }]) expect(await accepts(patch), JSON.stringify(patch)).toBe(false);
      expect(await accepts({}, other), "another Runner").toBe(false);
      // Without the record of the run that made it nothing says that only the model differs.
      await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeExecutionInput,provider,model}', '"example/third"')` })
        .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.nativeIssueId, t.issueId)));
      expect(await accepts({})).toBe(false);
    } finally { await rm(root, { recursive: true, force: true }); }
  }, 240_000);
});
