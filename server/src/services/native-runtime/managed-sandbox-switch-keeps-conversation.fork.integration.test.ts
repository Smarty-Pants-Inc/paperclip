// Fork: the switch "only managed sandboxes" says where an agent may run, not what its conversation is. When it is turned on or
// off and the agent runs in the same environment as before, the conversation goes on. Real queue, preparation, PostgreSQL,
// executor and Runner in real boxes; only the sandbox provider and the model are stand-ins.
import { eq, sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { agents, environments, executionWorkspaces, type heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { buildEffectiveRunSessionConfigMetadata } from "../heartbeat/workspaces.js";
import { instanceSettingsService } from "../instance-settings.js";

describeEmbeddedPostgres("the switch 'only managed sandboxes' and a conversation in a sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    await turn(false); // The cases share one database.
  });
  afterEach(async () => { await t?.close(); });

  const turn = (on: boolean) => instanceSettingsService(t.db).updateExperimental({ enableManagedSandboxOnly: on });
  const ask = async (words: string) => { await t.say(words); return (await t.drain()).at(-1)!; };
  const decision = (run: typeof heartbeatRuns.$inferSelect) =>
    (run.resultJson?.configFreshness as { session?: { reset?: boolean; resetReasons?: string[]; changedCategories?: string[] } } | undefined)?.session;
  /** Every run answered, in one conversation: opened once, and each turn knew all the turns before it. */
  const expectOneConversation = async (messages: string[]) => {
    const runs = await t.runs(), seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId} ${JSON.stringify(decision(run))} ${run.error ?? ""}`).join("\n");
    expect(new Set(runs.filter(run => run.status === "succeeded").map(run => run.nativeSessionId)).size, seen).toBe(1);
    expect(runs.at(-1)!.status, seen).toBe("succeeded");
    expect((await t.opens()).filter(open => open.event === "start"), seen).toHaveLength(1);
    const turns = await t.turns();
    expect(turns.map(one => one.before), seen).toEqual(turns.map((_, before) => before));
    for (const words of messages) expect(await t.heard(words), words).toBe(1);
  };

  boxIt.each([false, true])("goes on when the switch is turned, and turned back, and turned again (first turn with it on: %s)", async first => {
    if (first) await turn(true);
    await ask("Check March.");
    for (const [index, words] of ["Check April.", "Check May.", "Check June."].entries()) {
      await turn(index % 2 === 0 ? !first : first);
      const run = await ask(words);
      expect(decision(run), JSON.stringify(decision(run))).toMatchObject({ reset: false, resetReasons: [] });
    }
    await expectOneConversation(["Check March.", "Check April.", "Check May.", "Check June."]);
    expect(t.boxes.size, "the same box").toBe(1);
  }, 280_000);

  const waitingMessage = async (words: string[]) => {
    await expect.poll(async () => { await t.drain(); return t.heard(words.at(-1)!); }, { timeout: 60_000 }).toBe(1);
    await t.drain();
    await expectOneConversation(words);
  };

  boxIt("goes on when the switch is turned while the next turn is prepared and another message waits", async () => {
    // Not held warm, so that the next turn's files go into the box again.
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"lifecycleMode":"per_turn"}'::jsonb` }).where(eq(agents.id, t.agentId));
    await ask("Check March.");
    let turned: Promise<unknown> | undefined;
    t.provider.refuse = async ({ direction }) => {
      if (direction === "in") await (turned ??= turn(true).then(() => t.say("Check May.")));
      return false;
    };
    await ask("Check April.");
    expect(turned, "the switch was turned before the second turn").toBeDefined();
    await waitingMessage(["Check March.", "Check April.", "Check May."]);
    // That turn was prepared before the switch. The one after it is the first that sees it.
    await ask("Check June.");
    await expectOneConversation(["Check March.", "Check April.", "Check May.", "Check June."]);
  }, 280_000);

  boxIt("goes on when the switch is turned while the model answers and another message waits", async () => {
    await ask("Check March.");
    await t.say("Check April.");
    const running = t.drain();
    await expect.poll(() => t.heard("Check April."), { timeout: 60_000, interval: 10 }).toBe(1);
    await turn(true);
    await t.say("Check May.");
    await running;
    await waitingMessage(["Check March.", "Check April.", "Check May."]);
  }, 280_000);

  boxIt("goes on when the agent's reasoning level changes at the same time", async () => {
    await ask("Check March.");
    await turn(true);
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"piRpcThinkingLevel":"high"}'::jsonb` }).where(eq(agents.id, t.agentId));
    await ask("Check April.");
    await expectOneConversation(["Check March.", "Check April."]);
  }, 280_000);

  boxIt("keeps the task's folder and its files, also when they go into another box", async () => {
    const folders = async () => (await t.db.select({ id: executionWorkspaces.id }).from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId))).map(folder => folder.id);
    const month = async (run: typeof heartbeatRuns.$inferSelect) => {
      const { providerLeaseId, remoteCwd } = run.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string; remoteCwd: string };
      return { providerLeaseId, remoteCwd, text: await readFile(join(t.boxes.get(providerLeaseId)!.outside(remoteCwd), "month.txt"), "utf8") };
    };
    await t.writeMonthOnNextTurn();
    const first = await month(await ask("Check March.")), before = await folders();
    expect(first.text).toBe("March");
    expect(before).toHaveLength(1);
    await turn(true);
    expect(await month(await ask("Check April."))).toEqual(first);
    // Another image: the box made before no longer fits, and the folder comes from its last save.
    await turn(false);
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    const last = await month(await ask("Check May."));
    expect(last).toEqual({ ...first, providerLeaseId: last.providerLeaseId });
    expect(last.providerLeaseId).not.toBe(first.providerLeaseId);
    expect(await folders()).toEqual(before);
    await expectOneConversation(["Check March.", "Check April.", "Check May."]);
  }, 280_000);

  boxIt("begins anew when the agent moves to another environment, also when the switch turns with it", async () => {
    const first = await ask("Check March."), other = randomUUID();
    const [here] = await t.db.select().from(environments).where(eq(environments.id, t.environmentId));
    await t.db.insert(environments).values({ ...here!, id: other, name: `Other box ${other}` });
    await t.db.update(agents).set({ defaultEnvironmentId: other }).where(eq(agents.id, t.agentId));
    await turn(true);
    const next = await ask("Check April.");
    expect(next.status, next.error ?? "").toBe("succeeded");
    expect(next.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(decision(next)).toMatchObject({ reset: true });
    expect((await t.opens()).filter(open => open.event === "start")).toHaveLength(2);
  }, 280_000);

  boxIt("begins anew when the switch itself moves the agent from the managed sandbox to this machine", async () => {
    // Nobody chose an environment for this agent: with the switch on it runs in the managed sandbox, with it off on this machine.
    await t.db.update(environments).set({ metadata: { managedByPaperclip: true } }).where(eq(environments.id, t.environmentId));
    await t.db.update(agents).set({ defaultEnvironmentId: null }).where(eq(agents.id, t.agentId));
    await instanceSettingsService(t.db).updateExperimental({ remoteWorkspaceStorageEnabled: false });
    await turn(true);
    const first = await ask("Check March.");
    expect(first.status, first.error ?? "").toBe("succeeded");
    await turn(false);
    const next = await ask("Check April.");
    // This machine has no model to start, and that is enough here: the turn was prepared for another conversation.
    expect(next).toMatchObject({ runtimeMode: "native", nativeSessionId: expect.any(String) });
    expect(next.nativeSessionId, next.error ?? "").not.toBe(first.nativeSessionId);
    expect(await t.heard("Check April.")).toBe(0);
  }, 280_000);
});

describe("the fingerprint that a conversation is saved with", () => {
  // Taken from the code before this change. A conversation that it saved, and one that a server from before goes on with later, still fits.
  it.each([[false, "v1:sha256:4a5100d83153eb8336c06b085fbb9d4b26127644c017f10a4741794481f0ca47"], [true, "v1:sha256:db8a45ba93f1704835de869dea5f0d85291664b7897e418977c85a8961b721b4"]])("is the one of before, with the switch as it stood (%s)", async (managedSandboxOnly, saved) => {
    const { fingerprint } = await buildEffectiveRunSessionConfigMetadata({
      adapterType: "paperclip_runner", effectiveAdapterConfig: { provider: "pi_rpc", model: "example/first", lifecycleMode: "warm", idleTimeoutMs: 600_000 },
      agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: { requestedMode: "shared_workspace", effectiveMode: "shared_workspace" },
      environment: { selectionSource: "default", selectedEnvironmentId: "box", selectedEnvironment: { id: "box", driver: "sandbox", config: { provider: "boat", reuseLease: true }, configRevisionAt: null },
        executionPolicy: { executionMode: undefined, managedSandboxOnly } },
      environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
    });
    expect(fingerprint).toBe(saved);
  });
});
