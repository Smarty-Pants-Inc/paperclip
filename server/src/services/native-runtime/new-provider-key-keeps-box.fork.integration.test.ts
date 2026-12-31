// Fork: a task keeps its sandbox when the sandbox provider's own access key gets a new value. The key says who asks the provider,
// not which sandbox it is. Real queue, leases, PostgreSQL, secrets, executor and Runner in real boxes; the provider and the model are stand-ins.
import { and, eq, sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { companySecretBindings, environmentLeases, environments, nativeHarnessBackups, plugins } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, PROVIDER, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createEffectiveRunConfigFingerprints } from "../effective-run-config-fingerprints.js";
import { secretService } from "../secrets.js";

describeEmbeddedPostgres("a new access key for the sandbox provider", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let key: { id: string }, registry: { id: string };
  /** The key that the provider was asked with, for each box that was opened again. */
  let askedWith: string[];
  const settings = () => ({ provider: PROVIDER, reuseLease: true, image: "first", apiKey: key.id, registryToken: registry.id });

  const secret = async (value: string, configPath: string) => {
    await t.db.delete(companySecretBindings).where(and(eq(companySecretBindings.targetId, t.environmentId), eq(companySecretBindings.configPath, configPath)));
    const made = await secretService(t.db).create(t.companyId, { name: `${configPath}-${randomUUID()}`, provider: "local_encrypted", value });
    await secretService(t.db).createBinding({ companyId: t.companyId, secretId: made.id, targetType: "environment", targetId: t.environmentId, configPath });
    return made;
  };
  const save = (config: Record<string, unknown>) => t.db.update(environments).set({ config }).where(eq(environments.id, t.environmentId));
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    await t.db.update(plugins).set({ manifestJson: sql`jsonb_set(${plugins.manifestJson}, '{environmentDrivers,0,configSchema}', ${JSON.stringify({ type: "object",
      properties: { image: { type: "string" }, apiKey: { type: "string", format: "secret-ref" }, registryToken: { type: "string", format: "secret-ref" } } })}::jsonb)` })
      .where(sql`${plugins.pluginKey} like 'test.boat.%'`);
    key = await secret("key-one", "apiKey"); registry = await secret("registry-one", "registryToken");
    await save(settings());
    askedWith = [];
    const call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    vi.spyOn(t.pluginWorkerManager, "call").mockImplementation((async (plugin: string, method: string, params: { config?: { apiKey?: string } }, ...rest: never[]) => {
      if (method === "environmentResumeLease") askedWith.push(params.config!.apiKey!);
      return call(plugin, method as never, params as never, ...rest);
    }) as never);
  });
  afterEach(async () => { await t?.close(); });

  const ask = async (words: string) => {
    await t.say(words);
    const run = (await t.drain()).at(-1)!;
    expect(run.status, `${run.errorCode} ${run.error}`).toBe("succeeded");
    return (run.runnerProfileJson!.remoteWorkspace as { providerLeaseId: string }).providerLeaseId;
  };
  const expectOneConversation = async () => {
    expect((await t.opens()).filter(open => open.event === "start")).toHaveLength(1);
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual(turns.map((_, before) => before));
  };
  const lease = async (box: string) => (await t.db.select().from(environmentLeases).where(and(eq(environmentLeases.environmentId, t.environmentId),
    eq(environmentLeases.providerLeaseId, box))).orderBy(sql`${environmentLeases.acquiredAt} desc`))[0]!;
  type Scope = { leaseFingerprint: { fingerprint: string }; leaseFingerprintOfAnyKeyVersion?: string };
  const scopeOf = async (box: string) => (await lease(box)).metadata!.reusableSandboxLease as Scope;

  const newValue = () => secretService(t.db).rotate(key.id, { value: "key-two" });

  boxIt("the task goes on in its box and its conversation, and the provider is asked with the new key", async () => {
    const box = await ask("Check March.");
    await newValue();
    expect(await ask("Check April.")).toBe(box);
    expect(askedWith).toEqual(["key-two"]);
    await secretService(t.db).rotate(key.id, { value: "key-three" });
    expect(await ask("Check May.")).toBe(box);
    expect(askedWith).toEqual(["key-two", "key-three"]);
    expect(t.boxes.size).toBe(1);
    await expectOneConversation();
  }, 280_000);

  /** What a server from before saved: the fingerprint with the key's secret and version in it, in both forms it has had. */
  const savedBefore = async (box: string, form: "as today" | "with the Runner's own settings") => {
    const { metadata, executionWorkspaceId } = await lease(box);
    const { apiKey, registryToken, image } = settings();
    const [plugin] = await t.db.select().from(plugins).where(eq(plugins.id, metadata!.pluginId as string));
    const secrets = [["apiKey", apiKey], ["registryToken", registryToken]].map(([configPath, secretId]) => ({ configPath: configPath!, envKey: null, secretId: secretId!,
      version: 1, provider: "local_encrypted", providerVersionRef: null, outcome: "success" as const }));
    return createEffectiveRunConfigFingerprints({ secretManifest: secrets, lease: {
      companyId: t.companyId, environment: { id: t.environmentId, driver: "sandbox" }, executionWorkspaceId, agentId: t.agentId, adapterType: "paperclip_runner",
      provider: PROVIDER, providerPlugin: { id: plugin!.id, pluginKey: plugin!.pluginKey, packageName: plugin!.packageName, version: plugin!.version },
      providerConfig: { provider: PROVIDER, image, apiKey, registryToken, ...(form === "as today" ? {} : { reuseLease: true }) }, secrets } }).leaseFingerprint.fingerprint;
  };
  /** The box as a server from before left it. */
  const leftByServerBefore = async (box: string, form: Parameters<typeof savedBefore>[1]) => {
    const { leaseFingerprintOfAnyKeyVersion: _new, ...scope } = await scopeOf(box);
    // The form in which a server from before reads and writes it did not change: after a step back it knows this box too.
    expect(scope.leaseFingerprint.fingerprint).toBe(await savedBefore(box, "as today"));
    scope.leaseFingerprint.fingerprint = await savedBefore(box, form);
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{reusableSandboxLease}', ${JSON.stringify(scope)}::jsonb)` })
      .where(eq(environmentLeases.id, (await lease(box)).id));
  };
  boxIt.each(["as today", "with the Runner's own settings"] as const)(
    "a box that a server from before made is known when the key changed twice before the first turn after the update: fingerprint %s", async form => {
      const box = await ask("Check March.");
      await leftByServerBefore(box, form);
      await newValue();
      await secretService(t.db).rotate(key.id, { value: "key-three" });
      expect(await ask("Check April.")).toBe(box);
      expect(askedWith).toEqual(["key-three"]);
      expect((await scopeOf(box)).leaseFingerprintOfAnyKeyVersion).toEqual(expect.any(String));
      await expectOneConversation();
    }, 280_000);

  const controls: [string, () => Promise<unknown>][] = [
    ["another secret as the key", async () => { key = await secret("key-two", "apiKey"); await save(settings()); }],
    ["another image", () => save({ ...settings(), image: "second" })],
    ["a new value of another secret", () => secretService(t.db).rotate(registry.id, { value: "registry-two" })],
    ["a new value of the key and another image", async () => { await newValue(); await save({ ...settings(), image: "second" }); }],
  ];
  boxIt.each(controls.flatMap(([name, change]) => (["this server", "a server from before"] as const).map(by => [name, by, change] as const)))(
    "%s: the task still gets another box, also when %s made the one before", async (name, by, change) => {
    const box = await ask("Check March.");
    if (by !== "this server") await leftByServerBefore(box, "as today");
    await change();
    expect(await ask("Check April.")).not.toBe(box);
    expect(askedWith).toEqual([]);
    // The old box can be cleared only with a key that the environment still names.
    if (!name.startsWith("another secret as the key")) expect(t.boxes.has(box)).toBe(false);
  }, 280_000);

  boxIt("a key of another organization does not see the box: the task goes on in a new one, from its last save", async () => {
    const box = await ask("Check March.");
    // Before that save the server holds the task, as for any lost box, and does not go on without the turn.
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .filter(save => save.status === "current").length, { timeout: 15_000 }).toBe(1);
    await secretService(t.db).rotate(key.id, { value: "key-of-others" });
    t.provider.resume = () => "expired";
    expect(await ask("Check April.")).not.toBe(box);
    expect(askedWith).toEqual(["key-of-others"]);
    await expectOneConversation();
  }, 280_000);
});
