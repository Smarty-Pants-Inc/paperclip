/**
 * Fork: `PAPERCLIP_SECRETS_ONEPASSWORD_KEEP_SECONDS` keeps a value read from 1Password in the server's memory for a set time. The server's
 * real routes, a real database, real agent processes and the provider's real worker; only 1Password itself is a stand-in, which counts its
 * reads, and time is moved by the clock's date alone. Made-up values only.
 */
import { fork, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { agents, companyMemberships, companySecretBindings, companySecrets, companySecretVersions, heartbeatRuns, principalPermissionGrants } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { secretService } from "../services/secrets.js";
import { startOnePasswordStandIn, useOnePasswordStandIn } from "./helpers/onepassword-stand-in.fork.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const KEEP = "PAPERCLIP_SECRETS_ONEPASSWORD_KEEP_SECONDS";
const DENIED = "PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS";
const VAULTS = "PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS";
const CEILING = "PAPERCLIP_SECRETS_ONEPASSWORD_RUN_READS_PER_HOUR";
const SAVED_ENV = [KEEP, DENIED, VAULTS, CEILING, "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN", "PAPERCLIP_AGENT_JWT_SECRET",
  "PAPERCLIP_SECRETS_MASTER_KEY_FILE", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "PAPERCLIP_HOME"];

const ITEM = "i".repeat(26);
const OTHER_ITEM = "j".repeat(26);
const REFUSED_ITEM = "r".repeat(26);
const sha256 = (text: string) => createHash("sha256").update(text, "utf8").digest("hex");

type Reply = { status: number; body: any };

describe("1Password values kept in the server's memory", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let onePassword: Awaited<ReturnType<typeof startOnePasswordStandIn>>;
  let restoreSdk: () => void;
  let home: string;
  const saved = new Map(SAVED_ENV.map((name) => [name, process.env[name]]));

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "paperclip-kept-values-"));
    onePassword = await startOnePasswordStandIn();
    restoreSdk = useOnePasswordStandIn(onePassword.address);
    Object.assign(process.env, {
      PAPERCLIP_HOME: home, PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
      PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"),
      PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: "made-up-provider-token", [DENIED]: REFUSED_ITEM,
    });
    delete process.env[KEEP];
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
  }, 90_000);
  afterEach(() => {
    vi.useRealTimers();
    onePassword.fail(null);
    onePassword.reads();
    delete process.env[KEEP];
    delete process.env[CEILING];
    process.env[DENIED] = REFUSED_ITEM;
  });
  afterAll(async () => {
    try { await server?.close(); }
    finally {
      restoreSdk?.();
      await onePassword?.close();
      for (const [name, value] of saved) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      if (home) await rm(home, { recursive: true, force: true });
    }
  });

  const send = async (url: string, headers: Record<string, string>, method: string, path: string, body?: unknown): Promise<Reply> => {
    const response = await fetch(`${url}/api${path}`, {
      method, headers: { ...headers, ...(body === undefined ? {} : { "Content-Type": "application/json" }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const text = await response.text();
    try { return { status: response.status, body: JSON.parse(text) }; } catch { return { status: response.status, body: text }; }
  };

  /** A company with its administrator, its own 1Password vault and an agent in a running run. */
  async function company(vaultId: string) {
    const { companyId, agentId, runId, responsibleUserId } = await server.fixture({ connectionScenario: "fresh" });
    await server.db.update(companyMemberships).set({ membershipRole: "admin" })
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, responsibleUserId!)));
    await server.db.insert(principalPermissionGrants).values({
      companyId, principalType: "user", principalId: responsibleUserId!, permissionKey: "agents:configure", grantedByUserId: responsibleUserId!,
    });
    const cookie = await server.humanSession(responsibleUserId!);
    const board = async (method: string, path: string, body?: unknown) => {
      const reply = await send(server.apiUrl, { cookie, origin: server.apiUrl }, method, path, body);
      expect(reply.status, JSON.stringify(reply.body)).toBeLessThan(300);
      return reply.body;
    };
    process.env[VAULTS] = [process.env[VAULTS], `${companyId}:${vaultId}`].filter(Boolean).join(",");
    const vault = await board("POST", `/companies/${companyId}/secret-provider-configs`, {
      provider: "onepassword", displayName: "Made-up vault", status: "ready", config: { vaultId },
    });
    const link = (field: string, itemId = ITEM): Promise<{ id: string; key: string }> => board("POST", `/companies/${companyId}/secrets`, {
      name: "Made up", provider: "onepassword", providerConfigId: vault.id, managedMode: "external_reference",
      externalRef: `op://${vaultId}/${itemId}/${field}`,
    });
    const bind = (...secrets: Array<{ id: string }>) => board("PATCH", `/agents/${agentId}`, { adapterConfig: {
      env: Object.fromEntries(secrets.map(({ id }, index) => [`MADE_UP_KEY_${index}`, { type: "secret_ref", secretId: id, version: "latest" }])),
    } });
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId);
    /** One use: the agent reads its secret, from this server or another one. */
    const use = (secret: { key: string }, url = server.apiUrl) => send(url,
      { Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId }, "POST", `/agents/me/secrets/${encodeURIComponent(secret.key)}/value`);
    const records = async (secret: { id: string }) =>
      (await board("GET", `/secrets/${secret.id}/access-events`)) as Array<Record<string, unknown>>;
    return { companyId, board, vault, link, bind, use, records };
  }

  /** A company whose agent holds one linked field, whose value is `value`. The link's own read isn't counted. */
  async function linked(value: string) {
    onePassword.set(ITEM, { password: value });
    const f = await company(randomUUID().replaceAll("-", "").slice(0, 26));
    const secret = await f.link("password");
    await f.bind(secret);
    onePassword.reads();
    return { ...f, secret, useOf: f.use, use: (url?: string) => f.use(secret, url) };
  }
  const served = (value: string) => expect.objectContaining({ status: 200, body: expect.objectContaining({ value }) });
  const refused = (status: number, code?: string) =>
    expect.objectContaining({ status, body: code ? expect.objectContaining({ details: expect.objectContaining({ code }) }) : expect.not.objectContaining({ value: expect.anything() }) });

  /** An agent that is a process of its own. Each run says which value it got, by its SHA-256, and prints the value into its log. */
  async function processAgent(f: Pick<Awaited<ReturnType<typeof company>>, "companyId" | "board">, secret: { id: string }) {
    const got = join(home, `got-${randomUUID()}`);
    const script = `const value = process.env.MADE_UP_KEY; console.log("printed: " + value);
      require("node:fs").appendFileSync(${JSON.stringify(got)}, require("node:crypto").createHash("sha256").update(value).digest("hex") + "\\n");`;
    const [agent] = await server.db.insert(agents).values({ companyId: f.companyId, name: "Made up", role: "engineer", adapterType: "process",
      status: "idle", lifecycleState: "ready", adapterConfig: { command: process.execPath, args: ["-e", script] },
      runtimeConfig: { heartbeat: { enabled: false } } }).returning();
    await f.board("PATCH", `/agents/${agent!.id}`, { adapterConfig: { env: { MADE_UP_KEY: { type: "secret_ref", secretId: secret.id, version: "latest" } } } });
    return {
      got: async () => (await readFile(got, "utf8").catch(() => "")).split("\n").filter(Boolean),
      run: async () => {
        const { id } = await f.board("POST", `/agents/${agent!.id}/heartbeat/invoke`, {});
        return vi.waitFor(async () => {
          const [run] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
          expect(["succeeded", "failed"]).toContain(run!.status);
          return run!;
        }, { timeout: 60_000, interval: 50 });
      },
    };
  }

  it.each([
    { name: "without the setting", setting: undefined, reads: 2 }, { name: "with 0", setting: "0", reads: 2 },
    { name: "with more than an hour", setting: "3601", reads: 2 }, { name: "with a word", setting: "soon", reads: 2 },
    { name: "with 60 seconds", setting: "60", reads: 1 },
  ])("two runs of an agent, $name: reads of 1Password: $reads", async ({ setting, reads }) => {
    const f = await linked("made-up-value-of-two-runs");
    const agent = await processAgent(f, f.secret);
    if (setting !== undefined) process.env[KEEP] = setting;
    const [before] = await server.db.select().from(companySecrets).where(eq(companySecrets.id, f.secret.id));
    for (let run = 0; run < 2; run += 1) expect(await agent.run()).toMatchObject({ status: "succeeded" });
    expect(await agent.got()).toEqual(Array(2).fill(sha256("made-up-value-of-two-runs")));
    expect(onePassword.reads()).toHaveLength(reads);
    // Each use has its access record, in the same shape, and none of them changes the time of the secret's last change.
    const [first, second, ...more] = await f.records(f.secret);
    expect(more).toEqual([]);
    expect(first).toMatchObject({ outcome: "success", provider: "onepassword", consumerType: "agent" });
    expect(Object.keys(first!)).toEqual(Object.keys(second!));
    const [after] = await server.db.select().from(companySecrets).where(eq(companySecrets.id, f.secret.id));
    expect(after!.updatedAt).toEqual(before!.updatedAt);
  }, 120_000);

  it("leaves the value nowhere but in memory: not in the database, the logs or the files of the runs", async () => {
    const value = `made-up-value-${randomUUID()}`;
    const f = await linked(value);
    const agent = await processAgent(f, f.secret);
    process.env[KEEP] = "60";
    const runs = [await agent.run(), await agent.run()];
    expect(onePassword.reads()).toHaveLength(1);
    // The run that got the kept value printed it, and its log masks it as the first one's does.
    for (const run of runs) expect(run).toMatchObject({ status: "succeeded", stdoutExcerpt: expect.stringMatching(/printed: (?!made-up)/) });
    const tables = await server.db.execute<{ name: string }>(sql`select format('%I.%I', schemaname, tablename) as name from pg_tables
      where schemaname not in ('pg_catalog', 'information_schema')`);
    const rowsWith = async (text: string) => (await Promise.all(tables.map(async ({ name }) =>
      (await server.db.execute(sql`select 1 from ${sql.raw(name)} as t where strpos(t::text, ${text}) > 0 limit 1`)).length ? [name] : []))).flat();
    const filesWith = async (text: string) => (await Promise.all([home, server.root].map(async (directory) =>
      Promise.all((await readdir(directory, { recursive: true, withFileTypes: true })).filter((entry) => entry.isFile()).map(async (entry) => {
        const file = join(entry.parentPath, entry.name);
        return (await readFile(file)).includes(text) ? [file] : [];
      }))))).flat(2);
    // The search finds what is there: the secret's id, and the digest the runs wrote.
    expect(await rowsWith(f.secret.id)).toContain("public.company_secrets");
    expect(await filesWith(sha256(value))).toHaveLength(1);
    expect(await rowsWith(value)).toEqual([]);
    expect(await filesWith(value)).toEqual([]);
  }, 120_000);

  it("reads anew when the time since the read is over, however often the value was used in between", async () => {
    const f = await linked("made-up-first");
    process.env[KEEP] = "60";
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    expect(await f.use()).toEqual(served("made-up-first"));
    onePassword.set(ITEM, { password: "made-up-second" });
    for (const seconds of [30, 59]) {
      vi.setSystemTime(start + seconds * 1000);
      expect(await f.use()).toEqual(served("made-up-first"));
    }
    expect(onePassword.reads()).toHaveLength(1);
    vi.setSystemTime(start + 61_000);
    expect(await f.use()).toEqual(served("made-up-second"));
    expect(onePassword.reads()).toHaveLength(1);
  }, 60_000);

  it("when 1Password is down, a run starts within the time and fails after it; a failure isn't kept", async () => {
    const f = await linked("made-up-before-the-outage");
    const agent = await processAgent(f, f.secret);
    process.env[KEEP] = "60";
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    expect(await agent.run()).toMatchObject({ status: "succeeded" });
    onePassword.fail("made-up outage");
    vi.setSystemTime(start + 50_000);
    expect(await agent.run()).toMatchObject({ status: "succeeded" });
    vi.setSystemTime(start + 70_000);
    expect(await agent.run()).toMatchObject({ status: "failed" });
    expect(await agent.got()).toHaveLength(2);
    expect(await f.use()).toEqual(refused(503, "provider_unavailable"));
    // Each kind of failure is read again at the next use, and the first good value after it is served.
    for (const [text, status, code] of [["too many requests", 429, "throttled"], ["permission denied", 403, "access_denied"], ["item not found", 404, "not_found"]] as const) {
      onePassword.fail(text);
      expect(await f.use()).toEqual(refused(status, code));
    }
    onePassword.fail(null);
    onePassword.set(ITEM, { password: " " });
    expect(await f.use()).toEqual(refused(422, "invalid_request"));
    onePassword.set(ITEM, { password: "made-up-after-the-outage" });
    expect(await f.use()).toEqual(served("made-up-after-the-outage"));
  }, 120_000);

  it("refuses the next use of a kept value whose item is refused, whose vault is off or whose secret is off, and drops it", async () => {
    const f = await linked("made-up-kept");
    const agent = await processAgent(f, f.secret);
    process.env[KEEP] = "3600";
    const vault = (status: string) => f.board("PATCH", `/secret-provider-configs/${f.vault.id}`, { status });
    const secret = (status: string) => f.board("PATCH", `/secrets/${f.secret.id}`, { status });
    const cases: Array<{ off: () => unknown; on: () => unknown; refusal: unknown }> = [
      { off: () => { process.env[DENIED] = `${REFUSED_ITEM},${ITEM}`; }, on: () => { process.env[DENIED] = REFUSED_ITEM; }, refusal: refused(403, "access_denied") },
      { off: () => vault("disabled"), on: () => vault("ready"), refusal: refused(503, "provider_unavailable") },
      { off: () => secret("disabled"), on: () => secret("active"), refusal: refused(403) },
    ];
    for (const { off, on, refusal } of cases) {
      for (let use = 0; use < 2; use += 1) expect(await f.use()).toEqual(served("made-up-kept"));
      expect(onePassword.reads()).toHaveLength(1);
      await off();
      expect(await f.use()).toEqual(refusal);
      expect(await agent.run()).toMatchObject({ status: "failed" });
      expect(onePassword.reads()).toEqual([]);
      // Allowed again, it is read anew: the refused use dropped the value.
      await on();
      expect(await f.use()).toEqual(served("made-up-kept"));
      expect(onePassword.reads()).toHaveLength(1);
      await secret("active");
    }
    expect(await agent.got()).toEqual([]);
    // Removed and linked again, the same field is another secret, and is read anew.
    await f.board("DELETE", `/secrets/${f.secret.id}`);
    const again = await f.link("password");
    await f.bind(again);
    onePassword.reads();
    expect(await f.useOf(again)).toEqual(served("made-up-kept"));
    expect(onePassword.reads()).toHaveLength(1);
  }, 120_000);

  it.each([
    { name: "a run of a switched-off secret", stop: "off" as const, use: "run" as const },
    { name: "the agent's own read of a switched-off secret", stop: "off" as const, use: "read" as const },
    { name: "a connection's check of a switched-off secret", stop: "off" as const, use: "check" as const },
    { name: "a check of several switched-off secrets", stop: "off" as const, use: "checks" as const },
    { name: "the removal of a secret", stop: "removed" as const, use: null },
  ])("the value leaves the memory with $name", async ({ stop, use }) => {
    const f = await linked("made-up-stopped");
    const agent = await processAgent(f, f.secret);
    process.env[KEEP] = "3600";
    const [row] = await server.db.select().from(companySecrets).where(eq(companySecrets.id, f.secret.id));
    const versions = await server.db.select().from(companySecretVersions).where(eq(companySecretVersions.secretId, f.secret.id));
    const bindings = await server.db.select().from(companySecretBindings).where(eq(companySecretBindings.secretId, f.secret.id));
    /** Puts the secret's rows back as they were, so a value that is still in memory would be used again without a read. */
    const asItWas = async () => {
      await server.db.insert(companySecrets).values(row!).onConflictDoUpdate({ target: companySecrets.id, set: { status: row!.status, updatedAt: row!.updatedAt } });
      await server.db.insert(companySecretVersions).values(versions).onConflictDoNothing();
      await server.db.insert(companySecretBindings).values(bindings).onConflictDoNothing();
    };
    expect(await f.use()).toEqual(served("made-up-stopped"));
    // The probe itself: switched off and back with no use in between, the value is still there.
    await f.board("PATCH", `/secrets/${f.secret.id}`, { status: "disabled" });
    await asItWas();
    expect(await f.use()).toEqual(served("made-up-stopped"));
    expect(onePassword.reads()).toHaveLength(1);

    if (stop === "off") await f.board("PATCH", `/secrets/${f.secret.id}`, { status: "disabled" });
    else await f.board("DELETE", `/secrets/${f.secret.id}`);
    if (use === "run") expect(await agent.run()).toMatchObject({ status: "failed" });
    if (use === "read") expect(await f.use()).toEqual(refused(403));
    if (use === "check") await expect(secretService(server.db).resolveSecretVersionIdentity(f.companyId, f.secret.id, "latest")).rejects.toThrow("not active");
    if (use === "checks") {
      expect(await secretService(server.db).resolveSecretVersionIdentities(f.companyId, [{ secretId: f.secret.id, version: "latest" }])).toMatchObject([{ ok: false }]);
    }
    expect(onePassword.reads()).toEqual([]);
    await asItWas();
    expect(await f.use()).toEqual(served("made-up-stopped"));
    expect(onePassword.reads()).toHaveLength(1);
  }, 60_000);

  it("a secret that was switched off and on is read anew by every server process, also by one that had no use in between", async () => {
    const f = await linked("made-up-old");
    process.env[KEEP] = "3600";
    const child: ChildProcess = fork(fileURLToPath(new URL("./fixtures/onepassword-second-server.fork.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: "made-up-provider-token", DATABASE_URL: server.databaseUrl,
        ONEPASSWORD_STAND_IN: onePassword.address },
    });
    try {
      const [{ apiUrl: second }] = await once(child, "message") as [{ apiUrl: string }];
      for (const url of [server.apiUrl, second, server.apiUrl, second]) expect(await f.use(url)).toEqual(served("made-up-old"));
      expect(onePassword.reads()).toHaveLength(2);
      onePassword.set(ITEM, { password: "made-up-new" });
      // The change in 1Password alone doesn't reach a kept value.
      for (const url of [server.apiUrl, second]) expect(await f.use(url)).toEqual(served("made-up-old"));
      await f.board("PATCH", `/secrets/${f.secret.id}`, { status: "disabled" });
      expect(await f.use()).toEqual(refused(403));
      await f.board("PATCH", `/secrets/${f.secret.id}`, { status: "active" });
      for (const url of [second, server.apiUrl]) expect(await f.use(url)).toEqual(served("made-up-new"));
      expect(onePassword.reads()).toHaveLength(2);
      // Off, it is refused in the other process too, whatever that one still holds.
      await f.board("PATCH", `/secrets/${f.secret.id}`, { status: "disabled" });
      expect(await f.use(second)).toEqual(refused(403));
      expect(onePassword.reads()).toEqual([]);
    } finally {
      const ended = once(child, "exit");
      child.disconnect();
      await ended;
    }
  }, 180_000);

  it("gives a value to no other company and no other field", async () => {
    onePassword.set(ITEM, { password: "made-up-a", username: "made-up-b", "extra/password": "made-up-c" });
    onePassword.set(OTHER_ITEM, { password: "made-up-d" });
    const [left, right] = [await company("a".repeat(26)), await company("b".repeat(26))];
    const uses: Array<{ use: () => Promise<Reply>; value: string }> = [];
    for (const f of [left, right]) {
      const secrets = [await f.link("password"), await f.link("username"), await f.link("extra/password"), await f.link("password", OTHER_ITEM)];
      await f.bind(...secrets);
      secrets.forEach((secret, index) => uses.push({ use: () => f.use(secret), value: ["made-up-a", "made-up-b", "made-up-c", "made-up-d"][index]! }));
    }
    onePassword.reads();
    process.env[KEEP] = "3600";
    for (const { use, value } of uses) expect(await use()).toEqual(served(value));
    expect(onePassword.reads()).toHaveLength(8);
    for (const { use, value } of [...uses].reverse()) expect(await use()).toEqual(served(value));
    expect(onePassword.reads()).toEqual([]);
    // One company's vault switched off leaves the other's values where they are.
    await left.board("PATCH", `/secret-provider-configs/${left.vault.id}`, { status: "disabled" });
    expect((await Promise.all(uses.map(({ use }) => use()))).map((reply) => reply.status)).toEqual([503, 503, 503, 503, 200, 200, 200, 200]);
    expect(onePassword.reads()).toEqual([]);
  }, 60_000);

  it("a read that takes longer than the set time is shared too, and its value isn't used after it", async () => {
    onePassword.set(OTHER_ITEM, { password: "made-up-beside" });
    const f = await linked("made-up-slow");
    const beside = await f.link("password", OTHER_ITEM);
    await f.bind(f.secret, beside);
    onePassword.reads();
    process.env[KEEP] = "1";
    vi.useFakeTimers({ toFake: ["Date"] });
    const start = Date.now();
    const release = onePassword.hold(ITEM);
    const uses = [f.use()];
    // Another secret's use has come all the way back from 1Password: by then the use before it waits for its answer.
    await f.useOf(beside);
    vi.setSystemTime(start + 2_000);
    uses.push(f.use());
    await f.useOf(beside);
    release();
    expect(await Promise.all(uses)).toEqual([served("made-up-slow"), served("made-up-slow")]);
    expect(onePassword.reads().filter((itemId) => itemId === ITEM)).toHaveLength(1);
    expect(await f.use()).toEqual(served("made-up-slow"));
    expect(onePassword.reads()).toHaveLength(1);
  }, 60_000);

  it("twenty uses at once share one read, also one that fails, and the hourly ceiling counts reads only", async () => {
    onePassword.set(OTHER_ITEM, { password: "made-up-beside" });
    const f = await linked("made-up-shared");
    const beside = await f.link("password", OTHER_ITEM);
    await f.bind(f.secret, beside);
    onePassword.reads();
    process.env[KEEP] = "3600";
    process.env[CEILING] = "5";
    const change = (secret: { id: string }) => f.board("PATCH", `/secrets/${secret.id}`, { description: randomUUID() });
    const twenty = async () => {
      const release = onePassword.hold(ITEM);
      const uses = Promise.all(Array.from({ length: 20 }, () => f.use()));
      // A later use of another secret has come all the way back from 1Password: by then all twenty wait for their answer.
      await change(beside);
      await f.useOf(beside);
      release();
      return uses;
    };
    onePassword.fail("made-up outage");
    expect(await twenty()).toEqual(Array(20).fill(refused(503, "provider_unavailable")));
    expect(onePassword.reads().sort()).toEqual([ITEM, OTHER_ITEM]);
    onePassword.fail(null);
    expect(await twenty()).toEqual(Array(20).fill(served("made-up-shared")));
    expect(onePassword.reads().sort()).toEqual([ITEM, OTHER_ITEM]);
    expect((await f.records(f.secret)).map((record) => record.outcome).sort()).toEqual([...Array(20).fill("failure"), ...Array(20).fill("success")]);
    // Four of five reads are used up after forty-two uses. A fifth is let through, and the next is refused before any call.
    await change(f.secret);
    expect(await f.use()).toEqual(served("made-up-shared"));
    await change(f.secret);
    expect(await f.use()).toEqual(refused(429, "throttled"));
    expect(onePassword.reads()).toHaveLength(1);
  }, 60_000);
});
