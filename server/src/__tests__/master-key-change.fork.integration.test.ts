import { spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, createDb, heartbeatRuns } from "@paperclipai/db";
import { registerMasterKeysAtStartup } from "../secrets/master-key-startup.fork.js";
import { createLocalEncryptedCipher, deriveLocalEncryptedInstanceSecret, deriveLocalEncryptedInstanceSecretsForReading, setRetiredDerivationRoots } from "../secrets/local-encrypted-provider.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { masterKeyInstance } from "./helpers/master-key-instance.fork.js";

// Fork. A change of the secrets master key on a working instance, from the first step to the last: real servers, a real
// database, the program as its own process, and made-up values of every kind that the key encrypts. Nothing of ours is
// replaced by a stand-in.
const support = await getEmbeddedPostgresTestSupport();
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const OLD = randomBytes(32).toString("base64"), NEW = randomBytes(32).toString("base64");
const name = (key: string) => createHash("sha256").update(Buffer.from(key, "base64")).digest("hex").slice(0, 12);
const keys = (writes: string, reads?: string) => ({ PAPERCLIP_SECRETS_MASTER_KEY: writes, ...(reads ? { PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY: reads } : {}) });

type Material = Record<string, unknown>;
function* materials(value: unknown): Generator<Material> {
  if (!value || typeof value !== "object") return;
  if ((value as Material).scheme === "local_encrypted_v1") yield value as Material;
  else for (const inner of Object.values(value)) yield* materials(inner);
}

describe.skipIf(!support.supported)("a change of the secrets master key", () => {
  let place: Awaited<ReturnType<typeof masterKeyInstance>>;
  // The program signs in as a role that may not read another program's table in the same schema.
  let limited: string | undefined;
  beforeAll(async () => { place = await masterKeyInstance(); }, 120_000);
  afterAll(async () => { vi.unstubAllEnvs(); await place?.dispose(); }, 120_000);

  const cipher = (key: string) => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", key);
    return createLocalEncryptedCipher("read");
  };

  /** The program, as an operator starts it. */
  function program(env: Record<string, string>, ...args: string[]) {
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/maintenance/secrets-master-key.ts"), ...args], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: { PATH: process.env.PATH, HOME: place.home, PAPERCLIP_HOME: place.home, PAPERCLIP_CONFIG: place.config, PAPERCLIP_INSTANCE_ID: "lost-master-key",
        DATABASE_URL: limited ?? place.connectionString, ...env },
    });
    let output = "";
    for (const stream of [child.stdout, child.stderr]) stream.on("data", (chunk) => { output += String(chunk); });
    const ended = new Promise<number | null>((resolve) => child.once("exit", (code) => resolve(code)));
    return { child, ended, output: () => output, last: () => JSON.parse(output.trim().split("\n").at(-1)!) as Record<string, any> };
  }
  async function done(run: ReturnType<typeof program>, code = 0) {
    expect(await run.ended, run.output().slice(-3000)).toBe(code);
    return run.last();
  }

  /** A row with a harmless value in every column that needs one. */
  async function plant(table: string, given: Record<string, unknown>) {
    await place.db.transaction(async (tx) => {
      await tx.execute(sql`set local session_replication_role = replica`);
      // Only the encrypted value matters here, so the row needn't make sense to the table's own rules.
      for (const { rule } of await tx.execute<{ rule: string }>(sql`select quote_ident(conname) as rule from pg_constraint where conrelid = ${table}::regclass and contype = 'c'`)) {
        await tx.execute(sql`alter table ${sql.raw(table)} drop constraint ${sql.raw(rule)}`);
      }
      const needed = await tx.execute<{ name: string; type: string }>(sql`select attname as name, format_type(atttypid, null) as type from pg_attribute
        where attrelid = ${table}::regclass and attnum > 0 and attnotnull and not atthasdef and not attisdropped`);
      const row: Record<string, unknown> = {};
      for (const { name, type } of needed) row[name] = /uuid/.test(type) ? randomUUID() : /json/.test(type) ? {} : /int|numeric/.test(type) ? 1
        : /bool/.test(type) ? false : /time/.test(type) ? new Date().toISOString() : randomUUID();
      Object.assign(row, given);
      await tx.execute(sql`insert into ${sql.raw(table)} (${sql.raw(Object.keys(row).map((key) => `"${key}"`).join(", "))})
        select ${sql.raw(Object.keys(row).map((key) => `r."${key}"`).join(", "))} from jsonb_populate_record(null::${sql.raw(table)}, ${JSON.stringify(row)}::jsonb) r`);
    });
  }

  /** Opens every encrypted value of the database with one key alone, and counts them by table. */
  async function openAll(key: string) {
    const tables = await place.db.execute<{ name: string; row: string }>(sql`select distinct c.oid::regclass::text as name from pg_class c
      join pg_attribute a on a.attrelid = c.oid where c.relnamespace = 'public'::regnamespace and c.relkind = 'r' and a.atttypid = 'jsonb'::regtype and a.attnum > 0`);
    const one = cipher(key), counts: Record<string, number> = {}, plain: string[] = [];
    for (const { name: table } of tables) {
      for (const { row } of await place.db.execute<{ row: unknown }>(sql`select to_jsonb(t) as row from ${sql.raw(table)} t where to_jsonb(t)::text like '%local_encrypted_v1%'`)) {
        for (const material of materials(row)) { plain.push(one.decrypt(material)); counts[table] = (counts[table] ?? 0) + 1; }
      }
    }
    return { counts, plain: plain.sort() };
  }

  it("keeps every value readable from the first step to the last, stopped in the middle and gone back once", async () => {
    // Before: one key, and values without the name of a key, as servers from before this version stored them.
    const before = cipher(OLD);
    const tracePurpose = "provider-trace:made-up/run/aa";
    const traceSecret = deriveLocalEncryptedInstanceSecret(tracePurpose);
    const seal = (text: string) => { const { keyId: _keyId, ...rest } = before.encrypt(text); return rest; };
    const planted: string[] = [];
    const value = (text = randomUUID() as string) => { planted.push(text); return seal(text); };
    await plant("company_secret_proposals", { kind: "secret", value_ciphertext: value() });
    for (const table of ["agent_identity_keys", "company_workload_identity_keys", "primary_agent_link_signing_keys"]) {
      await plant(table, { private_key_material: value() });
    }
    await plant("agent_setup_progress", { encrypted_oauth_client: value() });
    await plant("google_pending_revocations", { token_material: { ...value(), brokerId: "plugin:made-up.broker" } });
    await plant("mcp_event_subscriptions", { delivery_material: value() });
    await plant("native_harness_backups", { reference: { schema: "s", material: value() } });
    await plant("native_provider_artifacts", { reference: { material: value() } });
    await plant("execution_workspace_snapshots", { key: value(), metadata: { uploads: [{ key: value() }, { key: value() }] } });
    await plant("execution_workspaces", { metadata: { gitCacheRestoration: { restorePoint: { key: value() }, contents: { settings: { material: value() } } } } });
    await plant("chat_actions", { result: { openingProof: { version: 1, material: value() }, terminalIntent: { encryptedEvidence: value() } } });
    await plant("chat_teams_file_transfers", { private_state: { binding: value() } });
    const run = randomUUID();
    await plant("heartbeat_runs", { id: run, status: "succeeded", context_snapshot: { count: 0, big: 12345678901234567890n.toString(), paperclipSecretRedactions: [{ material: value() }] },
      result_json: { apiToolReceipts: { "a.b/c": { encryptedResult: value(), resultRef: "first" } },
        scriptToolReceipts: { failure: { encryptedError: value(), state: "failed" } }, nativeRuntimeResponses: { k: { sealedResolution: value() } } } });
    // Compare the original JSON in PostgreSQL, removing ONLY the fields that must change to rotate a direct envelope.
    await place.db.execute(sql`update heartbeat_runs set result_json = result_json || '{"note":90071992547409931234}'::jsonb where id = ${run}`);
    const unchanged = async () => (await place.db.execute<{ record: string }>(sql`
      select (jsonb_build_array(company_id, agent_id, status, updated_at,
        result_json #- '{apiToolReceipts,a.b/c,encryptedResult}' #- '{nativeRuntimeResponses,k,sealedResolution}' #- '{scriptToolReceipts,failure,encryptedError}'))::text as record
      from heartbeat_runs where id = ${run}`))[0]!.record;
    const heavy = randomUUID(), owner = randomUUID();
    for (let part = 0; part < 200; part += 1) await plant("native_runner_checkpoints", { company_id: owner, run_id: heavy, part: `part-${part}`, material: value(randomBytes(12_000).toString("base64")) });
    // Everything rests, but for one work folder whose save is under way (its snapshot is pending).
    for (const table of ["company_secret_proposals", "agent_setup_progress", "mcp_event_subscriptions", "native_harness_backups", "native_provider_artifacts",
      "execution_workspace_snapshots", "execution_workspaces", "chat_actions", "chat_teams_file_transfers", "heartbeat_runs"]) {
      await place.db.execute(sql`do $$ begin if exists (select 1 from pg_attribute where attrelid = ${sql.raw(`'${table}'`)}::regclass and attname = 'updated_at')
        then execute 'update ${sql.raw(table)} set updated_at = now() - interval ''1 hour'''; end if; end $$`);
    }

    const original = await unchanged();
    await place.db.execute(sql`create table others (v jsonb)`);
    await place.db.execute(sql`create role limited_operator login password 'made-up'`);
    await place.db.execute(sql`grant all on all tables in schema public to limited_operator`);
    await place.db.execute(sql`grant all on all sequences in schema public to limited_operator`);
    await place.db.execute(sql`revoke all on others from limited_operator`);
    const address = new URL(place.connectionString);
    address.username = "limited_operator";
    address.password = "made-up";
    limited = address.href;
    // A sign-in that this server saved on its own disk and has not settled yet.
    const recovery = join(place.home, "instances", "lost-master-key", "quota-credential-recovery", "company");
    await mkdir(recovery, { recursive: true });
    const journal = join(recovery, "grant.json"), signIn = JSON.stringify(seal("made-up sign-in"));
    await writeFile(journal, signIn, { mode: 0o600 });
    const unreadable = JSON.stringify(cipher(randomBytes(32).toString("base64")).encrypt("made-up unreadable"));
    await writeFile(join(recovery, "lost.json"), unreadable, { mode: 0o600 });

    // Step 1: the server gets the new key to read with. It still writes with the old one.
    const first = await place.start(keys(OLD, NEW));
    expect(first.started, first.output().slice(-3000)).toBe(true);
    const company = await first.api("POST", "/companies", { name: "Made-up company" });
    expect(company.status).toBe(201);
    const secrets = `/companies/${company.body.id}/secrets`;
    const store = async (server: typeof first, label: string) => {
      const answer = await server.api("POST", secrets, { name: label, value: `value of ${label}` });
      expect(answer.status, JSON.stringify(answer.body)).toBe(201);
      planted.push(`value of ${label}`);
    };
    const usedKey = async () => (await place.db.execute<{ key: string }>(sql`select material->>'keyId' as key from company_secret_versions order by created_at desc limit 1`))[0]!.key;
    // A turn with more encrypted results than one statement replaces.
    const agentId = randomUUID();
    await place.db.insert(agents).values({ id: agentId, companyId: company.body.id, name: "Made-up agent", adapterType: "process" });
    await place.db.insert(heartbeatRuns).values({ companyId: company.body.id, agentId, status: "succeeded", updatedAt: new Date(Date.now() - 3_600_000),
      resultJson: { apiToolReceipts: Object.fromEntries(Array.from({ length: 45 }, (_, i) => [`call-${i}`, { encryptedResult: value() }])) } });
    const other = await first.api("POST", "/companies", { name: "Other made-up company" });
    expect(other.status).toBe(201);
    const otherPath = `/companies/${other.body.id}/secrets`;
    expect((await first.api("POST", otherPath, { name: "ONE", value: "not the first company's value" })).status).toBe(201);
    planted.push("not the first company's value");
    await store(first, "ONE");
    expect(await usedKey()).toBe(name(OLD));

    // Step 2: a second server writes with the new key while the first is still at work with the old one.
    const second = await place.start(keys(NEW, OLD));
    expect(second.started, second.output().slice(-3000)).toBe(true);
    await store(second, "TWO");
    expect(await usedKey()).toBe(name(NEW));
    await store(first, "THREE");
    // As long as one server writes with the old key, the program does not begin.
    expect((await done(program(keys(NEW, OLD), "encrypt-again"), 1)).refused).toBe("other_or_unknown_writers: 1");
    await first.stop();
    // An idle server of an older release has no note and a lapsed lease. Its open connection gives it away, or its dispatch lease.
    const silent = randomUUID();
    const idle = createDb(place.connectionString, { applicationName: `paperclip:${silent}`, maxConnections: 1 });
    await idle.execute(sql`select 1`);
    expect((await done(program(keys(NEW, OLD), "encrypt-again"), 1)).refused).toBe("other_or_unknown_writers: 1");
    await idle.$client.end({ timeout: 5 });
    await plant("controller_instances", { boot_id: silent, lease_expires_at: new Date(0).toISOString(), dispatching_at: new Date().toISOString(),
      dispatch_lease_expires_at: new Date(Date.now() + 600_000).toISOString() });
    expect((await done(program(keys(NEW, OLD), "encrypt-again"), 1)).refused).toBe("other_or_unknown_writers: 1");
    await place.db.execute(sql`delete from controller_instances where boot_id = ${silent}`);
    // A role that may not change one of our tables would leave its values out. It is refused instead.
    await place.db.execute(sql`revoke update on agent_identity_keys from limited_operator`);
    expect((await done(program(keys(NEW, OLD), "count"), 1)).refused).toContain("missing_table_or_permission");
    await place.db.execute(sql`grant update on agent_identity_keys to limited_operator`);
    // A server that has only one of the two does not start any more.
    for (const only of [OLD, NEW]) {
      const refused = await place.start(keys(only));
      expect(refused.started).toBe(false);
      expect(refused.output()).toContain("Refusing to start");
      expect(refused.output()).toContain(name(only === OLD ? NEW : OLD));
    }

    const bad = await done(program(keys(NEW, OLD), "accept-key"), 1);
    expect(bad.refused).toBe("unknown_command");
    await place.db.execute(sql`update execution_workspaces set metadata = metadata || '{"remoteWorkspaceMigration":{"state":"reserved"}}'::jsonb`);
    const interrupted = await done(program(keys(NEW, OLD), "encrypt-again"), 1);
    expect(interrupted.refused).toContain("workspace_import_in_progress_or_interrupted: 1");
    expect((await place.db.execute(sql`select 1 from secrets_master_keys where progress is not null`))).toHaveLength(0);
    await place.db.execute(sql`update execution_workspaces set metadata = metadata - 'remoteWorkspaceMigration'`);
    expect(await readFile(journal, "utf8") === signIn).toBe(true);

    // Step 3: the program, killed in the middle and started again, while the server and another writer go on.
    const total = (await done(program(keys(NEW, OLD), "count"))).stillOnAnotherKey as number;
    expect(total).toBeGreaterThan(200);
    let going = true, changes = 0;
    const writer = (async () => {
      while (going) {
        await place.db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot, '{count}', to_jsonb((context_snapshot->>'count')::int + 1)) where id = ${run}`);
        changes += 1;
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
    })();
    const killed = program(keys(NEW, OLD), "encrypt-again", "--quiet-minutes=0", "--megabytes-per-second=1");
    const onNew = async () => (await place.db.execute<{ n: number }>(sql`select count(*)::int as n from native_runner_checkpoints where material->>'keyId' = ${name(NEW)}`))[0]!.n;
    await vi.waitFor(async () => expect(await onNew(), killed.output()).toBeGreaterThan(0), { timeout: 60_000, interval: 20 });
    killed.child.kill("SIGKILL");
    await killed.ended;
    const halfway = await onNew();
    expect(halfway).toBeLessThan(200);
    await store(second, "FOUR");
    const rest = program(keys(NEW, OLD), "encrypt-again", "--quiet-minutes=0", "--megabytes-per-second=0");
    await rest.ended;
    expect(rest.output()).not.toContain("Error");
    const restResult = rest.last();
    expect(restResult.encryptedAgain).toBeLessThan(total - halfway + 1);
    going = false;
    await writer;
    // A save under way compares its values as a whole, so its row stays as it is until the save has ended.
    expect((await done(program(keys(NEW, OLD), "encrypt-again", "--quiet-minutes=0", "--megabytes-per-second=0"), 3)).leftForLater).toBe(1);
    expect((await done(program(keys(NEW, OLD), "count"))).stillOnAnotherKey).toBe(3);
    await place.db.execute(sql`update execution_workspace_snapshots set status = 'committed'`);
    await done(program(keys(NEW, OLD), "encrypt-again", "--quiet-minutes=0", "--megabytes-per-second=0"));
    expect((await done(program(keys(NEW, OLD), "count"))).stillOnAnotherKey).toBe(0);
    // Work that had read a row before the change can still write its old value back after everything was done.
    await plant("company_secret_proposals", { kind: "secret", value_ciphertext: value("written back late") });
    expect((await done(program(keys(NEW, OLD), "count"))).stillOnAnotherKey).toBe(1);
    expect((await done(program(keys(NEW, OLD), "encrypt-again", "--quiet-minutes=0", "--megabytes-per-second=0"))).encryptedAgain).toBe(1);
    expect((await done(program(keys(NEW, OLD), "count"))).stillOnAnotherKey).toBe(0);
    expect((await openAll(NEW)).plain).toEqual([...planted].sort());
    const [otherRow] = await place.db.execute<{ material: Material }>(sql`select v.material from company_secret_versions v
      join company_secrets s on s.id = v.secret_id where s.company_id = ${other.body.id} and s.name = 'ONE'`);
    expect(cipher(NEW).decrypt(otherRow!.material)).toBe("not the first company's value");
    const [kept] = await place.db.execute<{ context: Record<string, unknown> }>(sql`select context_snapshot as context from heartbeat_runs where id = ${run}`);
    expect(kept!.context).toMatchObject({ count: changes, big: "12345678901234567890" });

    // The way back, played once: the old key writes again, and the same program brings everything home to it.
    expect(await unchanged()).toBe(original);
    expect(await readFile(journal, "utf8") === signIn).toBe(true);
    await second.stop();
    const back = await place.start(keys(OLD, NEW));
    expect(back.started, back.output().slice(-3000)).toBe(true);
    await store(back, "FIVE");
    expect((await done(program(keys(NEW, OLD), "encrypt-again"), 1)).refused).toBe("writing_key_changed");
    await done(program(keys(OLD, NEW), "encrypt-again", "--quiet-minutes=0", "--megabytes-per-second=0"));
    expect((await openAll(OLD)).plain).toEqual([...planted].sort());
    await back.stop();

    // Forward again, and the last step. It refuses while one value or one turn still needs the old key.
    const before3 = await place.start(keys(NEW, OLD));
    expect(before3.started, before3.output().slice(-3000)).toBe(true);
    expect(await done(program(keys(NEW, OLD), "count"))).toMatchObject({ olderFiles: 1, unreadableFiles: 1 });
    expect((await done(program(keys(NEW, OLD), "retire"), 1)).refused).toBe("recovery_files_need_old_key: 1");
    expect(before3.output()).toContain("recovery_unreadable");
    expect(await readFile(journal, "utf8") === signIn).toBe(true);
    // Only the owner settles its journal. A fresh survey must now find the unrelated, unreadable one alone.
    await rm(journal);
    await before3.stop();
    const afterSettlement = await place.start(keys(NEW, OLD));
    expect(afterSettlement.started).toBe(true);
    const wrong = randomBytes(32).toString("base64");
    expect((await done(program(keys(NEW, wrong), "retire"), 1)).refused).toContain("wrong_or_missing_read_only_keys");
    expect((await done(program(keys(NEW, OLD), "retire"), 1)).refused).toContain("stored_values_need_old_key");
    await done(program(keys(NEW, OLD), "encrypt-again", "--quiet-minutes=0", "--megabytes-per-second=0"));
    // This server was running while values were replaced, so it can still hold an older one.
    expect((await done(program(keys(NEW, OLD), "retire"), 1)).refused).toContain("restart_servers_after_last_replacement");
    await afterSettlement.stop();
    const again = await place.start(keys(NEW, OLD));
    expect(again.started, again.output().slice(-3000)).toBe(true);
    expect(await done(program(keys(NEW, OLD), "count"))).toMatchObject({ olderFiles: 0, unreadableFiles: 1 });
    await plant("native_runner_checkpoints", { part: "moved", material: {}, updated_at: new Date(Date.now() - 86_400_000).toISOString() });
    expect((await done(program(keys(NEW, OLD), "retire"), 1)).refused).toContain("restore_moved_saved_states: 1");
    // A stale mover after the swap is just as dangerous. Never "fix" only its outer wrapper.
    const marker = { schema: "paperclip.native-runner-checkpoint-moved.v1", key: before.encrypt("made-up file key") };
    await place.db.execute(sql`update native_runner_checkpoints set updated_at = now(), material = ${JSON.stringify(marker)}::jsonb where part = 'moved'`);
    expect((await done(program(keys(NEW, OLD), "encrypt-again", "--quiet-minutes=0"))).encryptedAgain).toBe(0);
    expect((await done(program(keys(NEW, OLD), "retire"), 1)).refused).toContain("restore_moved_saved_states: 1");
    await place.db.execute(sql`delete from native_runner_checkpoints where part = 'moved'`);
    await place.db.execute(sql`update heartbeat_runs set status = 'running', started_at = now() - interval '1 day' where id = ${run}`);
    expect((await done(program(keys(NEW, OLD), "retire"), 1)).refused).toContain("running_turns_need_old_key: 1");
    await place.db.execute(sql`update heartbeat_runs set status = 'succeeded' where id = ${run}`);
    expect(await done(program(keys(NEW, OLD), "retire"))).toMatchObject({ retired: 1, unreadable: 0, unreadableFiles: 1 });
    await again.stop();

    // The new key alone is enough now, and the old one alone is not.
    expect((await place.start(keys(OLD))).started).toBe(false);
    // A late start with the retired key as the writing one would undo the change.
    const late = await place.start(keys(OLD, NEW));
    expect(late.started).toBe(false);
    expect(late.output()).toContain(`The secrets master key ${name(OLD)} was retired`);
    const [revocation] = await place.db.execute<{ broker: string }>(sql`select token_material->>'brokerId' as broker from google_pending_revocations`);
    expect(revocation!.broker).toBe("plugin:made-up.broker");
    const last = await place.start(keys(NEW));
    expect(last.started, last.output().slice(-3000)).toBe(true);
    await store(last, "SIX");
    const end = await openAll(NEW);
    // The retired key's derivation root is one more value, and no planted one.
    expect(end.counts.secrets_master_keys).toBe(1);
    expect(planted.every((text) => end.plain.includes(text))).toBe(true);
    expect(end.plain).toHaveLength(planted.length + 1);
    expect(await readFile(join(recovery, "lost.json"), "utf8") === unreadable).toBe(true);
    await last.stop();
    // Repeat startup registration in the test process with NEW alone, reading the actual sealed root.
    const close = await registerMasterKeysAtStartup(place.db);
    try {
      expect(deriveLocalEncryptedInstanceSecretsForReading(tracePurpose, { retired: true }).includes(traceSecret)).toBe(true);
      expect(deriveLocalEncryptedInstanceSecretsForReading(tracePurpose).includes(traceSecret)).toBe(false);
    } finally { await close(); setRetiredDerivationRoots([]); }
  }, 900_000);
});
