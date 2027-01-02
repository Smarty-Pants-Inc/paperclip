import { randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { readFile, rename } from "node:fs/promises";
import { join } from "node:path";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { nativeHarnessBackups, nativeRunnerCheckpoints } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { masterKeyInstance as instance } from "./helpers/master-key-instance.fork.js";

// Fork. The secrets master key seals stored secrets, saved run states and more. A server that lost it used to make a new
// one at the next write, and nothing sealed before could be opened any more. These tests start the real server as its own
// process on a real database, use it over HTTP, and take its key away. Nothing of ours is replaced by a stand-in.
const support = await getEmbeddedPostgresTestSupport();
// What sealed material looks like where it is stored; made-up bytes, since a refused start never opens it.
const sealed = () => ({ scheme: "local_encrypted_v1", iv: randomBytes(12).toString("base64"), tag: randomBytes(16).toString("base64"),
  ciphertext: randomBytes(32).toString("base64") });

describe.skipIf(!support.supported)("a server that lost its secrets master key", () => {
  let used: Awaited<ReturnType<typeof instance>>;
  let fresh: Awaited<ReturnType<typeof instance>>;
  beforeAll(async () => { used = await instance(); fresh = await instance(); }, 120_000);
  afterAll(async () => { await used?.dispose(); await fresh?.dispose(); }, 120_000);

  function expectRefused(server: Awaited<ReturnType<typeof fresh.start>>, keyFile: string) {
    expect(server.started).toBe(false);
    expect(server.exitCode).not.toBe(0);
    expect(server.output()).toContain("Refusing to start");
    expect(server.output()).toContain("Set PAPERCLIP_SECRETS_MASTER_KEY");
    expect(existsSync(keyFile)).toBe(false);
  }

  it("makes its key when it is new, never replaces it while it runs, and does not start again without it", async () => {
    const away = join(used.home, "key-put-away");
    const first = await used.start();
    expect(first.started, first.output().slice(-3000)).toBe(true);
    const company = await first.api("POST", "/companies", { name: "Made-up company" });
    expect(company.status).toBe(201);
    const secrets = `/companies/${company.body.id}/secrets`;
    expect((await first.api("POST", secrets, { name: "FIRST", value: "made-up value one" })).status).toBe(201);
    expect(existsSync(used.keyFile)).toBe(true);

    // The key goes away while the server runs.
    await rename(used.keyFile, away);
    const refused = await first.api("POST", secrets, { name: "SECOND", value: "made-up value two" });
    expect(refused.status, JSON.stringify(refused.body)).toBe(503);
    // The refusal says why, and what puts it right.
    expect(refused.body.error).toContain("master key is missing");
    expect(refused.body.error).toContain("PAPERCLIP_SECRETS_MASTER_KEY");
    expect(existsSync(used.keyFile)).toBe(false);
    const health = await first.api("GET", `/companies/${company.body.id}/secret-providers/health`);
    expect(health.body.providers.find((row: { provider: string }) => row.provider === "local_encrypted").status).toBe("error");
    // With the same file back, the running server goes on. Nothing of the refused write was kept, so its name is free.
    await rename(away, used.keyFile);
    expect((await first.api("POST", secrets, { name: "SECOND", value: "made-up value two" })).status).toBe(201);
    await rename(used.keyFile, away);
    await first.stop();

    expectRefused(await used.start(), used.keyFile);

    // The same key, now in the setting: the server starts, and makes no file beside it.
    const back = await used.start({ PAPERCLIP_SECRETS_MASTER_KEY: await readFile(away, "utf8") });
    expect(back.started, back.output().slice(-3000)).toBe(true);
    expect((await back.api("POST", secrets, { name: "THIRD", value: "made-up value three" })).status).toBe(201);
    expect(existsSync(used.keyFile)).toBe(false);
    await back.stop();
  }, 600_000);

  it("refuses when a saved run state is the only sealed row, or sealed material lies deeper in a record", async () => {
    const saved = await fresh.db.transaction(async (tx) => {
      // The row alone matters here, not the run it belongs to.
      await tx.execute(sql`set local session_replication_role = replica`);
      return tx.insert(nativeRunnerCheckpoints).values({ companyId: randomUUID(), runId: randomUUID(), issueId: randomUUID(),
        part: "header", material: sealed() }).returning({ runId: nativeRunnerCheckpoints.runId });
    });
    expect(saved).toHaveLength(1);
    expectRefused(await fresh.start(), fresh.keyFile);

    await fresh.db.delete(nativeRunnerCheckpoints);
    await fresh.db.insert(nativeHarnessBackups).values({ companyId: randomUUID(), issueId: randomUUID(), runId: randomUUID(),
      scopeDigest: "made-up", manifestSha256: "made-up", reference: { objectKey: "made-up", material: sealed() } });
    expectRefused(await fresh.start(), fresh.keyFile);

    // A stored run trace in the middle of its move, and nothing else.
    const trace = randomUUID();
    await fresh.db.transaction(async (tx) => {
      await tx.execute(sql`set local session_replication_role = replica`);
      await tx.execute(sql`delete from native_harness_backups`);
      await tx.execute(sql`insert into provider_trace_records (id, company_id, run_id, provider, trace_ref, requested_by, expires_at)
        values (${trace}, gen_random_uuid(), gen_random_uuid(), 'made-up', 's3-import-v1:company/run/aa.ndjson', 'test', now())`);
    });
    expectRefused(await fresh.start(), fresh.keyFile);
    await fresh.db.execute(sql`delete from provider_trace_records where id = ${trace}`);

    // With nothing sealed left, the same database is a new instance's again.
    await fresh.db.delete(nativeHarnessBackups);
    const server = await fresh.start();
    expect(server.started, server.output().slice(-3000)).toBe(true);
    expect(existsSync(fresh.keyFile)).toBe(true);
    await server.stop();
  }, 600_000);
});
