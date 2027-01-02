import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// An SSH key pasted into an environment is saved as a secret that was made for that environment. When a new key replaces
// it, the old secret goes. No other secret may go that way: not one that a request names, not one that somebody picked
// for the environment, and none when the save fails. The real server runs as its own process; the instance admin signs in
// and sends what the browser sends.

describe("the SSH key that was made for an environment", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let server: ServerProcess;
  let ada: Awaited<ReturnType<typeof signUp>>;
  let companyId = "";
  let otherCompanyId = "";

  const send = (method: string, path: string, body?: unknown) => server.api(ada.cookie, method, path, body);
  const ok = async (answer: ReturnType<typeof send>) => {
    const { status, body } = await answer;
    expect(status, JSON.stringify(body)).toBeLessThan(300);
    return body;
  };
  const uniqueName = (name: string) => `${name} ${randomUUID().slice(0, 8)}`;
  const computer = async (config: Record<string, unknown> = {}) => (await ok(send("POST", `/companies/${companyId}/environments`, {
    name: uniqueName("Computer"), driver: "ssh", config: { host: "host.example.test", username: "worker", remoteWorkspacePath: "/work", ...config } }))).id as string;
  const change = (id: string, body: unknown) => send("PATCH", `/environments/${id}?companyId=${companyId}`, body);
  const paste = (id: string, privateKey: string) => ok(change(id, { config: { privateKey } }));
  const pick = (id: string, secretId: string) => ok(change(id, { config: { privateKeySecretRef: { type: "secret_ref", secretId, version: "latest" } } }));
  const keyOf = async (id: string) => (await ok(send("GET", `/environments/${id}/secret-refs`))).refs[0]?.secretId as string;
  const secretOf = async (company: string) =>
    (await ok(send("POST", `/companies/${company}/secrets`, { name: uniqueName("KEY"), value: "example-value" }))).id as string;
  const secretsOf = async (company: string) =>
    ((await ok(send("GET", `/companies/${company}/secrets`))) as unknown as Array<{ id: string }>).map((row) => row.id);

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "environment-own-key-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-environment-own-key-");
    server = await startServerProcess(database.connectionString, home, await freePort());
    ada = await signUp(server, "ada");
    await ok(send("POST", "/bootstrap/claim", {}));
    companyId = (await ok(send("POST", "/companies", { name: "Example company" }))).id;
    otherCompanyId = (await ok(send("POST", "/companies", { name: "Another company" }))).id;
  }, 2 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await database?.cleanup();
    if (home) removeTestHome(home); // Skill folders in it are sealed read-only.
  }, 60_000);

  it("K1 leaves a secret that was picked for the environment, when a pasted key replaces it", async () => {
    for (const company of [companyId, otherCompanyId]) {
      const picked = await secretOf(company);
      const environmentId = await computer();
      await pick(environmentId, picked);
      expect(await keyOf(environmentId)).toBe(picked);
      await paste(environmentId, "a-new-key");
      expect(await keyOf(environmentId)).not.toBe(picked);
      expect.soft(await secretsOf(company)).toContain(picked);
    }
  }, 60_000);

  it("K2 leaves a key that another environment uses, and one that was made for another environment", async () => {
    const [first, second] = [await computer({ privateKey: "first-key" }), await computer()];
    const shared = await keyOf(first);
    await pick(second, shared);
    await paste(first, "second-key");
    expect.soft(await secretsOf(companyId)).toContain(shared);
    expect(await keyOf(second)).toBe(shared);
    await paste(second, "third-key");
    expect(await keyOf(second)).not.toBe(shared);
    expect.soft(await secretsOf(companyId)).toContain(shared);
  }, 60_000);

  it("K3 removes the replaced key only once the save has worked, also after a new name and from before the mark", async () => {
    const [environmentId, taken] = [await computer({ privateKey: "first-key" }), uniqueName("Taken")];
    const first = await keyOf(environmentId);
    await ok(send("POST", `/companies/${companyId}/environments`, { name: taken, driver: "ssh", config: { host: "host.example.test", username: "worker", remoteWorkspacePath: "/work" } }));
    // Another environment has this name, so the save fails, and the environment keeps its key.
    expect((await change(environmentId, { name: taken, config: { privateKey: "second-key" } })).status).toBe(409);
    expect.soft(await secretsOf(companyId)).toContain(first);
    expect(await keyOf(environmentId)).toBe(first);

    await ok(change(environmentId, { name: uniqueName("Renamed") }));
    await paste(environmentId, "third-key");
    expect(await secretsOf(companyId)).not.toContain(first);

    // A key that an earlier version of the server made carries no mark.
    const unmarked = await computer({ privateKey: "first-key" });
    const old = await keyOf(unmarked);
    const db = createDb(database.connectionString);
    try { await db.execute(sql`update company_secrets set provider_metadata = null where id = ${old}`); } finally { await db.$client.end(); }
    await paste(unmarked, "second-key");
    expect(await secretsOf(companyId)).not.toContain(old);
  }, 60_000);

  it("K4 deletes with an environment only the key that was made for it", async () => {
    const remove = (id: string) => ok(send("DELETE", `/environments/${id}`));
    // Picked for the environment: the own company's secret, another company's, a person's own, and another environment's key.
    const definitionId = (await ok(send("POST", `/companies/${companyId}/user-secret-definitions`, { key: `OWN_${randomUUID().slice(0, 8)}`, name: "Own token" }))).id;
    const own = (await ok(send("POST", `/companies/${companyId}/me/user-secrets`, { definitionId, value: "a-persons-own" }))).id as string;
    const maker = await computer({ privateKey: "first-key" });
    const shared = await keyOf(maker);
    const [ours, theirs] = [await secretOf(companyId), await secretOf(otherCompanyId)];
    for (const picked of [ours, theirs, own, shared]) {
      const environmentId = await computer();
      await pick(environmentId, picked);
      await remove(environmentId);
    }
    expect.soft(await secretsOf(companyId)).toContain(ours);
    expect.soft(await secretsOf(otherCompanyId)).toContain(theirs);
    expect.soft(JSON.stringify(await ok(send("GET", `/companies/${companyId}/me/user-secrets`)))).toContain(own);
    expect.soft(await secretsOf(companyId)).toContain(shared);

    // A key that was made for the environment goes with it, as today, also after a new name.
    const environmentId = await computer({ privateKey: "its-own-key" });
    const its = await keyOf(environmentId);
    await ok(change(environmentId, { name: uniqueName("Renamed") }));
    await remove(environmentId);
    expect.soft(await secretsOf(companyId)).not.toContain(its);
    // But not while another environment uses it.
    const [lender, borrower] = [await computer({ privateKey: "a-lent-key" }), await computer()];
    const lent = await keyOf(lender);
    await pick(borrower, lent);
    await remove(lender);
    expect.soft(await secretsOf(companyId)).toContain(lent);
    // The key of a pairing is made just before its environment is saved; it goes with it, as today, if nothing else uses it.
    const paired = (await ok(send("POST", `/companies/${companyId}/secrets`, { name: `Tailscale SSH ${randomUUID()}`, value: "a-pairing-key", providerMetadata: { sshPublicKey: "ssh-ed25519 AAAA example" } }))).id as string;
    const pairedComputer = await computer();
    await pick(pairedComputer, paired);
    await remove(pairedComputer);
    expect.soft(await secretsOf(companyId)).not.toContain(paired);
  }, 60_000);

  it("K5 knows a secret again when its id was sent in capital letters", async () => {
    const remove = (id: string) => ok(send("DELETE", `/environments/${id}`));
    const definitionId = (await ok(send("POST", `/companies/${companyId}/user-secret-definitions`, { key: `OWN_${randomUUID().slice(0, 8)}`, name: "Own token" }))).id;
    const own = (await ok(send("POST", `/companies/${companyId}/me/user-secrets`, { definitionId, value: "a-persons-own" }))).id as string;
    const [ours, theirs] = [await secretOf(companyId), await secretOf(otherCompanyId)];
    for (const picked of [ours, theirs, own]) {
      const environmentId = await computer();
      await pick(environmentId, picked.toUpperCase());
      await remove(environmentId);
    }
    expect.soft(await secretsOf(companyId), "the own company's").toContain(ours);
    expect.soft(await secretsOf(otherCompanyId), "another company's").toContain(theirs);
    expect.soft(JSON.stringify(await ok(send("GET", `/companies/${companyId}/me/user-secrets`))), "a person's own").toContain(own);

    // Another environment names the key in capitals, in a field that is not in the list of uses.
    for (const goes of [remove, (id: string) => paste(id, "second-key")]) {
      const lender = await computer({ privateKey: "a-lent-key" });
      const lent = await keyOf(lender);
      await computer({ tailscaleAuthKeySecretRef: { type: "secret_ref", secretId: lent.toUpperCase(), version: "latest" } });
      await goes(lender);
      expect.soft(await secretsOf(companyId), "a key that another environment names").toContain(lent);
    }

    // The key that was made for the environment still goes, also when a request named it in capitals since.
    for (const goes of [remove, (id: string) => paste(id, "second-key")]) {
      const environmentId = await computer({ privateKey: "its-own-key" });
      const its = await keyOf(environmentId);
      await pick(environmentId, its.toUpperCase());
      await goes(environmentId);
      expect.soft(await secretsOf(companyId), "the environment's own key").not.toContain(its);
    }
  }, 60_000);

  it("K6 leaves a key that an agent, a connection or another environment's variable uses", async () => {
    const use = (secretId: string) => ({ LENT_KEY: { type: "secret_ref", secretId, version: "latest" } });
    const byAgent = (secretId: string) => ok(send("POST", `/companies/${companyId}/agents`, { name: uniqueName("Helper"), role: "general", adapterType: "process",
      adapterConfig: { command: "true", env: use(secretId) }, runtimeConfig: { heartbeat: { enabled: false } } }));
    const byConnection = (secretId: string) => ok(send("POST", `/companies/${companyId}/tools/connections`, { name: uniqueName("Tools"), transport: "mcp_remote", status: "draft",
      config: { url: "https://1.1.1.1/mcp" }, credentialSecretRefs: [{ secretId, configPath: "credentials.authorization" }] }));
    const byVariable = async (secretId: string) => ok(change(await computer(), { envVars: use(secretId) }));
    for (const [who, borrow] of [["an agent", byAgent], ["a connection", byConnection], ["a variable", byVariable]] as const) {
      for (const goes of [(id: string) => ok(send("DELETE", `/environments/${id}`)), (id: string) => paste(id, "second-key")]) {
        const lender = await computer({ privateKey: "a-lent-key" });
        const lent = await keyOf(lender);
        await borrow(lent);
        await goes(lender);
        expect.soft(await secretsOf(companyId), who).toContain(lent);
      }
    }
  }, 60_000);

  it("K7 leaves a person's own secret, also one that looks like the key of the environment or of a pairing", async () => {
    for (const goes of [(id: string) => ok(send("DELETE", `/environments/${id}`)), (id: string) => paste(id, "a-new-key")]) {
      const name = uniqueName("Look-alike");
      for (const definition of [{ name: "environment-ssh-example", description: `Secret for ${name} private-key.` },
        { name: "Tailscale SSH example", providerMetadata: { sshPublicKey: "ssh-ed25519 AAAA example" } }]) {
        const definitionId = (await ok(send("POST", `/companies/${companyId}/user-secret-definitions`, { key: `OWN_${randomUUID().slice(0, 8)}`, ...definition }))).id;
        const own = (await ok(send("POST", `/companies/${companyId}/me/user-secrets`, { definitionId, value: "a-persons-own" }))).id as string;
        const environmentId = await computer();
        await ok(change(environmentId, { name }));
        await pick(environmentId, own);
        await goes(environmentId);
        expect.soft(JSON.stringify(await ok(send("GET", `/companies/${companyId}/me/user-secrets`))), definition.name).toContain(own);
        // The name is free again for the next one.
        await send("DELETE", `/environments/${environmentId}`);
      }
      // The same for a company's secret that only points to another vault: the key of an environment is never one.
      const linked = (await ok(send("POST", `/companies/${companyId}/secrets`, { name: uniqueName("environment-ssh-linked"), value: "example-value", description: `Secret for ${name} private-key.` }))).id as string;
      const db = createDb(database.connectionString);
      try { await db.execute(sql`update company_secrets set managed_mode = 'external_reference' where id = ${linked}`); } finally { await db.$client.end(); }
      const environmentId = await computer();
      await ok(change(environmentId, { name }));
      await pick(environmentId, linked);
      await goes(environmentId);
      expect.soft(await secretsOf(companyId), "a link").toContain(linked);
      await send("DELETE", `/environments/${environmentId}`);
    }
  }, 60_000);

  it("K8 leaves the old key when the request names another secret, or none, beside the pasted one", async () => {
    const other = await secretOf(companyId);
    for (const privateKeySecretRef of [null, { type: "secret_ref", secretId: other, version: "latest" }]) {
      const environmentId = await computer({ privateKey: "first-key" });
      const first = await keyOf(environmentId);
      await ok(change(environmentId, { config: { privateKey: "second-key", privateKeySecretRef } }));
      expect(await keyOf(environmentId)).not.toBe(first);
      expect.soft(await secretsOf(companyId)).toEqual(expect.arrayContaining([first, other]));
    }
  }, 60_000);

  it("K9 knows its own key again when a request, or the saved configuration, names it in capital letters", async () => {
    const environmentId = await computer({ privateKey: "first-key" });
    const first = await keyOf(environmentId);
    await ok(change(environmentId, { config: { privateKey: "second-key", privateKeySecretRef: { type: "secret_ref", secretId: first.toUpperCase(), version: "latest" } } }));
    expect.soft(await secretsOf(companyId), "replaced").not.toContain(first);

    const lender = await computer({ privateKey: "a-lent-key" });
    const lent = await keyOf(lender);
    await pick(lender, lent.toUpperCase());
    await computer({ tailscaleAuthKeySecretRef: { type: "secret_ref", secretId: lent, version: "latest" } });
    await paste(lender, "second-key");
    expect.soft(await secretsOf(companyId), "lent").toContain(lent);
  }, 60_000);
});
