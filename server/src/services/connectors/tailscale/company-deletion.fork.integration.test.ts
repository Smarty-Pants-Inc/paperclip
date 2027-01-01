// test-budget:allow-standalone-db: real daemon processes behind process-wide settings, and a trigger on the companies table
// Deleting a company stops its Tailscale daemon, and only its own. A company whose credentials were read is refused: then
// its daemon and its sign-in go on. Upstream's four cases in connections.test.ts delete a company with such reads on record.
// Real here: the delete route, the vault, the connection service, the network manager and its processes.
// Stand-ins: the two Tailscale programs and the broker that hands out the sign-in.
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { companies, companyMemberships, companySecrets, createDb, secretAccessEvents, tailscaleConnections, type Db } from "@paperclipai/db";
import { boardHttp } from "../../../__tests__/helpers/authenticated-routes.fork.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "../../../__tests__/helpers/isolated-test-home.js";
import { companyRoutes } from "../../../routes/companies.js";
import type { PaperclipCloudConnector } from "../../paperclip-cloud-connector.js";
import { tailscaleConnectionService } from "./connections.js";
import { tailscaleNetworks } from "./network.js";

const DAEMON = `#!/usr/bin/env node
const fs = require('node:fs'), path = require('node:path');
const socket = process.argv.find(arg => arg.startsWith('--socket=')).slice('--socket='.length);
fs.writeFileSync(path.join(path.dirname(socket), 'pid'), String(process.pid));
process.on('SIGTERM', () => process.exit(0));
setInterval(() => {}, 1000);
`;
const cli = (calls: string) => `#!/usr/bin/env node
const fs = require('node:fs'), path = require('node:path');
const args = process.argv.slice(2), dir = path.dirname(args[0].slice('--socket='.length)), state = path.join(dir, 'state');
if (!fs.existsSync(path.join(dir, 'pid'))) process.exit(4);
if (args[1] === 'up') {
  const host = args.find(arg => arg.startsWith('--hostname=')).slice('--hostname='.length);
  fs.appendFileSync(${JSON.stringify(calls)}, JSON.stringify({ host, dir, pid: Number(fs.readFileSync(path.join(dir, 'pid'), 'utf8')) }) + '\\n');
  if (!fs.existsSync(state)) fs.writeFileSync(state, JSON.stringify({ MachineKey: 'fixture-node-state' }));
} else if (args[1] === 'status') console.log(JSON.stringify({ BackendState: fs.existsSync(state) ? 'Running' : 'NeedsLogin' }));
`;

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("the Tailscale daemon of a company that is deleted", () => {
  let db: Db;
  let cleanup: (() => Promise<void>) | undefined;
  let home: ReturnType<typeof createIsolatedTestHome>;
  let dir: string;
  let service: ReturnType<typeof tailscaleConnectionService>;
  const states: string[] = [];
  const claim = vi.fn();

  beforeAll(async () => {
    home = createIsolatedTestHome();
    dir = await fs.mkdtemp(path.join(tmpdir(), "tailscale-deletion-"));
    await fs.writeFile(path.join(dir, "tailscaled"), DAEMON, { mode: 0o700 });
    await fs.writeFile(path.join(dir, "tailscale"), cli(path.join(dir, "ups")), { mode: 0o700 });
    for (const [name, value] of Object.entries({
      PAPERCLIP_HOME: home.home, PAPERCLIP_INSTANCE_ID: "tailscale-deletion-fixture", PAPERCLIP_SECRETS_PROVIDER: "local_encrypted",
      PAPERCLIP_SECRETS_MASTER_KEY: "a".repeat(64), PAPERCLIP_TAILSCALED: path.join(dir, "tailscaled"), PAPERCLIP_TAILSCALE_CLI: path.join(dir, "tailscale"),
    })) vi.stubEnv(name, value);
    const started = await startEmbeddedPostgresTestDatabase("tailscale-company-deletion-");
    cleanup = started.cleanup;
    db = createDb(started.connectionString);
    service = tailscaleConnectionService(db, { connector: () => ({
      startAuthorization: async (input: { returnState: string }) => {
        states.push(input.returnState);
        return { authorizationUrl: "https://login.tailscale.com/a/fixture", expiresAt: new Date(Date.now() + 600_000).toISOString() };
      },
      claim,
    }) as unknown as PaperclipCloudConnector });
  });
  afterEach(async () => {
    await tailscaleNetworks.close();
    await db.execute(sql`drop trigger if exists refuse_company_row on companies`);
    await db.execute(sql`drop function if exists refuse_company_row()`);
  });
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await cleanup?.();
    vi.unstubAllEnvs();
    home?.cleanup();
    if (dir) await fs.rm(dir, { recursive: true, force: true });
  });

  const grant = () => ({ accessToken: "tskey-auth-fixture", accessTokenExpiresAt: new Date(Date.now() + 60_000).toISOString() });
  async function company() {
    const id = randomUUID(), userId = randomUUID();
    await db.insert(companies).values({ id, name: "Tailscale fixture", issuePrefix: `T${id.slice(0, 7).toUpperCase()}` });
    await db.insert(companyMemberships).values({ companyId: id, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    const http = await boardHttp(db, userId, companyRoutes(db));
    return {
      id, remove: () => http.delete(`/api/${id}`),
      async begin(connectionId?: string) {
        const { connection } = await service.start({
          companyId: id, userId, name: "Home tailnet", connectionId, returnUri: "http://localhost:3100/api/tools/oauth/tailscale/callback",
        });
        const state = states.at(-1)!;
        return { connectionId: connection.id, complete: () => service.complete({ state, userId, claimId: randomUUID(), authorizeCompany: () => undefined }) };
      },
    };
  }
  type Company = Awaited<ReturnType<typeof company>>;
  const connections = (row: Company) => db.select().from(tailscaleConnections).where(eq(tailscaleConnections.companyId, row.id));
  const secrets = (row: Company) => db.select().from(companySecrets).where(eq(companySecrets.companyId, row.id));
  const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };
  async function ups() {
    const log = await fs.readFile(path.join(dir, "ups"), "utf8").catch(() => "");
    return log.trim().split("\n").filter(Boolean).map(line => JSON.parse(line) as { host: string; dir: string; pid: number });
  }
  async function daemon(secretId: string) {
    const started = (await ups()).filter(up => up.host === `paperclip-${secretId.replaceAll("-", "").slice(-16)}`);
    expect(started).toHaveLength(1);
    return started[0]!;
  }
  /** A signed-in connector with its running daemon. */
  async function connect(row: Company) {
    claim.mockImplementation(async () => grant());
    const sign = await row.begin();
    expect(await sign.complete()).toMatchObject({ status: "connected" });
    const connection = await service.get(row.id, sign.connectionId);
    const running = await daemon(connection.secretId!);
    expect(alive(running.pid)).toBe(true);
    return { connection, running };
  }
  // Each sign-in reads its credential, which is put on record, and a company with such a record is refused. To reach the
  // cleanup of a connected company, the fixture takes the record away.
  const withoutReads = (row: Company) => db.delete(secretAccessEvents).where(eq(secretAccessEvents.companyId, row.id));
  const expectRefused = (response: { status: number; body: { code?: string; error?: string } }) => {
    expect([response.status, response.body.code]).toEqual([409, "company_records_retained"]);
    expect(response.body.error).toContain("credential access audit records");
  };
  /** A sign-in that waits at the broker until it is released. */
  async function signInAtTheBroker(row: Company, connectionId?: string) {
    let release!: () => void, entered!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const waiting = new Promise<void>(resolve => { entered = resolve; });
    claim.mockImplementationOnce(async () => { entered(); await gate; return grant(); });
    const sign = await row.begin(connectionId);
    const outcome = sign.complete().then(value => ({ value, error: null }), error => ({ value: null, error }));
    await Promise.race([waiting, outcome.then(() => { throw new Error("The sign-in ended before it reached the broker"); })]);
    return { connectionId: sign.connectionId, finish: async () => { release(); return outcome; } };
  }

  it.each(["connected", "disconnected"] as const)("removes a %s connector with its company and stops only that company's daemon", async status => {
    const deleted = await company(), other = await company();
    const gone = await connect(deleted), kept = await connect(other);
    if (status === "disconnected") await service.disconnect(deleted.id, gone.connection.id);
    // The daemon would save this on its way out. A deleted company must not get a new secret from it.
    else await fs.writeFile(path.join(gone.running.dir, "state"), JSON.stringify({ MachineKey: "fixture-late-node-state" }));
    await withoutReads(deleted);

    expect((await deleted.remove()).status).toBe(200);
    expect(alive(gone.running.pid)).toBe(false);
    await expect(fs.stat(gone.running.dir)).rejects.toMatchObject({ code: "ENOENT" });
    expect(await connections(deleted)).toEqual([]);
    expect(await secrets(deleted)).toEqual([]);

    expect(alive(kept.running.pid)).toBe(true);
    expect(await connections(other)).toEqual([kept.connection]);
  });

  it("refuses to delete a company whose credential was read, and leaves its daemon running", async () => {
    const row = await company();
    const { connection, running } = await connect(row);
    const before = await secrets(row);

    expectRefused(await row.remove());
    expect(alive(running.pid)).toBe(true);
    expect(await connections(row)).toEqual([connection]);
    expect(await secrets(row)).toEqual(before);
    expect(await db.select({ status: companies.status }).from(companies).where(eq(companies.id, row.id))).toEqual([{ status: "active" }]);
  });

  it("does not stop the daemon when the deletion rolls back, and stops it when the deletion is repeated", async () => {
    const row = await company();
    const { connection, running } = await connect(row);
    await withoutReads(row);
    // The last statement of the deletion fails in the database, after the connector's row is gone in that transaction.
    await db.execute(sql.raw(`create function refuse_company_row() returns trigger language plpgsql as $$
      begin raise exception 'this company row stays'; end $$`));
    await db.execute(sql.raw(`create trigger refuse_company_row before delete on companies for each row
      when (old.id = '${row.id}') execute function refuse_company_row()`));

    expect((await row.remove()).status).toBe(500);
    expect(alive(running.pid)).toBe(true);
    expect(await connections(row)).toEqual([connection]);
    expect((await secrets(row)).map(secret => secret.id)).toContain(connection.secretId);

    await db.execute(sql`drop trigger refuse_company_row on companies`);
    expect((await row.remove()).status).toBe(200);
    expect(alive(running.pid)).toBe(false);
  });

  it("cancels the first sign-in of a company that is deleted while the broker still works on it", async () => {
    const row = await company();
    const sign = await signInAtTheBroker(row);
    const before = await ups();

    expect((await row.remove()).status).toBe(200);
    expect(await sign.finish()).toMatchObject({ value: null, error: { status: 422, details: { code: "tailscale_authorization_cancelled" } } });
    expect(await ups()).toEqual(before);
    expect(await secrets(row)).toEqual([]);
    expect(await connections(row)).toEqual([]);
  });

  it("cancels a repeated sign-in of a deleted company and stops the daemon it had", async () => {
    const row = await company();
    const { connection, running } = await connect(row);
    const sign = await signInAtTheBroker(row, connection.id);
    await withoutReads(row);
    const before = await ups();

    expect((await row.remove()).status).toBe(200);
    expect(await sign.finish()).toMatchObject({ value: null, error: { status: 422, details: { code: "tailscale_authorization_cancelled" } } });
    expect(alive(running.pid)).toBe(false);
    expect(await ups()).toEqual(before);
    expect(await secrets(row)).toEqual([]);
  });

  it("finishes a repeated sign-in when the deletion is refused", async () => {
    const row = await company();
    const { connection, running } = await connect(row);
    const sign = await signInAtTheBroker(row, connection.id);

    expectRefused(await row.remove());
    expect(alive(running.pid)).toBe(true);
    expect(await sign.finish()).toMatchObject({ value: { id: connection.id, status: "connected" }, error: null });
    const renewed = await service.get(row.id, connection.id);
    expect(renewed.secretId).not.toBe(connection.secretId);
    expect(alive((await daemon(renewed.secretId!)).pid)).toBe(true);
    expect(alive(running.pid)).toBe(false);
  });
});
