import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companyMemberships, createDb, instanceUserRoles, joinRequests, principalPermissionGrants } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The real server, started as its own process in the authenticated mode. People sign up, join, lose their access and
// open invites through the server's own routes, each with their own session cookie.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const support = await getEmbeddedPostgresTestSupport();

type Person = { id: string; cookie: string; email: string; password: string };
type Reply = { status: number; body: any };

describe.skipIf(!support.supported)("a used invite and a person whose access an admin ended", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let child: ChildProcess | undefined;
  let exited = false;
  let origin = "";
  let owner: Person;
  let companyId: string;
  const output: string[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("used-invite-server-");
    db = createDb(database.connectionString);
    home = await mkdtemp(join(tmpdir(), "used-invite-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    origin = `http://127.0.0.1:${port}`;
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "used-invite",
        DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin, PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      },
    });
    child.once("exit", () => { exited = true; });
    await new Promise<void>((resolve, reject) => {
      const fail = (why: string) => reject(new Error(`${why}:\n${output.slice(-40).join("\n")}`));
      const timer = setTimeout(() => fail("Server not ready by the deadline"), 180_000);
      child!.once("exit", () => { clearTimeout(timer); fail("Server exited before it was ready"); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 300));
          if (output.length > 200) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
    owner = await signUp("Owner");
    await db.insert(instanceUserRoles).values({ userId: owner.id, role: "instance_admin" });
    const created = await api(owner, "POST", "/companies", { name: "Made-up company" });
    expect(created.status).toBe(201);
    companyId = created.body.id;
  }, 240_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 120_000);

  async function signUp(name: string): Promise<Person> {
    const email = `${name.toLowerCase()}-${randomUUID().slice(0, 6)}@example.test`, password = randomUUID();
    const response = await fetch(`${origin}/api/auth/sign-up/email`, { method: "POST", redirect: "manual",
      headers: { "content-type": "application/json", origin },
      body: JSON.stringify({ name, email, password }) });
    return session(response, { email, password });
  }

  async function session(response: Response, signIn: Pick<Person, "email" | "password">): Promise<Person> {
    expect(response.status).toBe(200);
    const body = await response.json() as { user: { id: string } };
    return { id: body.user.id, ...signIn, cookie: response.headers.getSetCookie().map(value => value.split(";")[0]).join("; ") };
  }

  /** The same person in a browser that has no session yet. */
  const signIn = async ({ email, password }: Person) => session(await fetch(`${origin}/api/auth/sign-in/email`, { method: "POST", redirect: "manual",
    headers: { "content-type": "application/json", origin }, body: JSON.stringify({ email, password }) }), { email, password });

  async function api(person: Person, method: string, path: string, body?: unknown): Promise<Reply> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { cookie: person.cookie, origin, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: response.status, body: await response.json().catch(() => null) };
  }

  async function newInvite(): Promise<string> {
    const reply = await api(owner, "POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    expect(reply.status).toBe(201);
    return reply.body.token;
  }
  const accept = (person: Person, token: string) => api(person, "POST", `/invites/${token}/accept`, { requestType: "human" });
  const member = async (person: Person) => ((await api(owner, "GET", `/companies/${companyId}/members`)).body.members as any[])
    .find(row => row.principalId === person.id);
  /** What the person can reach: the company in their own list, and its page. */
  const reach = async (person: Person) => ({
    listed: ((await api(person, "GET", "/companies")).body as { id: string }[]).some(company => company.id === companyId),
    open: (await api(person, "GET", `/companies/${companyId}`)).status,
  });
  const IN = { listed: true, open: 200 };
  const OUT = { listed: false, open: 403 };

  it.each(["archived", "suspended"] as const)("a person who is %s stays out with the used invite and comes back with a new one", async ended => {
    const person = await signUp(`Person-${ended}`);
    const used = await newInvite();
    expect((await accept(person, used)).status).toBe(202);
    expect(await reach(person)).toEqual(IN);

    const { id: memberId } = await member(person);
    const removal = ended === "archived"
      ? await api(owner, "POST", `/companies/${companyId}/members/${memberId}/archive`, {})
      : await api(owner, "PATCH", `/companies/${companyId}/members/${memberId}`, { status: "suspended" });
    expect(removal.status).toBe(200);
    expect(await reach(person)).toEqual(OUT);

    const replay = await accept(person, used);
    expect({ status: replay.status, ...await reach(person) }).toEqual({ status: 409, ...OUT });
    expect(replay.body.error).toContain("Ask an admin for a new invite");
    // The admin's list leaves an archived person out and shows a suspended one as suspended.
    expect((await member(person))?.status).toBe(ended === "archived" ? undefined : "suspended");

    expect((await accept(person, await newInvite())).status).toBe(202);
    expect(await reach(person)).toEqual(IN);
  }, 120_000);

  it("a person whose first accept stopped before they became a member finishes with the same invite", async () => {
    const person = await signUp("Joining");
    const used = await newInvite();
    const first = await accept(person, used);
    expect(first.status).toBe(202);
    // The state an accept leaves when the server stops after it wrote the request and before it wrote the membership.
    const own = (table: typeof companyMemberships | typeof principalPermissionGrants) =>
      and(eq(table.companyId, companyId), eq(table.principalId, person.id));
    await db.delete(principalPermissionGrants).where(own(principalPermissionGrants));
    await db.delete(companyMemberships).where(own(companyMemberships));
    await db.update(joinRequests).set({ status: "pending_approval", approvedAt: null, approvedByUserId: null }).where(eq(joinRequests.id, first.body.id));

    const replay = await accept(person, used);
    expect(replay).toMatchObject({ status: 202, body: { id: first.body.id, status: "approved" } });
    expect(await member(person)).toMatchObject({ status: "active", membershipRole: "operator" });
    expect(await reach(person)).toEqual(IN);
  }, 120_000);

  it("a person who only lost their browser's sign-in signs in again and is in as before; the used invite changes nothing", async () => {
    const person = await signUp("Returning");
    const used = await newInvite();
    const first = await accept(person, used);
    expect(first.status).toBe(202);
    const before = await member(person), told = { status: 409, body: { error: "You already belong to this company" } };
    expect(await accept(person, used)).toMatchObject(told);

    expect((await fetch(`${origin}/api/auth/sign-out`, { method: "POST", headers: { cookie: person.cookie, origin, "content-type": "application/json" }, body: "{}" })).status).toBe(200);
    expect((await api(person, "GET", `/companies/${companyId}`)).status).toBe(401);
    expect((await accept(person, used)).status).toBe(401);

    const again = await signIn(person);
    expect(again.id).toBe(person.id);
    expect(await reach(again)).toEqual(IN);
    expect(await accept(again, used), "the used invite says it, as before the sign-out").toMatchObject(told);
    expect(await reach(again)).toEqual(IN);
    // The same member as before, not a second one.
    expect(await member(again)).toMatchObject({ id: before.id, status: "active", membershipRole: "operator" });
  }, 120_000);
});
