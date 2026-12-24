import { randomBytes } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { gunzipSync } from "node:zlib";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, instanceUserRoles } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import {
  freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, withFailures, type ServerProcess,
} from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// The Sentry contract job installs the exact optional peer. Only the loopback receiver sees these envelopes.
describe("private work in a crash report", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let server: ServerProcess;
  let cookie: string;
  let path: string;
  let projectId: string;
  const events: string[] = [];
  const reports = new Set<(event: string) => void>();
  const crashes = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const envelope = Buffer.concat(chunks);
    const decoded = (req.headers["content-encoding"] === "gzip" ? gunzipSync(envelope) : envelope).toString();
    if (decoded.includes('"type":"event"')) {
      events.push(decoded);
      for (const report of reports) report(decoded);
    }
    res.writeHead(200).end("{}");
  });

  beforeAll(async () => {
    if (!import.meta.resolve("@sentry/node")) throw new Error("Install the server's optional Sentry peer");
    home = await mkdtemp(join(tmpdir(), "private-work-sentry-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-private-sentry-");
    db = createDb(database.connectionString);
    const port = await freePort();
    server = await startServerProcess(database.connectionString, home, port);
    const person = await signUp(server, "reporter");
    cookie = person.cookie;
    await db.insert(instanceUserRoles).values({ userId: person.id, role: "instance_admin" });
    const company = await server.api(cookie, "POST", "/companies", { name: "Newsroom" });
    expect(company.status).toBe(201);
    path = `/companies/${company.body.id}/issues`;
    const project = await server.api(cookie, "POST", `/companies/${company.body.id}/projects`, { name: "Drafts", visibility: "private" });
    expect(project.status).toBe(201);
    projectId = project.body.id;
    await server.stop();
    await new Promise<void>(resolve => crashes.listen(0, "127.0.0.1", resolve));
    server = await startServerProcess(database.connectionString, home, port, "tasks.privacy", {
      SENTRY_DSN_BACKEND: `http://public@127.0.0.1:${(crashes.address() as AddressInfo).port}/1`,
    });
  }, 3 * STARTUP_DEADLINE_MS);

  afterAll(async () => {
    await server?.stop();
    crashes.close();
    await database?.cleanup();
    if (home) removeTestHome(home); // Skill folders in it are sealed read-only.
  }, 60_000);

  it("N17 sends only diagnostics to a loopback crash receiver", async () => {
    await withFailures(db, async marker => {
      const from = events.length;
      const matches = (event: string) => event.includes("P0707") || event.includes(marker);
      let receive!: (event: string) => void;
      const delivered = new Promise<void>(resolve => {
        receive = event => { if (matches(event)) resolve(); };
        reports.add(receive);
      });
      try {
        const result = await server.api(cookie, "POST", path, { title: marker, visibility: "private", projectId });
        expect(result.status).toBe(500);
        await delivered;
        const received = events.slice(from).filter(matches);
        expect(received).toHaveLength(1);
        expect(received[0]?.includes(marker)).toBe(false);
        expect(received[0]?.includes("P0707")).toBe(true);
      } finally { reports.delete(receive); }
    });
  }, 45_000);
});
