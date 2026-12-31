import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { json } from "node:stream/consumers";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";

// What an agent's run reads from GET /issues/:id/heartbeat-context when review comments on its plan, and on another
// document of its task, hold secret values. The real server runs as its own process. A person writes the documents and
// the review comments through the HTTP routes. The agent is a real run: it registers one value through its own route,
// has the other in its environment, reads the context with its own run token, and sends the test what it was given.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const support = await getEmbeddedPostgresTestSupport();

const COMMENT_LIMIT = 1_200, QUOTE_LIMIT = 500;
/** Each value starts with letters that no other text here holds, so the first characters of a cut value show. */
const REGISTERED = "Zq7", ENVIRONMENT = "Xv9";
const madeUp = (start: string) => `${start}${randomBytes(18).toString("hex")}`;

const AGENT = `
const call = async (method, url, body) => {
  const response = await fetch(url, { method, body: body && JSON.stringify(body),
    headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" } });
  return { status: response.status, body: await response.json() };
};
const api = process.env.PAPERCLIP_API_URL + "/api", test = process.argv[2];
const ask = (await call("GET", test)).body;
const registered = await call("POST", api + "/agents/me/secret-proposals",
  { kind: "secret", name: "made-up-value", value: ask.value, justification: "Keep it for later runs." });
const context = await call("GET", api + "/issues/" + ask.issueId + "/heartbeat-context?wakeCommentId=" + ask.commentId);
await call("POST", test, { registered: registered.status, environment: Boolean(process.env.MADE_UP), ...context });
`;

describe.skipIf(!support.supported)("secret values in the review comments that an agent reads in its heartbeat context", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let removeHome: (() => void) | undefined;
  let child: ChildProcess | undefined;
  let exited = false;
  let ask: Record<string, string> = {};
  let received!: (seen: any) => void;
  const agentRead = new Promise<any>(resolve => { received = resolve; });
  const listener = createServer(async (request, response) => {
    if (request.method === "POST") received(await json(request));
    response.setHeader("content-type", "application/json").end(JSON.stringify(ask));
  });
  let reviews: Record<string, any[]>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("review-context-server-");
    ({ home, cleanup: removeHome } = createIsolatedTestHome());
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    await writeFile(join(home, "agent.mjs"), AGENT);
    await mkdir(join(home, "agent"));
    // The listener's first port becomes the server's: it was free a moment ago.
    await new Promise<void>(resolve => listener.listen(0, "127.0.0.1", resolve));
    const port = (listener.address() as AddressInfo).port;
    await new Promise<void>(resolve => listener.close(() => resolve()));
    await new Promise<void>(resolve => listener.listen(0, "127.0.0.1", resolve));
    const origin = `http://127.0.0.1:${port}`;
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "review-context",
        DATABASE_URL: database.connectionString, PAPERCLIP_API_URL: origin,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      },
    });
    child.once("exit", () => { exited = true; });
    const output: string[] = [];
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
    const api = async (method: string, path: string, body: unknown) => {
      const response = await fetch(`${origin}/api${path}`, { method, headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
      const reply = await response.json() as any;
      expect(response.ok, `${method} ${path}: ${response.status} ${reply.error}`).toBe(true);
      return reply;
    };

    const registered = madeUp(REGISTERED), environment = madeUp(ENVIRONMENT);
    const company = await api("POST", "/companies", { name: "Made-up company" });
    const secret = await api("POST", `/companies/${company.id}/secrets`, { name: "made-up-environment", value: environment });
    const agent = await api("POST", `/companies/${company.id}/agents`, { name: "Planner", role: "engineer", adapterType: "process",
      adapterConfig: { command: process.execPath, args: [join(home, "agent.mjs"), `http://127.0.0.1:${(listener.address() as AddressInfo).port}`],
        cwd: join(home, "agent"), env: { MADE_UP: { type: "secret_ref", secretId: secret.id, version: "latest" } } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    const issue = await api("POST", `/companies/${company.id}/issues`, { title: "Plan the work", status: "todo" });

    const words = (length: number) => "a ".repeat(length).slice(0, length).replace(/ $/, "b");
    /** `left` characters of the registered value fit before the limit. */
    const cutAt = (limit: number, left: number) => `${words(limit - left - 1)} ${registered} and the rest`;
    const quote = cutAt(QUOTE_LIMIT, 7);
    const fits = `Use ${registered} here. `, last = " Keep this last instruction.";
    for (const key of ["plan", "notes"]) {
      const document = await api("PUT", `/issues/${issue.id}/documents/${key}`, { title: key, format: "markdown", body: quote });
      for (const body of [...[3, 7, 20].map(left => cutAt(COMMENT_LIMIT, left)), `Use ${environment} here.`,
        `${fits}${words(COMMENT_LIMIT + 10 - fits.length - last.length)}${last}`]) {
        await api("POST", `/issues/${issue.id}/documents/${key}/annotations`, {
          baseRevisionId: document.latestRevisionId, baseRevisionNumber: document.latestRevisionNumber, body,
          selector: { quote: { exact: quote, prefix: "", suffix: "" },
            position: { normalizedStart: 0, normalizedEnd: quote.length, markdownStart: 0, markdownEnd: quote.length } } });
      }
    }
    const comment = await api("POST", `/issues/${issue.id}/comments`, { body: "Please read my review comments." });
    ask = { issueId: issue.id, commentId: comment.id, value: registered };
    await api("PATCH", `/issues/${issue.id}`, { assigneeAgentId: agent.id });
    const seen = await agentRead;
    expect({ registered: seen.registered, environment: seen.environment, status: seen.status }).toEqual({ registered: 201, environment: true, status: 200 });
    reviews = { plan: seen.body.planReviewContext.threads, notes: seen.body.documentReviewContext.documents[0].threads };
  }, 300_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    listener.closeAllConnections();
    listener.close();
    await database?.cleanup();
    removeHome?.(); // The server keeps its skill bundles in read-only folders.
  }, 120_000);

  it.each(["plan", "notes"])("leaves no part of a value at the cut of a comment or of a quoted text: %s", key => {
    expect(reviews[key]).toHaveLength(5);
    for (const thread of reviews[key]!) {
      expect(thread.selectedText).not.toContain(REGISTERED);
      expect(thread.comments[0].body).not.toContain(REGISTERED);
    }
  });

  it.each(["plan", "notes"])("hides a value that the agent has in its environment: %s", key => {
    const bodies = reviews[key]!.map(thread => thread.comments[0].body as string);
    expect(bodies.join("\n")).not.toContain(ENVIRONMENT);
    expect(bodies).toContain("Use ***REDACTED*** here.");
  });

  it.each(["plan", "notes"])("keeps a comment whole when it fits with its value hidden: %s", key => {
    const comment = reviews[key]!.map(thread => thread.comments[0]).find(entry => entry.body.startsWith("Use ***REDACTED*** here. "));
    expect(comment).toMatchObject({ bodyTruncated: false, body: expect.stringMatching(/ Keep this last instruction\.$/) });
  });
});
