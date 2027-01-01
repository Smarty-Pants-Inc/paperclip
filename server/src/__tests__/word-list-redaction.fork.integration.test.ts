// Fork: exercise the two registry writes (before provider input and before dispatch) on real runs.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { createApp } from "../app.js";
import { syncAgentAdapterEnvBindings } from "../services/agent-secret-bindings.js";
import { createDecisionWakeOriginAgent } from "../services/decision-wakeup.js";
import { heartbeatService } from "../services/heartbeat.js";
import { secretService } from "../services/secrets.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const author = "example1".repeat(4);
const oneLine = "LimeTree";
const wordList = `Alpha Beta\n${author}\nExample Orchard Road`;
const marker = "***REDACTED***";
const refusal = "provider_input_id_holds_registered_value";
const fingerprint = (text: string) => createHash("sha256").update(text).digest("hex");

// The process uses its run token to read the assigned task. Only synthetic test text reaches stdout.
const readTask = `
  (async () => {
    const { PAPERCLIP_API_KEY, WORDS, NORMAL } = process.env;
    if (!WORDS || !NORMAL) throw Error("missing binding");
    const response = await fetch(process.argv[1], { headers: { Authorization: "Bearer " + PAPERCLIP_API_KEY } });
    if (!response.ok) throw Error("issue read: " + response.status);
    const { title, description } = await response.json();
    console.log(title);
    console.log(description);
  })();
`;

describe("bound word lists in run output and comment wakes", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let app: Awaited<ReturnType<typeof createApp>>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const server = createServer();
  let origin: string;
  const previous = new Map<string, string | undefined>();
  const owner = "example-owner";
  const companyId = randomUUID();
  let number = 0;

  beforeAll(async () => {
    for (const name of ["PAPERCLIP_SECRETS_MASTER_KEY", "PAPERCLIP_AGENT_JWT_SECRET"]) {
      previous.set(name, process.env[name]);
      process.env[name] = randomBytes(32).toString("hex");
    }
    database = await startEmbeddedPostgresTestDatabase("word-list-", { localOnly: true });
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const port = (server.address() as AddressInfo).port;
    origin = `http://127.0.0.1:${port}`;
    app = await createApp(db, {
      uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      authPublicBaseUrl: origin, managedPluginAutoInstall: [], serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(process.env.PAPERCLIP_HOME!)),
      decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeat.wakeup) },
    });
    await app.locals.bundledPluginsStartup;
    server.on("request", app);
    await db.insert(authUsers).values([owner, author].map(id => ({
      id, name: "Example", email: id + "@example.test", createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companies).values({ id: companyId, name: "Orchard", issuePrefix: "ORC", defaultResponsibleUserId: owner });
    for (const id of [owner, author]) {
      await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active",
        membershipRole: id === owner ? "owner" : "member" });
    }
  }, 180_000);

  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    if (server.listening) {
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
    await app?.locals.paperclipShutdown?.();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    for (const [name, value] of previous) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }, 120_000);

  async function task(value: string, marked: boolean, description = "Read the papers") {
    const issueId = randomUUID(), agentId = randomUUID(), issueNumber = ++number;
    const secrets = secretService(db);
    const words = await secrets.create(companyId, { name: "Words " + number, provider: "local_encrypted", value,
      providerMetadata: marked ? { wordList: true } : null });
    const normal = await secrets.create(companyId, { name: "Normal " + number, provider: "local_encrypted", value: oneLine });
    const adapterConfig = await secrets.normalizeAdapterConfigForPersistence(companyId, {
      command: process.execPath, args: ["-e", readTask, origin + "/api/issues/" + issueId],
      env: { WORDS: { type: "secret_ref", secretId: words.id }, NORMAL: { type: "secret_ref", secretId: normal.id } },
    });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader " + number, adapterType: "process", status: "idle",
      adapterConfig, runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } } });
    await syncAgentAdapterEnvBindings({ secretsSvc: secrets, companyId, agentId, adapterConfig });
    await db.insert(issues).values({ id: issueId, companyId, issueNumber, identifier: "ORC-" + number,
      title: "Alpha Beta papers", description, status: "todo", assigneeAgentId: agentId, responsibleUserId: owner });

    async function wake(userId = author) {
      const commentId = randomUUID();
      await db.insert(issueComments).values({ id: commentId, issueId, companyId, authorType: "user", authorUserId: userId,
        body: "Please read the task." });
      const run = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: commentId, wakeCommentIds: [commentId] } });
      await heartbeat.drainActiveRunExecutions();
      expect(run).toBeTruthy();
      const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      const entries = (row!.contextSnapshot?.paperclipOutputSecretRedactions ?? []) as { fingerprintSha256: string }[];
      const registered = (text: string) => entries.some(entry => entry.fingerprintSha256 === fingerprint(text));
      const result = { status: row!.status, code: row!.errorCode, error: row!.error, stdout: row!.resultJson?.stdout,
        words: registered(value), normal: registered(oneLine) };
      console.info("ORC-" + issueNumber, run!.id, result.status, result.code, result.error === refusal ? refusal : "", row!.scheduledRetryReason);
      return result;
    }
    return { wake, mark: () => secrets.update(words.id, { providerMetadata: { wordList: true } }) };
  }

  it("omits only the marked list from the registry and keeps both bindings available", async () => {
    const run = await (await task(wordList, true, `Visit Example Orchard Road with ${oneLine}.`)).wake(owner);
    expect(run).toMatchObject({ status: "succeeded", words: false, normal: true,
      stdout: `Alpha Beta papers\nVisit Example Orchard Road with ${marker}.\n` });
  });

  it("starts when the comment author's id is a line of a marked list", async () => {
    expect(await (await task(wordList, true)).wake()).toMatchObject({ status: "succeeded", words: false, normal: true });
  });

  it("refuses the same comment author for an unmarked list", async () => {
    expect(await (await task(wordList, false)).wake()).toMatchObject({ status: "failed", error: refusal, words: true });
  });

  it("still refuses after an earlier run of the same task registered the list", async () => {
    const { wake, mark } = await task(wordList, false);
    // Even a setup refusal leaves the registry that was written before the wake was checked.
    expect(await wake()).toMatchObject({ status: "failed", error: refusal, words: true });
    await mark();
    expect(await wake()).toMatchObject({ status: "failed", error: refusal, words: false });
  });
});
