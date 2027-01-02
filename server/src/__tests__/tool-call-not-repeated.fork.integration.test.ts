import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, companies, connectionGrants, createDb, heartbeatRuns, issues, toolApplications,
  toolCatalogEntries, toolConnections, toolInvocations, toolProfileBindings, toolProfiles,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { credentialDestinations } from "../services/connection-credential-destination.js";
import { createToolGatewayService } from "../services/tool-gateway.js";

const support = await getEmbeddedPostgresTestSupport();
const WORDS = "to somebody outside";

/** What the MCP server says after it has sent the message: "ok", an HTTP error, or nothing at all. */
type Answer = "ok" | 400 | 500 | "silence";
/** What it says when it is asked which versions it speaks. */
type Versions = "ours" | "only unknown ones" | "a refusal (401)";

/** An MCP server on loopback without sessions (2026-07-28). It has always carried a call out before it answers. */
async function mailServer() {
  let answer: Answer = "ok", versions: Versions = "ours";
  const sent: string[] = [];
  const server = createServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += chunk;
    const json = (status: number, value: unknown) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(value)); };
    if (req.method !== "POST") { res.writeHead(405).end(); return; }
    const rpc = JSON.parse(raw) as { id?: unknown; method?: string; params?: { arguments: { text: string } } };
    if (rpc.method === "server/discover") {
      if (versions === "a refusal (401)") return json(401, { error: "sign in" });
      return json(200, { jsonrpc: "2.0", id: rpc.id, result: { supportedVersions: [versions === "ours" ? "2026-07-28" : "2099-01-01"], capabilities: { tools: {} } } });
    }
    if (rpc.method !== "tools/call") return json(400, { error: "unknown method" });
    sent.push(rpc.params!.arguments.text);
    if (answer === "silence") return;
    if (answer !== "ok") return json(answer, { error: "refused" });
    json(200, { jsonrpc: "2.0", id: rpc.id, result: { resultType: "complete", content: [{ type: "text", text: "sent" }] } });
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/mcp`, sent,
    answers: (next: Answer, nextVersions: Versions = "ours") => { answer = next; versions = nextVersions; },
    close: () => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }),
  };
}

/**
 * A run that goes on after an earlier one may not send a message again when nobody knows whether the first one went out. A person's
 * comment on the task doesn't tell either. The gateway, its HTTP client, its log and PostgreSQL are real.
 */
describe.skipIf(!support.supported)("a call that may have gone out isn't sent again", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let mail!: Awaited<ReturnType<typeof mailServer>>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-call-not-repeated-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterEach(async () => { await mail?.close(); });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A task whose agent holds one connection with one tool that sends a message. */
  async function task() {
    mail = await mailServer();
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), toolName = "send_mail";
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `NR${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write to them", status: "in_progress", assigneeAgentId: agentId });
    const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: `app-${randomUUID().slice(0, 8)}`,
      name: "Mail", type: "mcp_http", status: "active" }).returning();
    const config = { url: mail.url, mcpProtocolVersion: "2026-07-28" };
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Mail",
      uid: `test/${randomUUID()}`, transport: "mcp_remote", status: "active", enabled: true, healthStatus: "ok",
      config, transportConfig: config, credentialDestinations: credentialDestinations(config), credentialRefs: [], credentialSecretRefs: [] }).returning();
    await db.insert(connectionGrants).values({ companyId, connectionId: connection!.id, kind: "organization",
      credentialSecretRefs: [], status: "active", isDefault: true });
    await db.insert(toolCatalogEntries).values({ companyId, applicationId: application!.id, connectionId: connection!.id,
      entryKind: "tool", name: toolName, toolName, title: toolName, description: toolName,
      inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] },
      annotations: { readOnlyHint: false }, riskLevel: "write", isReadOnly: false,
      isWrite: true, isDestructive: false, status: "active", versionHash: randomUUID() });
    const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: `all-${randomUUID()}`, name: "All", defaultAction: "allow" }).returning();
    await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId });

    const gateway = createToolGatewayService(db, { toolActionSigningSecret: "test-tool-action-signing-secret" });
    let started = Date.now() - 3_600_000;
    /** A run on the task, later than the one before; `continues` makes it go on from that run. */
    const run = async (continues: string | null = null) => {
      const [row] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "running",
        retryOfRunId: continues, contextSnapshot: { issueId }, createdAt: new Date(started += 60_000) }).returning();
      const session = await gateway.createSession({ companyId, agentId, runId: row!.id });
      const tool = (await gateway.listToolsForSession(session.token)).find(item => item.connectionId === connection!.id)!;
      return {
        id: row!.id,
        /** "completed", or the reason for which the gateway refused the call or gave it up. */
        send: (timeoutMs?: number): Promise<string> => gateway.executeTool({ sessionToken: session.token, tool: tool.name,
          parameters: { text: WORDS }, ...(timeoutMs ? { timeoutMs } : {}) }).then(result => result.status, error => String(error.reasonCode ?? error)),
        ends: async (status: "failed" | "succeeded" = "failed") => {
          const finishedAt = new Date();
          await db.update(heartbeatRuns).set({ status, finishedAt }).where(eq(heartbeatRuns.id, row!.id));
          return finishedAt;
        },
      };
    };
    /** A refused sign-in hides the connection's tools until somebody has seen to it. */
    const signedInAgain = () => db.update(toolConnections).set({ healthStatus: "ok" }).where(eq(toolConnections.id, connection!.id));
    const personWrites = (after: Date) => db.insert(activityLog).values({ companyId, actorType: "user", actorId: "board",
      action: "issue.comment_added", entityType: "issue", entityId: issueId, createdAt: new Date(after.getTime() + 1_000) });
    return { run, personWrites, signedInAgain };
  }

  // The refusal that names the way on (unclear-write-guard.fork.ts). This app has no action that reads, so only a person's answer to the question about this call is one.
  const held = "earlier_write_unconfirmed";

  it("sends a later message after one whose answer came", async () => {
    const { run } = await task();
    const first = await run();
    expect(await first.send()).toBe("completed");
    await first.ends();
    expect(await (await run(first.id)).send()).toBe("completed");
    expect(mail.sent).toEqual([WORDS, WORDS]);
  });

  // The gateway then asks the server which versions it speaks. When that fails, nothing says any more that the call had gone out before.
  it.each(["ours", "only unknown ones", "a refusal (401)"] as const)("after an HTTP 400, when the server then names these versions: %s", async versions => {
    const { run, signedInAgain } = await task();
    const first = await run();
    mail.answers(400, versions);
    expect(await first.send()).not.toBe("completed");
    await first.ends();
    await signedInAgain();
    mail.answers("ok");
    const answer = await (await run(first.id)).send();
    expect(mail.sent, "it went out once").toEqual([WORDS]);
    expect(answer).toBe(held);
  });

  it.each([
    ["before the next run starts", "our server stopped before it had the answer"], ["while the next run is under way", "our server stopped before it had the answer"],
    ["after the next run was held back", "our server stopped before it had the answer"], ["after the next run was held back", "the other server answered with an error"],
  ] as const)("when a person writes on the task: %s, %s", async (when, how) => {
    const { run, personWrites } = await task();
    const first = await run(), stopped = how.startsWith("our server");
    mail.answers(stopped ? "silence" : 500);
    // The server that stopped writes nothing down any more: the call's row stays as it was.
    const call = first.send(120_000);
    await expect.poll(() => mail.sent.length, { timeout: 20_000 }).toBe(1);
    if (!stopped) await call;
    const ended = await first.ends();
    const [row] = await db.select().from(toolInvocations).where(eq(toolInvocations.runId, first.id));
    expect(row!.status).toBe(stopped ? "executing" : "failed");
    mail.answers("ok");
    if (when === "before the next run starts") await personWrites(ended);
    const next = await run(first.id), answers: string[] = [];
    if (when === "after the next run was held back") answers.push(await next.send());
    if (when !== "before the next run starts") await personWrites(ended);
    answers.push(await next.send());
    // And the run after that one, when the person has written once more.
    await personWrites(await next.ends());
    answers.push(await (await run(next.id)).send());
    expect(mail.sent, "it went out once").toEqual([WORDS]);
    expect(new Set(answers)).toEqual(new Set([held]));
  });
});
