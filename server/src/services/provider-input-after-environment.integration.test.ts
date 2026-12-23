import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, environments, heartbeatRuns, issueComments, issueQuestionResponseDeliveries,
  issues, issueThreadInteractions } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig } from "@paperclipai/adapter-utils/ssh";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import * as storageModule from "../storage/index.js";
import * as runLogModule from "./run-log-store.js";
import { objectLogFixture } from "./heartbeat/__tests__/object-log-fixture.js";
import { aiConnectionService } from "./ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "./environment-config.js";
import { secretService } from "./secrets.js";
import { syncAgentAdapterEnvBindings } from "./agent-secret-bindings.js";
import { heartbeatService } from "./heartbeat.js";
import { sshWorkspaceTestsSupported, useSshWorkspaceFixture } from "./__tests__/ssh-remote-workspace-fixture.js";

/**
 * Ours: a task's continuation leaves out an answer whose question or choice id holds a value registered for the task. A
 * value the run's OWN environment resolves to (an agent secret) is registered only once that environment is resolved,
 * after the continuation was built, and the run's provider input is masked again then. An answer whose id holds such a
 * value must be left out there too, so the run starts, and the person told once, instead of the run failing on it with no
 * word. Through the real heartbeat over the SSH fixture, with a real program as the agent's command.
 */
describe.skipIf(!sshWorkspaceTestsSupported)("an answer whose id holds a value the run's own environment resolves to", () => {
  const fixture = useSshWorkspaceFixture("provider-input-after-environment-");

  it("RED: is left out once the environment resolves: the run starts, its delivery fails once and the person is told", async () => {
    const { root, db } = fixture;
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "synthetic-after-environment-jwt-secret");
    vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" as const };
    vi.spyOn(storageModule, "getStorageService").mockReturnValue(storage);
    vi.spyOn(runLogModule, "getRunLogStore").mockReturnValue(objectLogFixture());
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceRunId = randomUUID(), userId = `env-user-${randomUUID()}`;
    // The agent's own secret, resolved into its environment for the run.
    const value = "ENVRESOLVEDKEYQWRTZPLMNB";
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "After environment", issuePrefix: "AENV", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    const account = await aiConnectionService(db).save(companyId, userId, { provider: "openai", method: "api_key", ownership: "personal",
      name: "Selected test account", apiKey: "synthetic-selected-ssh-key", agentIds: [], allAgents: true }, "synthetic-selected-ssh-key");
    const secret = await secretService(db).create(companyId, { name: "Agent token", provider: "local_encrypted", value });
    const command = path.join(root, "agent");
    await fs.writeFile(command, `#!${process.execPath}
if (process.argv.includes('--version')) { console.log('2.1.0'); process.exit(0); }
if (process.argv.includes('models')) { console.log('gpt-5.4-mini'); process.exit(0); }
require('fs').writeFileSync('agent-turn.txt', 'an agent turn ran\\n');
const emit = item => console.log(JSON.stringify(item));
emit({type:'thread.started',thread_id:'12345678-1234-4abc-9def-123456789012'});
emit({type:'item.completed',item:{type:'agent_message',text:'Worked'}});
emit({type:'turn.completed',usage:{input_tokens:1,output_tokens:1}});
`, { mode: 0o700 });
    const config = await buildSshEnvLabFixtureConfig(fixture.sshd!);
    const storedConfig = await normalizeEnvironmentConfigForPersistence({ db, companyId, environmentName: "After environment SSH",
      driver: "ssh", secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
    const [environment] = await db.insert(environments).values({ driver: "ssh", name: "After environment SSH", config: storedConfig }).returning();
    await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environment.id },
      await collectEnvironmentSecretRefs({ db, environment: { id: environment.id, driver: "ssh", config: storedConfig } }));
    const adapterConfig = { command, engine: "cli", model: "gpt-5.4-mini", timeoutSec: 20,
      env: { AGENT_TOKEN: { type: "secret_ref", secretId: secret.id } } };
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "codex_local", status: "idle",
      defaultEnvironmentId: environment.id, adapterConfig,
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId, grantId: account.grantId } } });
    // The secret bound to the agent, as saving its configuration binds it.
    await syncAgentAdapterEnvBindings({ secretsSvc: secretService(db), companyId, agentId, adapterConfig });
    await db.insert(issues).values({ id: issueId, companyId, title: "Use the chosen key", status: "todo", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1 });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, status: "succeeded", invocationSource: "on_demand",
      finishedAt: new Date(), contextSnapshot: { issueId } });
    // The agent asked which key; the person chose the one whose id holds the agent's secret.
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", sourceRunId,
      status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: agentId, resolvedByUserId: userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "which-key", prompt: "Which key?", selectionMode: "single", required: true, allowOther: false,
        options: [{ id: `key-${value}`, label: "The first" }] }] },
      result: { version: 1, answers: [{ questionId: "which-key", optionIds: [`key-${value}`] }] } }).returning();
    // Its delivery, carried by the answer's wake (question-response:ID).
    const [delivery] = await db.insert(issueQuestionResponseDeliveries).values({ companyId, issueId, interactionId: card!.id, sourceRunId,
      targetRunId: null, correlationId: randomUUID(), payloadSha256: "0".repeat(64), status: "fallback_queued", deliveryMode: "wake_fallback",
      attemptCount: 1, acknowledgedAt: new Date() }).returning();
    const heartbeat = heartbeatService(db);
    try {
      const run = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        idempotencyKey: `question-response:${card!.id}`, requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented" } });
      await heartbeat.drainActiveRunExecutions();
      const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      const [after] = await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.id, delivery!.id));
      const notices = (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)))
        .filter(comment => ["Answer not sent", "Answer not passed to the agent"].includes((comment.presentation as { title?: string } | null)?.title ?? ""));
      expect({ run: finished!.status, error: finished!.errorCode, delivery: { status: after!.status, code: after!.lastErrorCode, run: after!.targetRunId },
        notices: notices.length }).toEqual({ run: "succeeded", error: null,
        delivery: { status: "failed", code: "provider_input_id_holds_registered_value", run: run!.id }, notices: 1 });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 120_000);
});
