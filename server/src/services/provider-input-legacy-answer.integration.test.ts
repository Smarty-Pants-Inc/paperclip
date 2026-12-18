import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, environments, heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { buildSshEnvLabFixtureConfig } from "@paperclipai/adapter-utils/ssh";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import * as storageModule from "../storage/index.js";
import * as runLogModule from "./run-log-store.js";
import { objectLogFixture } from "./heartbeat/__tests__/object-log-fixture.js";
import { aiConnectionService } from "./ai-connections.js";
import { collectEnvironmentSecretRefs, normalizeEnvironmentConfigForPersistence } from "./environment-config.js";
import { secretService } from "./secrets.js";
import { heartbeatService } from "./heartbeat.js";
import { createRunSecretRedactionRegistry } from "./run-secret-redaction.js";
import { sshWorkspaceTestsSupported, useSshWorkspaceFixture } from "./__tests__/ssh-remote-workspace-fixture.js";

/**
 * Ours: a direct (legacy) adapter's run that a person's answer wakes gets that answer as markdown in its prompt
 * (runtime-execution.ts reads the stored card again for it). That copy must go through the same masking as the rest of
 * the run's provider input: a card whose question or choice ids hold a value registered for the task is left out of the
 * prompt, and an allowed card's answer is kept. Through the real heartbeat over the SSH fixture, with a real program as the
 * agent's command that records the prompt it is given on stdin.
 */
describe.skipIf(!sshWorkspaceTestsSupported)("a legacy adapter's prompt built from a person's answer", () => {
  const fixture = useSshWorkspaceFixture("provider-input-legacy-answer-");

  it("RED: leaves out an answer whose choice id holds a registered value, and keeps a safe one", async () => {
    const { root, db } = fixture;
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "synthetic-legacy-answer-jwt-secret");
    vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" as const };
    vi.spyOn(storageModule, "getStorageService").mockReturnValue(storage);
    vi.spyOn(runLogModule, "getRunLogStore").mockReturnValue(objectLogFixture());
    const companyId = randomUUID(), userId = `legacy-user-${randomUUID()}`;
    // A value registered for a task's earlier run: the agent listed it as a choice, in its id and its label.
    const value = "LEGACYKEYQWRTZPLMNBVXCS";
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Legacy answer", issuePrefix: "LGAN", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    const account = await aiConnectionService(db).save(companyId, userId, { provider: "openai", method: "api_key", ownership: "personal",
      name: "Selected test account", apiKey: "synthetic-selected-ssh-key", agentIds: [], allAgents: true }, "synthetic-selected-ssh-key");
    const config = await buildSshEnvLabFixtureConfig(fixture.sshd!);
    const storedConfig = await normalizeEnvironmentConfigForPersistence({ db, companyId, environmentName: "Legacy answer SSH",
      driver: "ssh", secretProvider: "local_encrypted", config: { ...config, useHostAuth: false } });
    const [environment] = await db.insert(environments).values({ driver: "ssh", name: "Legacy answer SSH", config: storedConfig }).returning();
    await secretService(db).replaceSecretRefsForInstanceTarget({ targetType: "environment", targetId: environment.id },
      await collectEnvironmentSecretRefs({ db, environment: { id: environment.id, driver: "ssh", config: storedConfig } }));
    /** A task of its own agent, with one answered card. The agent's command records each prompt it is given on stdin. */
    const task = async (n: number, questionId: string, prompt: string, optionId: string, label: string, chat = false) => {
      const agentId = randomUUID(), issueId = randomUUID(), sourceRunId = randomUUID();
      const promptFile = path.join(root, `prompt-${n}.txt`), command = path.join(root, `agent-${n}`);
      await fs.writeFile(promptFile, "");
      await fs.writeFile(command, `#!${process.execPath}
if (process.argv.includes('--version')) { console.log('2.1.0'); process.exit(0); }
if (process.argv.includes('models')) { console.log('gpt-5.4-mini'); process.exit(0); }
require('fs').appendFileSync(${JSON.stringify(promptFile)}, require('fs').readFileSync(0, 'utf8') + '\\n---END OF PROMPT---\\n');
const emit = item => console.log(JSON.stringify(item));
emit({type:'thread.started',thread_id:'12345678-1234-4abc-9def-123456789012'});
emit({type:'item.completed',item:{type:'agent_message',text:'Worked'}});
emit({type:'turn.completed',usage:{input_tokens:1,output_tokens:1}});
`, { mode: 0o700 });
      await db.insert(agents).values({ id: agentId, companyId, name: `Worker ${n}`, adapterType: "codex_local", status: "idle",
        defaultEnvironmentId: environment.id, adapterConfig: { command, engine: "cli", model: "gpt-5.4-mini", timeoutSec: 20 },
        runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId, grantId: account.grantId } } });
      await db.insert(issues).values({ id: issueId, companyId, title: "Use the chosen key", status: "in_progress", assigneeAgentId: agentId,
        responsibleUserId: userId, issueNumber: n, ...(chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) });
      await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, status: "succeeded", invocationSource: "on_demand",
        finishedAt: new Date(), contextSnapshot: { issueId } });
      await createRunSecretRedactionRegistry(db).register(companyId, sourceRunId, value);
      const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", sourceRunId,
        status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: agentId, resolvedByUserId: userId, resolvedAt: new Date(),
        payload: { version: 1, questions: [{ id: questionId, prompt, selectionMode: "single", required: true, allowOther: false,
          options: [{ id: optionId, label }] }] },
        result: { version: 1, answers: [{ questionId, optionIds: [optionId] }] } }).returning();
      return { agentId, issueId, card: card!, promptFile };
    };
    const heartbeat = heartbeatService(db);
    // The wake a person's answer sends (issues.ts), and the prompt of the run that takes it (its first prompt: a later run
    // of the task may follow, a repair of its disposition, say).
    const answerRun = async (t: Awaited<ReturnType<typeof task>>) => {
      await heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        idempotencyKey: `interaction:${t.card.id}:answered`, requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId: t.issueId, interactionId: t.card.id, interactionKind: "ask_user_questions", interactionStatus: "answered", mutation: "interaction" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, interactionId: t.card.id, interactionKind: "ask_user_questions",
          interactionStatus: "answered", wakeReason: "issue_commented" } });
      for (let tries = 0; tries < 300; tries += 1) {
        await heartbeat.drainActiveRunExecutions();
        const [run] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, t.agentId),
          sql`${heartbeatRuns.contextSnapshot} ->> 'interactionId' = ${t.card.id}`));
        if (run && ["succeeded", "failed", "cancelled", "timed_out"].includes(run.status)) {
          return { status: run.status, prompt: (await fs.readFile(t.promptFile, "utf8")).split("---END OF PROMPT---")[0] ?? "" };
        }
        await new Promise(resolve => setTimeout(resolve, 200));
      }
      throw new Error("the answer's run did not end");
    };
    try {
      const kept = await answerRun(await task(1, "which-plan", "Which plan?", "plan-basic", "Plain choice"));
      const refusedTask = await task(2, "which-key", "Which key?", `key-${value}`, `Key ${value}`);
      const left = await answerRun(refusedTask);
      // The person is told, once, that the answer left out of the prompt was not sent (the notice keyed by its card).
      const notices = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
        eq(issueComments.issueId, refusedTask.issueId), eq(issueComments.clientRequestId, `unmaskable-answer:${refusedTask.card.id}`)));
      expect({ safe: kept.status, keepsSafe: kept.prompt.includes("Plain choice"), refused: left.status,
        carriesValue: left.prompt.includes(value), carriesRefusedCard: left.prompt.includes("Which key?"), toldPerson: notices.length })
        .toEqual({ safe: "succeeded", keepsSafe: true, refused: "succeeded", carriesValue: false, carriesRefusedCard: false, toldPerson: 1 });
      // The same answer in a person's chat with the agent: a chat's run carries no task continuation, so nothing else
      // tells the person that the answer left out of the prompt was not sent.
      const refusedChat = await task(3, "which-chat-key", "Which key for the chat?", `key-${value}`, `Key ${value}`, true);
      const leftChat = await answerRun(refusedChat);
      const chatNotices = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
        eq(issueComments.issueId, refusedChat.issueId), eq(issueComments.clientRequestId, `unmaskable-answer:${refusedChat.card.id}`)));
      expect({ refused: leftChat.status, carriesValue: leftChat.prompt.includes(value),
        carriesRefusedCard: leftChat.prompt.includes("Which key for the chat?"), toldPerson: chatNotices.length })
        .toEqual({ refused: "succeeded", carriesValue: false, carriesRefusedCard: false, toldPerson: 1 });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 180_000);
});
