import { constants } from "node:fs";
import { access, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { join, resolve } from "node:path";
import type { Db } from "@paperclipai/db";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../../services/heartbeat/run-admission.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";

export async function taskRunnerBinary() {
  const runner = resolve(import.meta.dirname, "../../../../packages/paperclip-runner");
  const candidates = process.env.PAPERCLIP_RUNNER_BINARY
    ? [process.env.PAPERCLIP_RUNNER_BINARY]
    : ["dist/bin", "runner/target/release", "runner/target/debug"].map(dir => join(runner, dir, "paperclip-runnerd"));
  for (const binary of candidates) {
    if (await access(binary, constants.R_OK | constants.X_OK).then(() => true, () => false)) return binary;
  }
  throw new Error(`paperclip_runner_binary_missing: no executable paperclip-runnerd at ${candidates.join(", ")}. ` +
    "Run pnpm --filter @paperclipai/paperclip-runner build:binary or set PAPERCLIP_RUNNER_BINARY.");
}

type Protocol = "messages" | "responses";

export function taskGateway() {
  const accounts = new Map<string, { protocol: Protocol; model: string; connectionId: string }>();
  const calls: { connectionId: string; turnId: string }[] = [];
  const http = createServer((req, res) => {
    const path = new URL(req.url!, "http://localhost").pathname;
    const account = accounts.get(req.headers.authorization ?? "");
    if (!account) return res.writeHead(401).end();
    const { protocol, model, connectionId } = account;
    if (req.method === "GET" && path.endsWith("/models")) {
      res.writeHead(200, { "content-type": "application/json" });
      return res.end(JSON.stringify({ data: [{ id: model }] }));
    }
    if (req.method !== "POST" || path !== "/" + protocol) return res.writeHead(400).end();
    let data = "";
    req.setEncoding("utf8");
    req.on("data", chunk => { data += chunk; });
    req.on("end", () => {
      let body;
      try { body = JSON.parse(data); } catch { res.writeHead(400).end(); return; }
      const messages = protocol === "messages";
      if (body?.model !== model || !(messages ? body.messages?.[0]?.content : body.input)) {
        res.writeHead(400).end();
        return;
      }
      const turnId = req.headers["x-turn-id"];
      if (typeof turnId !== "string") return res.writeHead(400).end();
      calls.push({ connectionId, turnId });
      const text = "Task complete.";
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(messages
        ? { type: "message", role: "assistant", model, content: [{ type: "text", text }], stop_reason: "end_turn",
            usage: { input_tokens: 105, output_tokens: 16 } }
        : { object: "response", status: "completed", model, output: [{ type: "message", role: "assistant",
            content: [{ type: "output_text", text }] }], usage: { input_tokens: 110, output_tokens: 12, total_tokens: 122 } }));
    });
  });
  return { http, accounts, calls };
}

// An external provider for the Runner's thread protocol. It gets no expected
// account or model from the test: only the launch environment and turn input.
// A failed HTTP request cannot emit usage or turn/completed.
async function installProvider(command: string, origin: string) {
  await writeFile(command, `#!${process.execPath}
import { createInterface } from "node:readline";
import { randomUUID } from "node:crypto";
const { PAPERCLIP_AI_PROVIDER_URL: url, PAPERCLIP_AI_PROVIDER_KEY: key, PAPERCLIP_AI_PROVIDER_PROTOCOL: protocol } = process.env;
const send = frame => console.log(JSON.stringify(frame));
let threadId, model;
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  if (method === "initialize") {
    send({ id, result: { user: { sessionId: "pi" }, serverInfo: { name: "pi", version: "test" } } });
  } else if (method === "thread/start" || method === "thread/resume") {
    threadId = params.threadId ?? randomUUID();
    model = params.model.split("/").pop();
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params.cwd }, model: params.model } });
  } else if (method === "turn/start") {
    const turnId = randomUUID();
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId } } });
    if (url !== ${JSON.stringify(origin)} + "/" + protocol || !key) throw Error("Missing loopback route");
    const messages = protocol === "messages";
    const input = params.input.map(item => item.text).join(" ");
    const response = await fetch(url, { method: "POST", redirect: "error",
      headers: { authorization: "Bearer " + key, "content-type": "application/json", "x-turn-id": turnId },
      body: JSON.stringify(messages ? { model, messages: [{ role: "user", content: input }], max_tokens: 32 } : { model, input }) });
    if (!response.ok) throw Error("Provider HTTP " + response.status);
    const reply = await response.json();
    if (reply.model !== model || (messages ? reply.stop_reason !== "end_turn" : reply.status !== "completed")) {
      throw Error("Provider turn did not complete on the requested model");
    }
    const text = messages ? reply.content[0].text : reply.output[0].content[0].text;
    const usage = { inputTokens: reply.usage.input_tokens, outputTokens: reply.usage.output_tokens, requests: 1 };
    const provider = messages ? "anthropic" : "openai";
    send({ method: "item/completed", params: { threadId, turnId, item: { type: "agentMessage", id: randomUUID(), phase: "final_answer", text } } });
    send({ method: "thread/tokenUsage/updated", params: { threadId, turnId,
      tokenUsage: { provider, upstreamProvider: provider, total: usage, last: usage } } });
    send({ method: "turn/completed", params: { threadId, turnId, turn: { id: turnId, status: "completed" } } });
  } else if (id !== undefined) send({ id, result: {} });
}
`, { mode: 0o700 });
}

// Use the same real PRP transport as the account-continuity suite. Only the
// external command differs from a deployed Pi pack, which CI does not install.
export async function taskWorker(db: Db, root: string, runnerBinary: string, origin: string) {
  const command = join(root, "task-provider.mjs");
  await installProvider(command, origin);
  const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
  async function launch(execution: NativeExecutionInput, environment: () => Readonly<Record<string, string>>) {
    const { companyId, runId } = execution.binding;
    const [run] = await db.$client`select runner_instance_id from heartbeat_runs where id = ${runId} and company_id = ${companyId}`;
    const runnerInstanceId = run.runner_instance_id;
    const normalizedSessionId = execution.session.normalizedSessionId!;
    const provider = execution.provider;
    if (provider.kind !== "pi_rpc") throw new Error("Expected Pi dispatch");
    return createNativeSessionBackend(execution, { runnerInstanceId, codexTransportFactory: recovery => {
      const bundle = createRunnerdCodexTransport({ provider: "pi_rpc", piProxyPath: command, piRpcModel: provider.model,
        piRpcThinkingLevel: provider.piRpcThinkingLevel, environment: environment(), runnerBinary,
        codexCommand: command, codexArgs: [], stateDirectory: join(root, normalizedSessionId),
        lifecyclePolicy: execution.session.lifecyclePolicy, resumeProviderSession: recovery?.persistedSession,
        providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
        prpIdentity: { runnerInstanceId, environmentLeaseId: execution.binding.executionWorkspaceId!, runId, normalizedSessionId,
          turnId: "turn-" + runId, itemId: "item-" + runId },
        controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
      });
      transports.push(bundle);
      return bundle.transport;
    } });
  }
  const worker = heartbeatService(db, { nativeSessionBackendFactory(execution, context) {
    if (!context?.runnerEnvironment) throw new Error("No Runner launch environment");
    const backend = launch(execution, context.runnerEnvironment);
    return {
      descriptor: async () => (await backend).descriptor(),
      openSession: async input => (await backend).openSession(input),
      recoverSession: async (session, opts) => (await backend).recoverSession!(session, opts),
    };
  } });
  return async (companyId: string, agentId: string, action: () => Promise<unknown>) => {
    // Keep HTTP wakes durable but queued until the local Runner worker takes them.
    closeProcessRunAdmission();
    try {
      await action();
      await worker.drainActiveRunExecutions();
    } finally {
      resetProcessRunAdmissionForTests();
    }
    try {
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
    } finally {
      for (const bundle of transports.splice(0)) await bundle.transport.close();
    }
  };
}
