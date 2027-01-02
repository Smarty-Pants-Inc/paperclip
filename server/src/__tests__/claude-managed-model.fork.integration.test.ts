// The whole server, PostgreSQL, runnerd and Claude Code over ACPX. Only the Messages API is scripted.
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { dirname, delimiter, resolve } from "node:path";
import { claudeCliPath } from "@agentclientprotocol/claude-agent-acp/dist/acp-agent.js";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { ended, runsOf, startServer, until, type Json, type Server } from "./helpers/moved-task-server.js";

describe("a Claude conversation across two runs", () => {
  let server: Server;
  let baseUrl: string;
  const key = randomUUID();
  let revision: string;
  let firstAnswer: string;
  let sawFirstAnswer: boolean;
  const modelApi = createServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += chunk;
    if (req.url?.includes("count_tokens")) return res.end('{"input_tokens":1}');
    if (!req.url?.startsWith("/v1/messages")) return res.end('{"data":[],"has_more":false}');
    const { model, stream, messages, tools } = JSON.parse(raw);
    const message = { id: "msg_" + randomUUID(), type: "message", role: "assistant", model,
      content: [], stop_reason: null, stop_sequence: null, usage: { input_tokens: 1, output_tokens: 0 } };
    if (!stream) return res.end(JSON.stringify({ ...message, content: [{ type: "text", text: "Hello" }], stop_reason: "end_turn" }));
    // Echo only the synthetic value, and only when the saved connection supplied it.
    const content = messages.at(-1)?.content;
    const probe = !tools?.some((tool: Json) => tool.name === "mcp__paperclip__paperclip_finish");
    const reply = revision === "1" ? firstAnswer : "Counted the red boxes.";
    const text = probe ? "Hello" : req.headers["x-api-key"] === key ? reply + " Checked " + key : reply;
    const finish = !probe && !(Array.isArray(content) && content.some(part => part.type === "tool_result"));
    if (finish && revision === "2") {
      sawFirstAnswer = messages.some((m: Json) => m.role === "assistant" && JSON.stringify(m.content).includes(firstAnswer));
    }
    const result = { reportedWorkDisposition: "done", summary: "Counted the boxes.", evidence: [{ ref: "fixture:count" }],
      verification: [{ commandOrCheck: "Count boxes", status: "passed" }],
      completionClaim: { contractRevision: revision, objectiveSatisfied: true,
        criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: ["fixture:count"] }], remainingWork: [] } };
    const frames = [
      { type: "message_start", message },
      { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } },
      { type: "content_block_delta", index: 0, delta: { type: "text_delta", text } },
      { type: "content_block_stop", index: 0 },
      ...(finish ? [
        { type: "content_block_start", index: 1, content_block: { type: "tool_use", id: "toolu_" + randomUUID(),
          name: "mcp__paperclip__paperclip_finish", input: {} } },
        { type: "content_block_delta", index: 1, delta: { type: "input_json_delta", partial_json: JSON.stringify(result) } },
        { type: "content_block_stop", index: 1 },
      ] : []),
      { type: "message_delta", delta: { stop_reason: finish ? "tool_use" : "end_turn", stop_sequence: null }, usage: { output_tokens: 1 } },
      { type: "message_stop" },
    ];
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.end(frames.map(frame => `event: ${frame.type}\ndata: ${JSON.stringify(frame)}\n\n`).join(""));
  });

  beforeAll(async () => {
    const runner = resolve(import.meta.dirname, "../../../packages/paperclip-runner");
    if (!existsSync(resolve(runner, "dist/cli/acpx-runtime-sidecar.cjs"))) {
      execFileSync(process.execPath, ["scripts/build-verified-provider-entrypoints.mjs"], { cwd: runner });
    }
    modelApi.listen(0, "127.0.0.1");
    await once(modelApi, "listening");
    baseUrl = "http://127.0.0.1:" + (modelApi.address() as AddressInfo).port;
    server = await startServer({
      PATH: dirname(await claudeCliPath()) + delimiter + process.env.PATH,
      PAPERCLIP_RUNNER_BINARY: process.env.PAPERCLIP_RUNNER_BINARY ?? defaultCapabilityRunnerdBinary(),
      NODE_OPTIONS: "", ENABLE_TOOL_SEARCH: "false", CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
    });
  }, 600_000);
  afterAll(async () => { modelApi.close(); await server?.stop(); }, 120_000);

  it.each([
    ["environment", "claude-opus-5-5"],
    ["connection", "claude-opus-5-5"],
    ["connection", "glm-5"],
  ])("resumes with the address from the %s and model %s", async (source, model) => {
    const { api, db } = server;
    const { id: companyId } = await api("create company", "POST", "/companies", { name: "Conversation " + randomUUID() });
    const managed = source === "connection";
    const saved = managed && await api("save connection", "POST", `/companies/${companyId}/ai-connections`, {
      name: "Test gateway", provider: "anthropic", method: "api_key", ownership: "shared", allAgents: true, agentIds: [], apiKey: key,
      routing: { kind: "gateway", protocol: "messages", auth: "api_key", baseUrl, models: [{ id: model }] },
    });
    const { id: agentId } = await api("create agent", "POST", `/companies/${companyId}/agents`, {
      name: "Reader", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "acpx", acpxAgent: "claude", model, lifecycleMode: "per_turn",
        ...(managed ? {} : { env: { ANTHROPIC_BASE_URL: baseUrl, ANTHROPIC_API_KEY: randomUUID() } }) },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true },
        ...(managed ? { aiConnection: { provider: "anthropic", method: "api_key", mode: "shared",
          connectionId: saved.connectionId, grantId: saved.grantId } } : {}) },
    });
    await until("agent setup", async () => !["paused", "pending_approval"].includes((await api("agent", "GET", `/agents/${agentId}`)).status));
    firstAnswer = "Green count " + randomUUID();
    sawFirstAnswer = false;
    revision = "1";
    const { id } = await api("create task", "POST", `/companies/${companyId}/issues`, {
      title: "Count the green boxes", assigneeAgentId: agentId, status: "todo",
    });
    async function checkpoint(commentId?: string) {
      const run = await until("message run", async () => (await runsOf(server, companyId, id))
        .find(row => !commentId || row.wakeCommentIds.includes(commentId)));
      const result = await ended(server, companyId, id, run.id);
      expect(result.status, [result.errorCode, result.error].join(" ")).toBe("succeeded");
      const [row] = await db.execute<Json>(sql`select runner_profile_json->'sessionCheckpoint' as checkpoint,
        to_jsonb(r)::text as stored, (select json_agg(e)::text from heartbeat_run_events e where e.run_id = r.id) as events
        from heartbeat_runs r where id = ${run.id}`);
      if (managed) {
        expect((row!.stored + row!.events).includes(key)).toBe(false);
        expect(row!.events.includes("Checked ***REDACTED***")).toBe(true);
      }
      return row!.checkpoint;
    }
    const first = await checkpoint();
    revision = "2";
    const comment = await api("follow up", "POST", `/issues/${id}/comments`, { body: "Now count the red ones." });
    const next = await checkpoint(comment.id);
    for (const saved of [first, next]) {
      expect.soft(saved.providerIdentity).toMatchObject({ requestedModel: model, effectiveModel: model });
    }
    expect.soft(sawFirstAnswer, "Claude received the first assistant reply on the follow-up").toBe(true);
    expect.soft(next.providerIdentity.agentSessionId).toBe(first.providerIdentity.agentSessionId);
    expect(first.providerSessionId).toBeTruthy();
    expect(next.providerSessionId).toBe(first.providerSessionId);
  }, 300_000);
});
