#!/usr/bin/env node
// Test only, in place of the codex command: answers once through the run's own
// API access, like a real agent. No model is called.
if (process.argv.includes("--version")) { console.log("codex-cli 0.0.0 (no-computer fixture)"); process.exit(0); }
for await (const chunk of process.stdin) void chunk;
const print = (text) => { for (const event of [{ type: "thread.started", thread_id: "no-computer-fixture" },
  { type: "item.completed", item: { type: "agent_message", text } },
  { type: "turn.completed", usage: { input_tokens: 1, output_tokens: 1 } }]) console.log(JSON.stringify(event)); };
// The connection test that creating an agent runs has no task.
if (!process.env.PAPERCLIP_RUN_ID) { print("hello"); process.exit(0); }
const headers = { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "Content-Type": "application/json",
  "X-Paperclip-Run-Id": process.env.PAPERCLIP_RUN_ID };
async function api(path, method = "GET", body) {
  const response = await fetch(`${process.env.PAPERCLIP_API_URL}/api${path}`,
    { method, headers, ...(body ? { body: JSON.stringify(body) } : {}) });
  if (!response.ok) throw new Error(`${method} ${path}: ${response.status} ${await response.text()}`);
  return response.json();
}
const run = await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`);
const task = await api(`/issues/${run.contextSnapshot.issueId}`);
const reply = task.conversationAgentId ? "The chat answer is here." : "The task is done.";
if (task.conversationAgentId) await api(`/issues/${task.id}/comments`, "POST", { body: reply });
else await api(`/issues/${task.id}`, "PATCH", { status: "done", comment: reply });
print(reply);
