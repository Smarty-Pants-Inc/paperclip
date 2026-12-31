// Ours: a deterministic agent that works with tools. "Use tools for N s" opens a tool gateway session with its run's own
// credentials and asks it for tools again and again: each ask writes the audit rows a real tool call writes. No provider call.
const base = process.env.PAPERCLIP_API_URL;
const headers = { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "Content-Type": "application/json" };
async function api(path, init = {}) {
  const response = await fetch(`${base}/api${path}`, { ...init, headers: { ...headers, ...init.headers } });
  const data = await response.json();
  if (!response.ok) throw new Error(`${path}: ${response.status} ${JSON.stringify(data)}`);
  return data;
}
const run = await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`);
const { issueId, wakeCommentId } = run.contextSnapshot;
const comments = await api(`/issues/${issueId}/comments?order=asc`);
const seconds = Number(/use tools for (\d+) s/i.exec(comments.find((c) => c.id === wakeCommentId)?.body ?? "")?.[1] ?? 0);
if (!seconds) process.exit(0);
const session = await api("/tool-gateway/sessions", { method: "POST", body: JSON.stringify({ issueId }) });
const end = Date.now() + seconds * 1000;
let calls = 0;
while (Date.now() < end) {
  await api("/tool-gateway/tools", { headers: { "x-paperclip-tool-gateway-token": session.token } });
  calls += 1;
  await new Promise((resolve) => setTimeout(resolve, 200));
}
await api(`/issues/${issueId}/comments`, { method: "POST", body: JSON.stringify({ body: `Finished after ${calls} tool calls.` }) });
