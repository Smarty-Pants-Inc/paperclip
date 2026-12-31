// Ours: a deterministic agent that waits for somebody else's work. Every turn it says so on its task and books its next
// check in three hours, through the run-authenticated API, as a real agent does. From its fourth turn on it checks something else.
const base = process.env.PAPERCLIP_API_URL;
const headers = { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "Content-Type": "application/json" };
async function api(path, method = "GET", body) {
  const response = await fetch(`${base}/api${path}`, { method, headers, ...(body ? { body: JSON.stringify(body) } : {}) });
  const data = await response.json();
  if (!response.ok) throw new Error(`${method} ${path}: ${response.status} ${JSON.stringify(data)}`);
  return data;
}
const { contextSnapshot } = await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`);
const turnsBefore = (await api(`/issues/${contextSnapshot.issueId}/comments`)).filter(comment => comment.authorAgentId).length;
await api(`/issues/${contextSnapshot.issueId}`, "PATCH", {
  status: "in_progress",
  comment: "The page isn't there yet.",
  executionPolicy: { monitor: {
    nextCheckAt: new Date(Date.now() + 3 * 60 * 60 * 1_000).toISOString(), scheduledBy: "assignee",
    notes: `Check plan ${turnsBefore < 3 ? "A" : "B"}. Then tell Sam.`,
  } },
});
