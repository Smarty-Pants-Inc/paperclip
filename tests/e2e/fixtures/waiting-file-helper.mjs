// Another agent for waiting-file-on-task.fork.journey.ts: a process agent whose run posts a message with a picture on
// the task that its own task's description names, through the real API with the run's own key, then closes its task.
const base = `${process.env.PAPERCLIP_API_URL}/api`;
const headers = { authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "x-paperclip-run-id": process.env.PAPERCLIP_RUN_ID };
async function api(path, init = {}) {
  const response = await fetch(base + path, { ...init, headers: { ...headers, ...init.headers } });
  if (!response.ok) throw new Error(`${path}: ${response.status} ${await response.text()}`);
  return response.json();
}
const post = (method, body) => ({ method, headers: { "content-type": "application/json" }, body: JSON.stringify(body) });

const run = await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`);
const own = await api(`/issues/${run.contextSnapshot.issueId}`);
const target = await api(`/issues/${own.description.trim()}`);
const said = "Here is the cover I made.";
if (!(await api(`/issues/${target.id}/comments`)).some((comment) => comment.body.startsWith(said))) {
  const form = new FormData();
  const picture = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhWpE0QAAAABJRU5ErkJggg==", "base64");
  form.set("file", new Blob([picture], { type: "image/png" }), "picture.png");
  const uploaded = await api(`/companies/${target.companyId}/issues/${target.id}/attachments`, { method: "POST", body: form });
  await api(`/issues/${target.id}/comments`, post("POST", { body: said, attachmentIds: [uploaded.id] }));
}
await api(`/issues/${own.id}`, post("PATCH", { status: "done" }));
