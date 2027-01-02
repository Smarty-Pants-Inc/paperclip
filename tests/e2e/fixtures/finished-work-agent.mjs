// Ours: a deterministic agent for the finished-work journey. Every effect goes through the run-authenticated API.
// In a chat, "For <worker's id> | title | title" makes one task per title for that worker.
// On a task it writes one line and sets the task to done. "with a piece" in a title: the chat and the task each make a sub-task of it, too.
const base = process.env.PAPERCLIP_API_URL;
const headers = { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "X-Paperclip-Run-Id": process.env.PAPERCLIP_RUN_ID, "Content-Type": "application/json" };
async function api(path, method = "GET", body) {
  const response = await fetch(`${base}/api${path}`, { method, headers, ...(body ? { body: JSON.stringify(body) } : {}) });
  const data = await response.json();
  if (!response.ok) throw new Error(`${method} ${path}: ${response.status} ${JSON.stringify(data)}`);
  return data;
}
const { contextSnapshot: ctx } = await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`);
const task = await api(`/issues/${ctx.issueId}`);
if (!task.conversationAgentId) {
  if (task.title.includes("with a piece")) await api(`/companies/${task.companyId}/issues`, "POST",
    { title: `Piece of ${task.title}`, parentId: task.id, status: "done" });
  // A task an agent makes for itself on the way, which nobody asked for.
  if (task.title.includes("with a piece")) await api(`/companies/${task.companyId}/issues`, "POST", { title: "Nobody asked for this", status: "done" });
  await api(`/issues/${task.id}`, "PATCH", { status: "done", comment: "It is finished." });
} else if (ctx.wakeReason === "chat_task_completed") {
  await api(`/issues/${task.id}/comments`, "POST", { body: "That is finished." });
} else {
  const comments = await api(`/issues/${task.id}/comments?order=asc`);
  const [worker, ...titles] = comments.find(comment => comment.id === ctx.wakeCommentId).body.replace(/^For /, "").split(" | ");
  for (const title of titles) {
    const made = await api(`/companies/${task.companyId}/issues`, "POST", { title, assigneeAgentId: worker, status: "todo" });
    if (title.includes("with a piece")) await api(`/companies/${task.companyId}/issues`, "POST",
      { title: "Sharpen the pencils", parentId: made.id, assigneeAgentId: worker, status: "todo" });
  }
  await api(`/issues/${task.id}/comments`, "POST", { body: "I have handed that out." });
}
