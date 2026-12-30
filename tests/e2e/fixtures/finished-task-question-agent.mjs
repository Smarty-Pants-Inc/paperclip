// Ours: a deterministic agent for the flows of a question that outlives its task. Every effect goes through the API with the run's own key.
// It asks one question. "Finish at once" in its order: it then sets its task to done itself. Otherwise it does that once the person writes "hand it in".
// When the question is answered, it says so once and finishes the task again.
const base = process.env.PAPERCLIP_API_URL;
const headers = { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "Content-Type": "application/json", "X-Paperclip-Run-Id": process.env.PAPERCLIP_RUN_ID };
async function api(path, method = "GET", body) {
  const response = await fetch(`${base}/api${path}`, { method, headers, ...(body ? { body: JSON.stringify(body) } : {}) });
  const data = await response.json();
  if (!response.ok) throw new Error(`${method} ${path}: ${response.status} ${JSON.stringify(data)}`);
  return data;
}
const { issueId } = (await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`)).contextSnapshot;
const finish = () => api(`/issues/${issueId}`, "PATCH", { status: "done" });
const task = await api(`/issues/${issueId}`);
const [question] = await api(`/issues/${issueId}/interactions`);
if (!question) {
  await api(`/issues/${issueId}/interactions`, "POST", {
    kind: "ask_user_questions", title: "Colour of the gate", continuationPolicy: "wake_assignee",
    payload: { version: 1, questions: [{ id: "colour", prompt: "Which colour does the gate get?", selectionMode: "single", required: true, options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] },
  });
  if (/finish at once/i.test(task.description ?? "")) await finish();
} else if (question.status === "answered") {
  const chosen = question.result.answers[0].optionIds[0];
  await api(`/issues/${issueId}/comments`, "POST", { body: `The gate gets ${chosen}.` });
  await finish();
} else {
  const comments = await api(`/issues/${issueId}/comments`);
  if (comments.some((comment) => comment.authorUserId && /hand it in/i.test(comment.body))) await finish();
}
