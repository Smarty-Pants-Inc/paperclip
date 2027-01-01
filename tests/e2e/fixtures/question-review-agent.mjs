// Ours: a deterministic agent for the answered-question journey. Its first run on a task asks one question and leaves
// the task in review; the run the answer starts finishes the task. Every effect goes through the run-authenticated API.
const headers = { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "Content-Type": "application/json" };
async function api(path, method = "GET", body) {
  const response = await fetch(`${process.env.PAPERCLIP_API_URL}/api${path}`, { method, headers, body: body && JSON.stringify(body) });
  if (!response.ok) throw new Error(`${method} ${path}: ${response.status} ${await response.text()}`);
  return response.json();
}
const { contextSnapshot: { issueId } } = await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`);
if ((await api(`/issues/${issueId}/interactions`)).length) {
  await api(`/issues/${issueId}`, "PATCH", { status: "done" });
} else {
  await api(`/issues/${issueId}/interactions`, "POST", {
    kind: "ask_user_questions",
    title: "Where does the walk go?",
    continuationPolicy: "wake_assignee",
    payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [{
      id: "place", prompt: "Rain is coming. Where does the walk go?", required: true, answerMode: "single_select",
      options: [{ id: "hall", label: "Move it to the hall" }, { id: "outside", label: "Stay outside" }],
    }] } },
  });
  await api(`/issues/${issueId}`, "PATCH", { status: "in_review" });
}
