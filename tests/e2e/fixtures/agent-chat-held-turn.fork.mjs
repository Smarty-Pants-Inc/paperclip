// agent-chat.mjs, except that the turn of a message lasts until the file named as the first argument is there. A test that
// needs something to wait behind a running turn makes that file when it does. The turn of an answered card is the ordinary one.
import { existsSync } from "node:fs";

const base = process.env.PAPERCLIP_API_URL;
const api = async (path, body) => {
  const response = await fetch(`${base}/api${path}`, { method: body ? "POST" : "GET", ...(body ? { body: JSON.stringify(body) } : {}),
    headers: { Authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, "Content-Type": "application/json" } });
  if (!response.ok) throw new Error(`${path}: ${response.status}`);
  return response.json();
};
const { contextSnapshot } = await api(`/heartbeat-runs/${process.env.PAPERCLIP_RUN_ID}`);
if (contextSnapshot.interactionKind) await import("./agent-chat.mjs");
else {
  const say = body => api(`/issues/${contextSnapshot.issueId}/comments`, { body });
  await say("The turn is running.");
  const end = Date.now() + 90_000;
  while (!existsSync(process.argv[2]) && Date.now() < end) await new Promise(resolve => setTimeout(resolve, 50));
  await say("The turn is over.");
}
