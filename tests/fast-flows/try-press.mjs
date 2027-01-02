// A process agent for the local printer. Only the decision goes in the task.
const base = process.env.PAPERCLIP_API_URL + '/api';
const headers = { authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`, 'content-type': 'application/json' };
async function api(path, method = 'GET', data) {
  const response = await fetch(base + path, { method, headers, body: JSON.stringify(data) });
  if (!response.ok) throw new Error(`Fixture request failed: ${response.status}`);
  return response.json();
}

const runId = process.env.PAPERCLIP_RUN_ID;
const { issueId } = (await api(`/heartbeat-runs/${runId}`)).contextSnapshot;
const { description: tool } = await api(`/issues/${issueId}`);
const session = await api('/tool-gateway/sessions', 'POST', { runId, issueId });
const call = await fetch(base + '/tool-gateway/tools/call', {
  method: 'POST',
  headers: { 'x-paperclip-tool-gateway-token': session.token, 'content-type': 'application/json' },
  body: JSON.stringify({ tool, parameters: {} }),
});
await api(`/issues/${issueId}`, 'PATCH', { status: 'done', comment: `Printer response: ${call.status}` });
