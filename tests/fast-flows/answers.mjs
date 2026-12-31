#!/usr/bin/env node
// The agent for the flows in Slack, started by the server in place of the program `pi`: only an agent of that kind has a last word that
// goes back to Slack. It says which words it read last on its task. Before there is one, the server tries it out and wants a "hello".
const { PAPERCLIP_API_URL: base, PAPERCLIP_API_KEY: key, PAPERCLIP_RUN_ID: run } = process.env;
async function api(path) {
  const r = await fetch(`${base}/api${path}`, { headers: { authorization: `Bearer ${key}` } });
  if (!r.ok) throw new Error(`${r.status} ${path} ${await r.text()}`);
  return r.json();
}
async function lastWords() {
  const { issueId } = (await api(`/heartbeat-runs/${run}`)).contextSnapshot;
  const said = (await api(`/issues/${issueId}/comments?order=asc`)).filter((c) => !c.authorAgentId).map((c) => c.body);
  return `I read: ${said.at(-1) ?? (await api(`/issues/${issueId}`)).title}`;
}
if (process.argv.includes('--list-models')) console.log('provider  model  context  max-out  thinking  images\nmade-up   one    200K     32K      no        no');
else {
  const message = { role: 'assistant', content: [{ type: 'text', text: run ? await lastWords() : 'hello' }], stopReason: 'stop', usage: { input: 1, output: 1, cost: { total: 0 } } };
  for (const event of [{ type: 'agent_start' }, { type: 'turn_start' }, { type: 'message_end', message }, { type: 'turn_end', message, toolResults: [] }, { type: 'agent_end', messages: [message] }]) console.log(JSON.stringify(event));
}
