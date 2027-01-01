// Process adapter for the app note case. Wait for the test to finish any
// mid-turn edit, then call the real agent route with this run's own token.
async function readModel() {
  const barrier = process.argv[2];
  const run = process.env.PAPERCLIP_RUN_ID;
  const linkId = await (await fetch(`${barrier}/${run}`)).text();
  const response = await fetch(`${process.argv[3]}/api/agents/me/primary-agent-links/${linkId}/acts`, {
    method: "POST",
    headers: {
      authorization: `Bearer ${process.env.PAPERCLIP_API_KEY}`,
      "x-paperclip-run-id": run, "content-type": "application/json",
    },
    body: JSON.stringify({ operation: "agent.model.read", idempotencyKey: run }),
  });
  const { code, error } = await response.json();
  await fetch(barrier, { method: "POST", body: JSON.stringify({ status: response.status, code: code ?? null, error }) });
}
void readModel();
