#!/usr/bin/env node
// Serves the Paperclip Cloud broker boundary fixture over loopback HTTP, for a TEST stack that has no Cloud connector configured.
// usage: node serve-cloud-broker-fixture.mjs [PORT] [ENV_FILE]
// It prints (and writes to ENV_FILE) the environment the server needs; the connector accepts http only on loopback.
// The fixture answers status, sessions, claims, refresh and revoke for the "gmail.draft" profile (override with PROFILES=a,b).
import { createServer } from "node:http";
import { writeFileSync } from "node:fs";
import { cloudBrokerFixture } from "./cloud-broker-fixture.core.ts";

const port = Number(process.argv[2] ?? 3977);
const envFile = process.argv[3];
const baseUrl = `http://127.0.0.1:${port}`;
const broker = cloudBrokerFixture({ baseUrl, profiles: (process.env.PROFILES ?? "gmail.draft").split(",") });
const server = createServer(async (req, res) => {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const response = await broker.request(new URL(req.url ?? "/", baseUrl), { method: req.method, body: Buffer.concat(chunks).toString("utf8") });
  res.writeHead(response.status, { "content-type": "application/json" });
  res.end(Buffer.from(await response.arrayBuffer()));
});
server.listen(port, "127.0.0.1", () => {
  const env = {
    PAPERCLIP_CLOUD_CONNECTOR_BASE_URL: baseUrl,
    PAPERCLIP_CLOUD_CONNECTOR_INSTANCE_ID: broker.config.instanceId,
    PAPERCLIP_CLOUD_CONNECTOR_ENVIRONMENT: broker.config.environment,
    PAPERCLIP_CLOUD_CONNECTOR_SIGN_PRIVATE_KEY: broker.config.signPrivateKey,
    PAPERCLIP_CLOUD_CONNECTOR_SEAL_PRIVATE_KEY: broker.config.sealPrivateKey,
  };
  if (envFile) writeFileSync(envFile, Object.entries(env).map(([key, value]) => `${key}=${JSON.stringify(value)}`).join("\n") + "\n", { mode: 0o600 });
  console.log(JSON.stringify({ listening: baseUrl, envFile: envFile ?? null, keys: Object.keys(env) }));
});
