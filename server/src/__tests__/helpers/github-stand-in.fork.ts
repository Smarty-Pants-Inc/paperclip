// Fork: GitHub for tests of whole runs. It answers under its own names over TLS and takes only sign-ins it gave out and that have not
// ended. Nothing of the product is replaced: the server's and the boxes' way to GitHub leads here.
import { execFileSync } from "node:child_process";
import { generateKeyPairSync, randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import http, { type IncomingMessage, type Server, type ServerResponse } from "node:http";
import https from "node:https";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { companySecretBindings, connectionGrants, toolApplications, toolConnectionInstalls, toolConnections, type Db } from "@paperclipai/db";
import { writeConnectionCredential } from "../../services/connection-credentials.js";
import { secretService } from "../../services/secrets.js";

const MINUTE = 60_000;
/** Where a box's proxy to this GitHub listens, in the box. */
export const GITHUB_PROXY_PORT = 8443;
export type GitHubStandIn = Awaited<ReturnType<typeof gitHubStandIn>>;

/** This process's own way to GitHub leads to that address. Every other one is as it was. */
export function fetchFromGitHubStandIn(url: string): typeof fetch {
  const own = globalThis.fetch;
  return (input, init) => {
    const asked = new URL(input instanceof Request ? input.url : input);
    return asked.hostname === "api.github.com" ? own(`${url}${asked.pathname}${asked.search}`, init) : own(input, init);
  };
}

/** GitHub: an App's installation, its sign-ins, two repositories. `root` is seen by the server and by every box. */
export async function gitHubStandIn(root: string) {
  const at = (name: string) => join(root, name);
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", at("github.key"), "-out", at("github.pem"),
    "-days", "1", "-subj", "/CN=github.com", "-addext", "subjectAltName=DNS:github.com,DNS:api.github.com"], { stdio: "ignore" });
  const signIns: { token: string; endsAt: number }[] = [];
  /** Which sign-in each command used, by its number from 1. */
  const uses: number[] = [];
  const github = { signIns, uses, ca: at("github.pem"), proxy: at("proxy.cjs"), url: "", close: async () => {},
    /** How long the next sign-ins last, in milliseconds. After these, an hour each. */
    lives: [] as number[] };
  const socket = at("github.sock");
  const answer = (req: IncomingMessage, res: ServerResponse) => {
    req.resume();
    const { pathname } = new URL(req.url!, "https://api.github.com");
    const say = (status: number, body: unknown, headers = {}) => res.writeHead(status, { "content-type": "application/json", ...headers }).end(JSON.stringify(body));
    if (/^\/app\/installations\/\d+$/.test(pathname)) return say(200, { account: { login: "example-org" }, app_slug: "example-app", repository_selection: "all" });
    if (/^\/app\/installations\/\d+\/access_tokens$/.test(pathname)) {
      const signIn = { token: `ghs_${randomUUID().replaceAll("-", "")}`, endsAt: Date.now() + (github.lives.shift() ?? 60 * MINUTE) };
      signIns.push(signIn);
      return say(201, { token: signIn.token, expires_at: new Date(signIn.endsAt).toISOString() });
    }
    if (pathname.startsWith("/users/")) return say(200, { id: 7, login: "example-app[bot]", type: "Bot" });
    const [scheme, sent = ""] = (req.headers.authorization ?? "").split(" ");
    const token = scheme === "Basic" ? Buffer.from(sent, "base64").toString().split(":")[1] : sent;
    const used = signIns.findIndex(signIn => signIn.token === token && signIn.endsAt > Date.now()) + 1;
    if (!used) return say(401, { message: "Bad credentials" }, { "www-authenticate": 'Basic realm="GitHub"' });
    uses.push(used);
    if (!pathname.endsWith("/info/refs")) return say(200, { full_name: pathname.slice("/repos/".length), sign_in: used });
    const line = (text: string) => (text.length + 4).toString(16).padStart(4, "0") + text;
    res.writeHead(200, { "content-type": "application/x-git-upload-pack-advertisement" })
      .end(`${line("# service=git-upload-pack\n")}0000${line(`${"a".repeat(40)} HEAD\0agent=stand-in\n`)}0000`);
  };
  const plain = http.createServer(answer), named = https.createServer({ key: await readFile(at("github.key")), cert: await readFile(at("github.pem")) }, answer);
  await new Promise<void>(resolve => plain.listen(0, "127.0.0.1", resolve));
  await new Promise<void>(resolve => named.listen(socket, resolve));
  github.url = `http://127.0.0.1:${(plain.address() as AddressInfo).port}`;
  const close = (server: Server | https.Server) => new Promise<void>(resolve => { server.close(() => resolve()); server.closeAllConnections(); });
  github.close = async () => { await close(plain); await close(named); };
  // A box has a network of its own: its proxy leads here.
  await writeFile(github.proxy, `const { createConnection, createServer } = require("node:net");
createServer(client => client.once("data", () => {
  const github = createConnection(${JSON.stringify(socket)});
  for (const end of [client, github]) end.on("error", () => { client.destroy(); github.destroy(); });
  client.write("HTTP/1.1 200 OK\\r\\n\\r\\n");
  client.pipe(github).pipe(client);
})).listen(${GITHUB_PROXY_PORT}, "127.0.0.1", () => console.log("up"));
`);
  return github;
}

/** A GitHub connection: the agent's own App, or its own account when it has a `token`; the company's shared App; or a person's own account. */
export async function connectGitHub(t: { db: Db; companyId: string; agentId: string }, github: GitHubStandIn, repositories: string[], kind: "agent" | "organization" | "user", person?: string,
  { installed = true, token = undefined as string | undefined } = {}) {
  const applicationId = randomUUID(), connectionId = randomUUID(), grantId = randomUUID(), { db, companyId } = t;
  const app = kind !== "user" && !(kind === "agent" && token);
  await db.insert(toolApplications).values({ id: applicationId, companyId, name: applicationId, type: "mcp_http" });
  await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: connectionId, uid: connectionId, transport: "mcp_remote",
    enabled: true, status: "active", credentialPolicy: ({ agent: "per_agent", organization: "shared", user: "per_user" } as const)[kind],
    config: { sourceTemplateKey: "github", ...(app ? { connectionMethodKey: "app-installation",
      methodConfig: { appId: "12", installationId: "34", repositories: repositories.join(","), permissionProfile: "author" } } : {}) } });
  if (installed) await db.insert(toolConnectionInstalls).values({ companyId, connectionId, ...(kind === "agent" ? { targetType: "agent", targetId: t.agentId } : { targetType: "company", targetId: companyId }) });
  const refs = [];
  if (app) {
    const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048, privateKeyEncoding: { type: "pkcs1", format: "pem" }, publicKeyEncoding: { type: "spki", format: "pem" } });
    const secret = await secretService(db).create(companyId, { name: `App key ${connectionId}`, provider: "local_encrypted", value: privateKey });
    const ref = { secretId: secret.id, configPath: "credentials.privateKey" };
    await db.insert(companySecretBindings).values({ companyId, targetType: "tool_connection", targetId: connectionId, ...ref });
    refs.push({ ...ref, versionSelector: "latest" as const });
  }
  if (token) {
    const { secret } = await writeConnectionCredential(db, { companyId, connectionName: "GitHub", configPath: "oauth.access_token", label: "Account", value: token, ownerUserId: person });
    refs.push({ secretId: secret.id, configPath: "oauth.access_token", versionSelector: "latest" as const });
    github.signIns.push({ token, endsAt: Infinity });
  }
  await db.insert(connectionGrants).values({ id: grantId, companyId, connectionId, kind, status: "active", credentialSecretRefs: refs,
    providerTenant: token ? { github: { userId: "42", login: "ben", installationCount: 1, repositoryCount: 1, repositorySelection: "all", installationIds: ["1"], installationOwnerLogins: ["ben"] } } : {},
    subjectAgentId: kind === "agent" ? t.agentId : null, subjectUserId: person ?? null });
  return { connectionId, grantId };
}
