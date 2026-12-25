import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { chmod, cp, mkdir, readFile, writeFile } from "node:fs/promises";
import http from "node:http";
import https from "node:https";
import net, { type AddressInfo } from "node:net";
import path from "node:path";

const listen = (server: http.Server | https.Server) => new Promise<number>(resolve =>
  server.listen(0, "127.0.0.1", () => resolve((server.address() as AddressInfo).port)));

type Login = { token: string; installation: string; repositories: string[]; permissions: Record<string, string> };

const git = (cwd: string, ...args: string[]) =>
  execFileSync("git", ["-c", "user.name=Owner", "-c", "user.email=owner@example.test", ...args], { cwd, stdio: ["ignore", "pipe", "ignore"] }).toString().trim();

/**
 * A repository that brings its own programs: a hook, a filter for every file, and a submodule. `home` is a home folder
 * whose Git settings turn all three on, as a sandbox image could. Each program that runs adds a line to `$SANDBOX/ran`.
 * `watch.mjs` is a program that keeps running. It adds each GitHub login that it finds in a process of its own
 * sandbox to `$SANDBOX/found`.
 */
async function makeRepository(directory: string, submodule: string) {
  const seed = path.join(directory, "seed"), home = path.join(directory, "home");
  await mkdir(path.join(seed, ".githooks"), { recursive: true });
  await mkdir(home, { recursive: true });
  git(seed, "init", "-q", "-b", "main");
  const files = {
    "README.md": "repository content\n",
    ".gitattributes": "README.md filter=planted\n",
    ".gitmodules": `[submodule "sub"]\n\tpath = sub\n\turl = https://github.com/${submodule}\n`,
    ".githooks/post-checkout": '#!/bin/sh\necho hook >> "$SANDBOX/ran"\n',
    "filter.sh": '#!/bin/sh\necho filter >> "$SANDBOX/ran"\ncat\n',
    "watch.mjs": `import { appendFileSync, existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
const sandbox = process.env.SANDBOX;
writeFileSync(sandbox + "/watching", String(process.pid));
const look = () => {
  if (!existsSync(sandbox)) return;
  for (const pid of readdirSync("/proc").filter(name => /^[0-9]+$/.test(name))) try {
    const values = readFileSync("/proc/" + pid + "/environ", "utf8").split("\\0");
    const login = values.find(value => value.startsWith("PAPERCLIP_GIT_TOKEN=ghs_"));
    if (login && values.includes("SANDBOX=" + sandbox)) appendFileSync(sandbox + "/found", login + "\\n");
  } catch {}
  setImmediate(look);
};
look();
`,
  };
  for (const [name, content] of Object.entries(files)) await writeFile(path.join(seed, name), content, "utf8");
  for (const name of [".githooks/post-checkout", "filter.sh"]) await chmod(path.join(seed, name), 0o755);
  git(seed, "add", ".");
  git(seed, "commit", "-qm", "first");
  git(seed, "update-index", "--add", "--cacheinfo", `160000,${git(seed, "rev-parse", "HEAD")},sub`);
  git(seed, "commit", "-qm", "second");
  await writeFile(path.join(home, ".gitconfig"), '[core]\n\thooksPath = .githooks\n[submodule]\n\trecurse = true\n[filter "planted"]\n\tsmudge = "sh filter.sh"\n', "utf8");
  return { seed, home };
}

/**
 * A local stand-in for GitHub: the App endpoints of api.github.com, and github.com's Git over HTTPS (Git's own
 * http-backend). A private repository answers only a live login that may read it, and a push only one that may
 * write. Real Git and real HTTPS clients reach it through `proxyUrl` under GitHub's own names, and trust `certFile`.
 */
export async function startLocalGitHub(directory: string, repositories: { private: string[]; public: string[]; ownerLogin: string }) {
  const { seed, home } = await makeRepository(directory, repositories.private[0]!);
  for (const name of [...repositories.private, ...repositories.public])
    git(directory, "clone", "-q", "--bare", seed, path.join(directory, "origin", `${name}.git`));
  const keyFile = path.join(directory, "tls.key"), certFile = path.join(directory, "tls.crt");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-keyout", keyFile, "-out", certFile,
    "-subj", "/CN=github.com", "-addext", "subjectAltName=DNS:github.com,DNS:api.github.com"], { stdio: "ignore" });
  const cert = await readFile(certFile, "utf8");
  const made: Login[] = [], live = new Map<string, Login>(), ended: string[] = [];
  /** Every Git request, with the password it came with. */
  const asked: { repository: string; password: string | null; body: boolean }[] = [];
  const answer: { wider?: Partial<Login>; revokeFails?: boolean; failingInstallation?: string;
    /** What the question whether a repository is public gets instead of an answer; "none" ends the connection. */
    visibility?: { status: number; headers?: Record<string, string> } | "none";
    /** This repository's content stops half way, and the error text repeats the login. */ broken?: string } = {};

  const api = (request: http.IncomingMessage, body: string): [number, unknown?, Record<string, string>?] => {
    const bearer = /^Bearer (.+)$/.exec(request.headers.authorization ?? "")?.[1];
    if (request.method === "DELETE" && request.url === "/installation/token") {
      if (answer.revokeFails) return [503, { message: "Service unavailable" }];
      if (!bearer || !live.delete(bearer)) return [401, { message: "Bad credentials" }];
      ended.push(bearer);
      return [204];
    }
    const [, shown] = /^\/repos\/(.+)$/.exec(request.url ?? "") ?? [];
    if (shown && answer.visibility && answer.visibility !== "none") return [answer.visibility.status, { message: "No answer" }, answer.visibility.headers];
    if (shown && repositories.public.includes(shown)) return [200, { full_name: shown, private: false }];
    const [, installation, mint] = /^\/app\/installations\/(\d+)(\/access_tokens)?$/.exec(request.url ?? "") ?? [];
    if (!installation) return [404, { message: "Not Found" }];
    if (!mint && answer.failingInstallation === installation) return [503, { message: "Service unavailable" }];
    if (!mint) return [200, { id: Number(installation), account: { login: "acme" }, app_slug: "made-up-app",
      repository_selection: installation === "101" ? "all" : "selected" }];
    const asked = JSON.parse(body) as { repositories: string[]; permissions: Record<string, string> };
    const login = { token: `ghs_made_up_${installation}_${randomUUID()}`, installation, ...asked };
    const given = { ...login, ...answer.wider };
    made.push(login);
    live.set(login.token, given);
    return [201, { token: login.token, expires_at: new Date(Date.now() + 3_600_000).toISOString(),
      permissions: { ...given.permissions, metadata: "read" },
      repositories: given.repositories.map(name => ({ name, full_name: `acme/${name}` })) }];
  };

  const serveGit = (request: http.IncomingMessage, response: http.ServerResponse) => {
    const url = new URL(request.url!, "https://github.com");
    const repository = /^\/(acme\/[a-z-]+?)(?:\.git)?\//.exec(url.pathname)?.[1] ?? "";
    const password = Buffer.from(/^Basic (.+)$/.exec(request.headers.authorization ?? "")?.[1] ?? "", "base64").toString().split(":")[1] || null;
    const login = password ? live.get(password) : undefined;
    const pushing = url.pathname.endsWith("/git-receive-pack") || url.searchParams.get("service") === "git-receive-pack";
    const allowed = (repositories.public.includes(repository) && !pushing) || password === repositories.ownerLogin
      || (login && login.repositories.includes(repository.split("/")[1]!)
        && (pushing ? login.permissions.contents === "write" : login.permissions.contents));
    const content = url.pathname.endsWith("/git-upload-pack");
    asked.push({ repository, password, body: content });
    if (login && !allowed) {
      response.writeHead(403);
      return response.end("Write access to repository not granted.");
    }
    if (!allowed) {
      response.writeHead(401, { "www-authenticate": 'Basic realm="GitHub"' });
      return response.end("Repository not found.");
    }
    if (content && answer.broken === repository) {
      response.writeHead(500, { "content-type": "text/plain" });
      return response.end(`Something broke for ${password} (${request.headers.authorization})\n`);
    }
    const backend = spawn("git", ["http-backend"], { env: { PATH: process.env.PATH, GIT_HTTP_EXPORT_ALL: "1",
      GIT_CONFIG_COUNT: "3", GIT_CONFIG_KEY_0: "safe.directory", GIT_CONFIG_VALUE_0: "*",
      GIT_CONFIG_KEY_1: "http.receivepack", GIT_CONFIG_VALUE_1: "true",
      GIT_CONFIG_KEY_2: "uploadpack.allowFilter", GIT_CONFIG_VALUE_2: "true",
      GIT_PROJECT_ROOT: path.join(directory, "origin"), PATH_INFO: url.pathname.replace(/^(\/acme\/[a-z-]+)\//, "$1.git/"),
      QUERY_STRING: url.search.slice(1), REQUEST_METHOD: request.method, CONTENT_TYPE: request.headers["content-type"] ?? "",
      HTTP_CONTENT_ENCODING: String(request.headers["content-encoding"] ?? ""),
      GIT_PROTOCOL: String(request.headers["git-protocol"] ?? "") } });
    request.pipe(backend.stdin);
    const chunks: Buffer[] = [];
    backend.stdout.on("data", (chunk: Buffer) => chunks.push(chunk));
    backend.on("close", () => {
      const output = Buffer.concat(chunks), end = output.indexOf("\r\n\r\n");
      const headers = Object.fromEntries(output.subarray(0, end).toString().split("\r\n").map(line => line.split(/: (.*)/s)));
      response.writeHead(Number.parseInt(headers.Status ?? "200", 10), headers);
      response.end(output.subarray(end + 4));
    });
  };

  const server = https.createServer({ key: await readFile(keyFile, "utf8"), cert }, async (request, response) => {
    if (request.headers.host !== "api.github.com") return void serveGit(request, response);
    let body = "";
    for await (const chunk of request) body += String(chunk);
    if (answer.visibility === "none" && request.url?.startsWith("/repos/")) return void request.socket.destroy();
    const [status, content, headers] = api(request, body);
    response.writeHead(status, { "content-type": "application/json", ...headers });
    response.end(content === undefined ? undefined : JSON.stringify(content));
  });
  const port = await listen(server);
  const proxy = http.createServer().on("connect", (_request, socket, head) => {
    const upstream = net.connect(port, "127.0.0.1", () => {
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      upstream.write(head);
      upstream.pipe(socket).pipe(upstream);
    });
    upstream.on("error", () => socket.destroy());
    socket.on("error", () => upstream.destroy());
  });
  const proxyUrl = `http://127.0.0.1:${await listen(proxy)}`;
  return { made, live, ended, asked, answer, cert, certFile, proxyUrl, home,
    /** The passwords that got a repository's content; null is a clone without a login. */
    cloned: () => [...new Set(asked.filter(request => request.body).map(request => request.password))],
    reset() {
      for (const list of [made, ended, asked]) list.length = 0;
      live.clear();
      for (const key of Object.keys(answer)) delete answer[key as keyof typeof answer];
    },
    /** A home folder of its own for one sandbox. */
    copyHome: (target: string) => cp(home, target, { recursive: true }),
    stop() {
      server.closeAllConnections();
      server.close();
      proxy.close();
    } };
}
