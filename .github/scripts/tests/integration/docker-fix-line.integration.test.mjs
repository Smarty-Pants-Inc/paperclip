// Run explicitly with node --test, a local Docker daemon + Buildx, docker-registry
// (Distribution 2), git, bash and jq. Only the external GitHub API is scripted.
// The registry is bound to loopback, in memory, and dies with this test.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { closeSync, mkdtempSync, openSync, readFileSync, rmSync, watch, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { parse } from "yaml";

const workflow = parse(readFileSync(new URL("../../../workflows/docker-fix-line.yml", import.meta.url), "utf8"));
const build = workflow.jobs["build-and-push"];

async function registry(t, cwd, env) {
  const config = join(cwd, "registry.yml");
  writeFileSync(config, "version: 0.1\nlog:\n  formatter: json\nstorage:\n  inmemory: {}\nhttp:\n  addr: 127.0.0.1:0\n");
  // Write to a file, not a pipe: synchronous Docker clients must not block
  // the registry on a full log buffer. Wait for its actual listening address.
  const log = join(cwd, "registry.log");
  const fd = openSync(log, "w");
  const host = await new Promise((resolve, reject) => {
    const watcher = watch(log, () => {
      const address = readFileSync(log, "utf8").match(/listening on (127\.0\.0\.1:\d+)/);
      if (address) {
        watcher.close();
        resolve(address[1]);
      }
    });
    const child = spawn("docker-registry", ["serve", config], { cwd, env, stdio: ["ignore", "ignore", fd] });
    closeSync(fd);
    child.on("error", reject);
    child.on("close", () => reject(new Error("Registry exited before listening")));
    t.after(async () => {
      watcher.close();
      if (child.kill()) await once(child, "close");
    });
  });
  return { host, requests: () => readFileSync(log, "utf8").trim().split("\n").map((line) => JSON.parse(line)) };
}

test("daily and manual publications use immutable Git commits and verified registry digests", { timeout: 90_000 }, async (t) => {
  const cwd = mkdtempSync(join(tmpdir(), "docker-fix-line-"));
  const env = {
    HOME: cwd, PATH: cwd + ":" + process.env.PATH,
    DOCKER_HOST: "unix:///var/run/docker.sock",
    GITHUB_OUTPUT: join(cwd, "output"), GITHUB_STEP_SUMMARY: join(cwd, "summary"),
    GITHUB_REPOSITORY_OWNER: "Example", GITHUB_EVENT_NAME: "push",
    GIT_AUTHOR_NAME: "Example", GIT_COMMITTER_NAME: "Example",
    GIT_AUTHOR_EMAIL: "build@example.invalid", GIT_COMMITTER_EMAIL: "build@example.invalid",
  };
  const run = (cmd, args, extra = {}) => execFileSync(cmd, args, {
    cwd, env: { ...env, ...extra }, encoding: "utf8", stdio: "pipe", timeout: 30_000,
  }).trim();
  const git = (...args) => run("git", args);
  const docker = (...args) => run("docker", args);
  const tags = new Set();
  t.after(() => {
    try {
      for (const tag of tags) docker("image", "rm", tag);
    } finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  });
  const { host, requests } = await registry(t, cwd, env);
  const step = (id, extra = {}) => {
    const { run: script } = [...workflow.jobs.resolve.steps, ...build.steps].find((s) => s.id === id);
    writeFileSync(env.GITHUB_OUTPUT, "");
    const log = run("bash", ["-eo", "pipefail", "-c", script], extra);
    const out = readFileSync(env.GITHUB_OUTPUT, "utf8").trim().split("\n").filter(Boolean);
    return { log, ...Object.fromEntries(out.map((line) => line.split("="))) };
  };
  writeFileSync(join(cwd, "gh"), `#!/bin/sh
case "$3" in
  orgs/Example/packages/container/paperclip-v2) visibility=$VISIBILITY ;;
  orgs/Example/packages/container/paperclip-fix-line-buildcache) visibility=\${CACHE_VISIBILITY:-private} ;;
  *) exit 2 ;;
esac
printf 'HTTP/2 %s OK\\r\\n\\r\\n{"visibility":"%s"}\\n' "\${STATUS:-200}" "$visibility"
`, { mode: 0o755 });
  const failsWith = (message) => (error) => error.status === 1 && error.stdout.includes(message);
  const choose = (overrides) => step("registry", {
    STORE: "ghcr", GHCR: host, ECR_REGISTRY: host, ECR_LOGIN: host, LOGIN: "success", VISIBILITY: "private", ...overrides,
  });

  git("init", "-b", "daily");
  // Keep the real checkout/build/tag path but use a tiny build context.
  writeFileSync(join(cwd, "data"), "cacheable layer\n");
  writeFileSync(join(cwd, "Dockerfile"), "FROM scratch AS production\nCOPY data /data\nARG PAPERCLIP_BUILD_COMMIT\nLABEL revision=$PAPERCLIP_BUILD_COMMIT\n");
  git("add", "Dockerfile", "data");
  git("commit", "-m", "first");
  const first = git("rev-parse", "HEAD");
  git("tag", "candidate");
  git("commit", "--allow-empty", "-m", "second");
  const second = git("rev-parse", "HEAD");
  assert.deepEqual(workflow.on.push, { branches: ["daily"] });
  // Both pushes arrived before the first build checked out its input.
  for (const sha of [first, second]) assert.equal(step("source", { AFTER: sha }).sha, sha);
  for (const [ref, sha] of [["daily", second], ["candidate", first], [first, first]]) {
    git("checkout", "--detach", ref);
    assert.equal(step("source", { GITHUB_EVENT_NAME: "workflow_dispatch", AFTER: "" }).sha, sha);
  }

  for (const overrides of [{ VISIBILITY: "public" }, { VISIBILITY: "internal" }, { STATUS: "404" },
    { STATUS: "503" }, { LOGIN: "failure" }]) {
    assert.throws(() => choose(overrides), failsWith(overrides.LOGIN ? "login failed" : "not private"));
  }
  assert.throws(() => choose({ STORE: "unknown" }), failsWith("must be ecr or ghcr"));
  const denied = choose({ CACHE_VISIBILITY: "public" });
  assert.equal(denied.cache, undefined);
  assert.throws(() => step("cache", { STORE: "ghcr", PRIVATE_CACHE: "" }), failsWith("Cannot verify private"));
  const { image, cache } = choose();
  assert.equal(image, host + "/example/paperclip-v2");
  assert.equal(cache, host + "/example/paperclip-fix-line-buildcache");
  assert.throws(() => choose({ STORE: "ecr", ECR_REGISTRY: "ghcr.io/example" }), failsWith("does not match"));
  const ecr = choose({ STORE: "ecr", LOGIN: "failure" });
  assert.equal(ecr.image, host + "/paperclip-v2");
  // Seed a real cache once, outside the landing builds. ECR should import it too.
  docker("buildx", "build", "--output=type=cacheonly", "--cache-to", "type=registry,ref=" + cache + ":buildcache,mode=max", ".");
  assert.equal(step("cache", { STORE: "ecr", IMAGE: ecr.image, PRIVATE_CACHE: cache }).from, cache);
  const lookup = (IMAGE, SOURCE_SHA) => step("lookup", { IMAGE, SOURCE_SHA });
  const verify = (IMAGE, SOURCE_SHA, DIGEST) => {
    writeFileSync(env.GITHUB_STEP_SUMMARY, "");
    step("verify", { IMAGE, SOURCE_SHA, DIGEST });
    const summary = readFileSync(env.GITHUB_STEP_SUMMARY, "utf8");
    assert.ok(summary.includes(SOURCE_SHA) && summary.includes(IMAGE + "@" + DIGEST));
  };
  const publish = (STORE, IMAGE, SOURCE_SHA, PRIVATE_CACHE) => {
    assert.equal(lookup(IMAGE, SOURCE_SHA).missing, "true");
    git("checkout", "--detach", SOURCE_SHA);
    step("checkout-sha", { SOURCE_SHA });
    const { from } = step("cache", { STORE, IMAGE, PRIVATE_CACHE });
    assert.equal(from, PRIVATE_CACHE || IMAGE);
    const inputs = build.steps.find((s) => s.id === "build").with;
    const tag = inputs.tags.replace("${{ steps.registry.outputs.image }}", IMAGE).replace("${{ env.SOURCE_SHA }}", SOURCE_SHA);
    assert.equal(tag, IMAGE + ":" + SOURCE_SHA);
    assert.ok(tag.startsWith(host + "/"));
    const imports = inputs["cache-from"].trim().split("\n").flatMap((entry) => {
      const source = entry.replace("${{ steps.cache.outputs.from }}", from);
      assert.ok(source.startsWith("type=registry,ref=" + host + "/"));
      return ["--cache-from", source];
    });
    const commitArg = inputs["build-args"].split("\n")[0].replace("${{ env.SOURCE_SHA }}", SOURCE_SHA);
    assert.equal(commitArg, "PAPERCLIP_BUILD_COMMIT=" + git("rev-parse", "HEAD"));
    docker("buildx", "build", "--push", "--tag", tag, "--target", inputs.target, ...imports,
      "--build-arg", commitArg, "--metadata-file", "meta.json", inputs.context);
    tags.add(tag);
    const digest = JSON.parse(readFileSync(join(cwd, "meta.json"), "utf8"))["containerimage.digest"];
    verify(IMAGE, SOURCE_SHA, digest);
    t.diagnostic(SOURCE_SHA + " " + IMAGE + "@" + digest);
    return digest;
  };
  assert.throws(() => step("checkout-sha", { SOURCE_SHA: second }), failsWith("Wrong checkout"));
  const start = requests().length;
  const a = publish("ghcr", image, first, cache);
  const b = publish("ghcr", image, second, cache);
  assert.notEqual(a, b);
  // Resolve the tag only once in the decision to publish. A second resolution
  // could return 404 after a hit and turn the hit into permission to overwrite.
  const beforeLookup = requests().length;
  const repeat = lookup(image, first);
  const resolutions = requests().slice(beforeLookup).filter((r) =>
    r["http.request.uri"] === "/v2/example/paperclip-v2/manifests/" + first);
  assert.equal(resolutions.length, 1, "a tag hit must not be resolved again by the publication gate");
  assert.equal(resolutions[0]["http.response.status"], 200);
  assert.equal(repeat.missing, undefined);
  assert.equal(repeat.digest, a);
  assert.match(repeat.log, /already exists/);
  verify(image, first, repeat.digest);
  assert.throws(() => verify(image, first, b), failsWith("does not match"));
  const traffic = requests().slice(start);
  // Buildx also writes untagged platform and provenance manifests by digest.
  const puts = traffic.filter((r) => r["http.request.method"] === "PUT" && /\/manifests\/[^:]+$/.test(r["http.request.uri"]));
  assert.deepEqual(puts.map((r) => r["http.request.uri"]), [first, second].map((sha) => "/v2/example/paperclip-v2/manifests/" + sha));
  // BuildKit resolves the tag with HEAD and reads the manifest by digest.
  const imports = traffic.filter((r) => r["http.request.method"] === "GET" && r["http.response.status"] === 200 &&
    r["http.request.uri"].startsWith("/v2/example/paperclip-fix-line-buildcache/manifests/"));
  assert.equal(imports.length, 2);
  t.diagnostic("Registry observed two shared cache reads and two full-SHA tag writes, including the repeat.");
  publish("ecr", ecr.image, first, "");
  assert.throws(() => lookup("127.0.0.1:1/unreachable", second), failsWith("Could not inspect"));
});
