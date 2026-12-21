import { createHash } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";

const { PROVIDER_PACK_SCHEMA, canonicalJson } = await import(
  pathToFileURL(resolve(import.meta.dirname, "../../../../scripts/runner-image-layout.mjs")).href
);
const sha = (value: string) => createHash("sha256").update(value).digest("hex");

// Only the selection catalog is read here. This test does not launch a provider.
export async function writeSelectionCatalog(root: string, models: readonly string[], messages: readonly string[] = []) {
  const artifact = (path: string) => ({ path, sha256: "sha256:" + sha(path) });
  const payload = {
    compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
    runnerSourceRevision: "a".repeat(40), target: { platform: process.platform, architecture: process.arch },
    pi_rpc: { version: "fixture", runtime: artifact("pi-runtime"), resources: artifact("pi-resources"),
      chatModels: { openai: Object.fromEntries(models.map(id => [id, ["low", "high", "xhigh"]])),
        ...(messages.length ? { anthropic: Object.fromEntries(messages.map(id => [id, ["high", "xhigh"]])) } : {}) } },
    artifacts: { nodeCommand: artifact("node_modules/node/bin/node"), productionLock: artifact("pnpm-lock.yaml") },
    distDigest: "sha256:" + sha("dist"),
  };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: PROVIDER_PACK_SCHEMA,
    payload, digest: "sha256:" + sha(canonicalJson(payload)) }));
}
