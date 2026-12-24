import { createHash } from "node:crypto";
import { execFile } from "node:child_process";
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { describe, expect, it } from "vitest";
import { canonicalProviderPackJson, verifyRemoteProviderPack, type ProviderPackIdentity } from "./remote-provider-pack-verification.js";

const sha = (content: string | Buffer) => `sha256:${createHash("sha256").update(content).digest("hex")}`;

function treeSha(root: string): string {
  const hash = createHash("sha256");
  const visit = (directory: string, prefix = "") => {
    for (const entry of readdirSync(directory, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
      const relative = prefix ? `${prefix}/${entry.name}` : entry.name;
      const absolute = join(directory, entry.name);
      if (entry.isDirectory()) {
        hash.update(`directory\0${relative}\n`);
        visit(absolute, relative);
      } else if (entry.isFile()) {
        hash.update(`file\0${relative}\0${sha(readFileSync(absolute))}\n`);
      } else if (entry.isSymbolicLink()) {
        hash.update(`symlink\0${relative}\0${readlinkSync(absolute)}\n`);
      } else {
        throw new Error(`unsupported entry ${relative}`);
      }
    }
  };
  visit(root);
  return `sha256:${hash.digest("hex")}`;
}

describe("pi_rpc provider pack closure verification", () => {
  it("verifies the Pi runtime and resources trees for a pi_rpc session", async () => {
    const root = await mkdtemp(join(tmpdir(), "pack-pi-closure-"));
    try {
      const write = async (relative: string, content: string) => {
        const full = join(root, relative);
        await mkdir(dirname(full), { recursive: true });
        await writeFile(full, content);
      };
      await mkdir(dirname(join(root, "node_modules/node/bin/node")), { recursive: true });
      await symlink(process.execPath, join(root, "node_modules/node/bin/node"));
      await write("pnpm-lock.yaml", "lock");
      await write("dist/cli/pi-app-server-proxy.cjs", "process.exit(0);\n");
      await write("pi-runtime/package.json", JSON.stringify({ name: "pi", version: "fixture" }));
      await write("pi-runtime/extensions/paperclip.js", "export const runtime = 1;\n");
      await write("pi-resources/addon.js", "export const addon = 1;\n");
      const payload = {
        compatibility: { pi_rpc: 1 },
        pins: { nodeMinimum: "24.11.0" },
        target: { platform: process.platform, architecture: process.arch },
        runnerSourceRevision: "a".repeat(40),
        distDigest: treeSha(join(root, "dist")),
        pi_rpc: {
          version: "fixture",
          runtime: { path: "pi-runtime", sha256: treeSha(join(root, "pi-runtime")) },
          resources: { path: "pi-resources", sha256: treeSha(join(root, "pi-resources")) },
        },
        artifacts: {
          nodeCommand: { path: "node_modules/node/bin/node", sha256: sha(readFileSync(process.execPath)) },
          productionLock: { path: "pnpm-lock.yaml", sha256: sha("lock") },
        },
      } as unknown as ProviderPackIdentity["payload"];
      const expected: ProviderPackIdentity = {
        schema: "paperclip-runner/remote-provider-pack/v1",
        payload,
        digest: sha(canonicalProviderPackJson(payload)),
      };
      await write("provider-pack.json", JSON.stringify(expected));
      const execute = async (request: Parameters<CommandManagedRuntimeRunner["execute"]>[0]) => {
        try {
          const result = await promisify(execFile)(request.command, request.args ?? [], { cwd: root, timeout: 10_000 });
          return { ...result, exitCode: 0, signal: null, timedOut: false, pid: null, startedAt: new Date().toISOString() };
        } catch (error) {
          const failed = error as Error & { code: number; stdout: string; stderr: string };
          if (typeof failed.code !== "number") throw error;
          return { stdout: failed.stdout, stderr: failed.stderr, exitCode: failed.code, signal: null, timedOut: false, pid: null, startedAt: new Date().toISOString() };
        }
      };
      const verify = () => verifyRemoteProviderPack({
        runner: { execute }, cwd: root, packRoot: root, manifest: expected, provider: { kind: "pi_rpc" },
      });
      await expect(verify()).resolves.toEqual(expected);
      await write("pi-runtime/extensions/paperclip.js", "export const runtime = 2;\n");
      await expect(verify()).rejects.toMatchObject({ failureCheck: "pi_runtime_digest" });
      await write("pi-runtime/extensions/paperclip.js", "export const runtime = 1;\n");
      await write("pi-resources/addon.js", "export const addon = 2;\n");
      await expect(verify()).rejects.toMatchObject({ failureCheck: "pi_resources_digest" });
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});
