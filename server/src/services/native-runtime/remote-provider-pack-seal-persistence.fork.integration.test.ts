// test-budget:allow-standalone-db: fork-only RED for the remote provider-pack seal persisted across controller processes.
import { createHash, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { companies, createDb, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { canonicalProviderPackJson, clearSealedProviderPacksForTest, verifyRemoteProviderPack, type ProviderPackIdentity } from "./remote-provider-pack-verification.js";

const support = await getEmbeddedPostgresTestSupport();
const sha = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
const hex = (text: string) => createHash("sha256").update(text).digest("hex");
const manifest = (revision: string): ProviderPackIdentity => {
  const payload = {
    compatibility: { opencode: 1, acpx: 1 },
    contractDigest: sha("contracts"),
    pins: { opencode: "1.18.34", nodeMinimum: "24.11.0" },
    target: { platform: "linux", architecture: "x64" },
    runnerSourceRevision: revision.repeat(40),
    artifacts: Object.fromEntries(Object.entries({
      nodeCommand: "node_modules/node/bin/node", opencodeCommand: "node_modules/.bin/opencode",
      productionLock: "pnpm-lock.yaml", opencodeExecutable: "node_modules/opencode-ai/bin/opencode.exe",
      opencodeProxy: "dist/cli/opencode-app-server-proxy.cjs", acpxSidecar: "dist/cli/acpx-runtime-sidecar.cjs",
      grokLauncher: "dist/providers/grok/launcher.cjs",
    }).map(([name, path]) => [name, { path, sha256: sha(`${revision}-${name}`) }])) as ProviderPackIdentity["payload"]["artifacts"],
  };
  return { schema: "paperclip-runner/remote-provider-pack/v1", payload, digest: sha(canonicalProviderPackJson(payload)) };
};
const result = (stdout: string, exitCode = 0, stderr = "") => ({
  exitCode, signal: null, pid: null, startedAt: null, timedOut: false, stderr, stdout,
});

(support.supported ? describe : describe.skip)("persisted provider-pack seal across a controller change", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-provider-pack-seal-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  type Scenario = {
    companyId: string;
    packRoot: string;
    targetKey: string;
    manifest: ProviderPackIdentity;
    bootId: string;
    identity: string;
    failFull: boolean;
    runner: CommandManagedRuntimeRunner;
    clearExec: () => void;
    kinds: () => string[];
  };
  async function scenario(label: string, bootId = "boot-1", identity = "a".repeat(64)): Promise<Scenario> {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Seal ${label}`, issuePrefix: `S${companyId.slice(0, 7)}` });
    const state = { bootId, identity, failFull: false };
    const execute = vi.fn(async (request: Parameters<CommandManagedRuntimeRunner["execute"]>[0]) => {
      if (request.args?.[0] === "--version") return result(`${manifest("b").payload.pins.opencode}\n`);
      const script = String(request.args?.[1] ?? "");
      if (!script.includes("paperclip-pack-check")) {
        return result(`\npaperclip-pack-identity=${state.identity}\npaperclip-pack-boot=${state.bootId}\n`);
      }
      if (state.failFull) {
        return result("\npaperclip-pack-check=artifact_digest:nodeCommand\n", 3, "nodeCommand digest mismatch\n");
      }
      return result(`verified\npaperclip-pack-identity=${state.identity}\npaperclip-pack-boot=${state.bootId}\n`);
    });
    const runner: CommandManagedRuntimeRunner = { execute };
    const clearExec = () => { execute.mockClear(); };
    const kinds = () => execute.mock.calls.map(([request]) => request.args?.[0] === "--version" ? "version"
      : String(request.args?.[1]).includes("paperclip-pack-check") ? "full" : "identity");
    return {
      companyId, packRoot: `/workspace/provider-pack-${label}`, targetKey: `sandbox:env-1:lease-${label}`,
      manifest: manifest("b"), runner, clearExec, kinds,
      get failFull() { return state.failFull; },
      set failFull(value: boolean) { state.failFull = value; },
      get bootId() { return state.bootId; },
      set bootId(value: string) { state.bootId = value; },
      get identity() { return state.identity; },
      set identity(value: string) { state.identity = value; },
    };
  }
  const input = (s: Scenario) => ({
    runner: s.runner, cwd: "/workspace", packRoot: s.packRoot, manifest: s.manifest,
    seal: { targetKey: s.targetKey, db, companyId: s.companyId },
  });
  type SealRow = { target_key: string; boot_id: string; pack_root: string; expected_digest: string; identity: string; manifest: unknown };
  const persisted = (companyId: string) => db.execute<SealRow>(sql`
    select target_key, boot_id, pack_root, expected_digest, identity, manifest
    from provider_pack_seals where company_id = ${companyId}::uuid`);

  it("P2, a fresh controller process, reuses the seal P1 persisted without a full re-hash", async () => {
    clearSealedProviderPacksForTest();
    const s = await scenario("reuse");
    // P1: memory is empty, so this is a full verification that persists the seal.
    await expect(verifyRemoteProviderPack(input(s))).resolves.toEqual(s.manifest);
    expect(s.kinds()).toContain("full");
    expect(s.kinds()).toContain("version");
    // P2: a new controller process has no in-memory seal. It may run only the cheap identity check.
    s.clearExec();
    clearSealedProviderPacksForTest();
    await expect(verifyRemoteProviderPack(input(s))).resolves.toEqual(s.manifest);
    expect(s.kinds(), "P2 must reuse the persisted seal and run only the identity-only stat walk").toEqual(["identity"]);
    const rows = await persisted(s.companyId);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      target_key: s.targetKey, boot_id: "boot-1", pack_root: s.packRoot,
      expected_digest: s.manifest.digest, identity: s.identity,
    });
    expect(rows[0]!.manifest).toEqual(s.manifest);
  });

  it("forces a full verify when boot id, identity, root or expected digest changes", async () => {
    clearSealedProviderPacksForTest();
    const s = await scenario("controls");
    await verifyRemoteProviderPack(input(s));
    const expectFullAfter = async (label: string) => {
      s.clearExec();
      clearSealedProviderPacksForTest();
      await expect(verifyRemoteProviderPack(input(s)), label).resolves.toEqual(s.manifest);
      expect(s.kinds(), label).toEqual(["identity", "full", "version"]);
    };
    // Boot id is part of the persisted key even if the identity string itself is unchanged.
    s.bootId = "boot-2";
    await expectFullAfter("boot id change");
    // Any identity change (an entry's inode, mtime or ctime changes the pack identity) forces a full verify.
    s.identity = hex("inode-change");
    await expectFullAfter("inode change");
    s.identity = hex("mtime-change");
    await expectFullAfter("mtime change");
    s.identity = hex("ctime-change");
    await expectFullAfter("ctime change");
    // The root and expected digest are part of the persisted key even when the identity matches.
    s.packRoot = `${s.packRoot}-moved`;
    await expectFullAfter("root change");
    s.manifest = manifest("c");
    await expectFullAfter("expected digest change");
    const rows = (await persisted(s.companyId)).filter(row => row.pack_root === s.packRoot && row.expected_digest === s.manifest.digest);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      boot_id: "boot-2", pack_root: s.packRoot, expected_digest: s.manifest.digest, identity: s.identity,
    });
  });

  it("writes no seal when the full verify fails, and never reuses a stale one after failure", async () => {
    clearSealedProviderPacksForTest();
    const failed = await scenario("failed");
    failed.failFull = true;
    await expect(verifyRemoteProviderPack(input(failed))).rejects.toMatchObject({ failureCheck: "artifact_digest:nodeCommand" });
    expect(await persisted(failed.companyId)).toEqual([]);

    clearSealedProviderPacksForTest();
    const stale = await scenario("stale");
    await verifyRemoteProviderPack(input(stale));
    expect(await persisted(stale.companyId)).toHaveLength(1);
    stale.identity = hex("changed-entry");
    stale.failFull = true;
    stale.clearExec();
    clearSealedProviderPacksForTest();
    await expect(verifyRemoteProviderPack(input(stale))).rejects.toMatchObject({ failureCheck: "artifact_digest:nodeCommand" });
    expect(stale.kinds()).toEqual(["identity", "full"]);
    const rows = await persisted(stale.companyId);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ identity: "a".repeat(64), expected_digest: stale.manifest.digest });
  });
});
