// Keep reason: never-OK foreign/stale authority and provider receipt forgery guards.
import { afterEach, describe, expect, it } from "vitest";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { controllerWorkspaceSeedMetadata, readNativeWorkspaceSeedSource, readTrustedProjectSeeds, SEED_REGISTRY_NAME, SEED_SOURCE_KEY, seedRepositoryIdentityMatches } from "./native-workspace-seed-candidate.js";

const binding = { seedFeatureAvailable: true, companyId: "company", environmentId: "environment", runId: "run", provider: "fake", providerLeaseId: "allocation", executionPath: "builtin" as const };
const config = { provider: "fake", image: `example/seed@sha256:${"a".repeat(64)}`, reuseLease: false, organizationId: "account" };

describe("controller seed source authority", () => {
  it("OFF strips forgery before touching effective configuration", () => {
    const config = new Proxy({}, { get: () => { throw new Error("config inspected while OFF"); }, ownKeys: () => { throw new Error("config hashed while OFF"); } });
    const metadata = { [SEED_SOURCE_KEY]: "DUMMY-forged", retained: "unchanged" };
    expect(controllerWorkspaceSeedMetadata({ ...binding, seedFeatureAvailable: false, metadata, outcome: "created", effectiveConfig: config, immutableSnapshotId: null })).toEqual({ retained: "unchanged" });
    expect(metadata[SEED_SOURCE_KEY]).toBe("DUMMY-forged");
  });
  it("overwrites a forged provider receipt from exact effective immutable config", () => {
    const metadata = { [SEED_SOURCE_KEY]: { providerLeaseId: "foreign" }, sandboxLeaseAcquisition: { outcome: "created" } };
    const before = JSON.stringify(metadata);
    const next = controllerWorkspaceSeedMetadata({ ...binding, metadata, outcome: "created", effectiveConfig: config, immutableSnapshotId: null });
    expect(JSON.stringify(metadata)).toBe(before);
    expect(next.sandboxLeaseAcquisition).toEqual({ outcome: "created" });
    const { seedFeatureAvailable: _availability, ...receiptBinding } = binding;
    expect(readNativeWorkspaceSeedSource(next[SEED_SOURCE_KEY])).toMatchObject({ ...receiptBinding, source: { kind: "oci", id: config.image }, accountConfigSha256: expect.stringMatching(/^[a-f0-9]{64}$/) });
  });
  it.each(["resumed", "replacement"] as const)("removes provider authority from %s without editing predecessor", outcome => {
    const predecessor = { [SEED_SOURCE_KEY]: { forged: true }, sessionId: "session" };
    const before = JSON.stringify(predecessor);
    expect(controllerWorkspaceSeedMetadata({ ...binding, metadata: predecessor, outcome, effectiveConfig: config, immutableSnapshotId: null })).not.toHaveProperty(SEED_SOURCE_KEY);
    expect(JSON.stringify(predecessor)).toBe(before);
  });
  it.each(["latest", "example/image:stable"])("cannot authorize mutable image %s", image => {
    expect(controllerWorkspaceSeedMetadata({ ...binding, metadata: { [SEED_SOURCE_KEY]: "forged" }, outcome: "created", effectiveConfig: { ...config, image }, immutableSnapshotId: null })).not.toHaveProperty(SEED_SOURCE_KEY);
  });
  it("cannot mint authority without a real allocation ID", () => {
    expect(controllerWorkspaceSeedMetadata({ ...binding, providerLeaseId: null, metadata: { [SEED_SOURCE_KEY]: "forged" }, outcome: "created", effectiveConfig: config, immutableSnapshotId: null })).not.toHaveProperty(SEED_SOURCE_KEY);
  });
  it.each(["template", "templateRef"])("does not certify an ambiguous immutable image plus %s", field => {
    expect(controllerWorkspaceSeedMetadata({ ...binding, metadata: {}, outcome: "created", effectiveConfig: { ...config, [field]: "other" }, immutableSnapshotId: null })).not.toHaveProperty(SEED_SOURCE_KEY);
  });
  it("requires controller-qualified snapshot, never a provider name", () => {
    const metadata = { [SEED_SOURCE_KEY]: "forged" };
    const snapshotConfig = { provider: "daytona", snapshot: "display-name" };
    expect(controllerWorkspaceSeedMetadata({ ...binding, metadata, outcome: "created", effectiveConfig: snapshotConfig, immutableSnapshotId: null })).not.toHaveProperty(SEED_SOURCE_KEY);
    expect(readNativeWorkspaceSeedSource(controllerWorkspaceSeedMetadata({ ...binding, metadata, outcome: "created", effectiveConfig: { ...snapshotConfig, snapshot: "immutable-id" }, immutableSnapshotId: "immutable-id" })[SEED_SOURCE_KEY])).toMatchObject({ source: { kind: "snapshot", id: "immutable-id" } });
  });
  it("binds changes in effective account routing and does not use returned provider identity", () => {
    const create = (effectiveConfig: Record<string, unknown>) => readNativeWorkspaceSeedSource(controllerWorkspaceSeedMetadata({ ...binding, metadata: { accountId: "forged-account", [SEED_SOURCE_KEY]: "forged" }, outcome: "created", effectiveConfig, immutableSnapshotId: null })[SEED_SOURCE_KEY]);
    expect(create(config)?.accountConfigSha256).not.toBe(create({ ...config, organizationId: "other" })?.accountConfigSha256);
    expect(readNativeWorkspaceSeedSource({ ...create(config), extra: "forged" })).toBeNull();
  });
  it.each(["headCommit", "branchName", "originUrl"])("current %s must equal audited reference even for byte-identical trees", field => {
    const snapshot = { headCommit: "a".repeat(40), branchName: "task", originUrl: "https://example/repo", overlayPaths: [], deletedPaths: [], ignoredPaths: [] };
    const repositories = [{ path: "", headCommit: snapshot.headCommit, branchName: snapshot.branchName, originUrl: snapshot.originUrl, gitSha256: "b".repeat(64) }];
    expect(seedRepositoryIdentityMatches(repositories, snapshot)).toBe(true);
    expect(seedRepositoryIdentityMatches(repositories, { ...snapshot, [field]: field === "branchName" ? null : "different" })).toBe(false);
  });
});

function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") return `{${Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([key, value]) => `${JSON.stringify(key)}:${canonical(value)}`).join(",")}}`;
  return JSON.stringify(value);
}
const roots: string[] = [];
afterEach(async () => { for (const root of roots.splice(0)) await fs.rm(root, { recursive: true, force: true }); });
// Descriptor-relative /proc reads are intentionally Linux-only; other hosts
// cannot qualify a candidate and keep their pre-existing upload road.
describe.runIf(process.platform === "linux")("operator-only seed registry", () => {
  async function fixture() {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), "seed-registry-")); roots.push(root);
    const entry = { publicationId: "audit", companyId: "company", projectId: "project", environmentId: "environment", provider: "fake", accountConfigSha256: "a".repeat(64), source: { kind: "oci", id: `seed@sha256:${"a".repeat(64)}` }, remoteRoot: "/workspace", cleanContract: "paperclip.project-seed-clean/v2", launch: { contract: "paperclip.seed-launch/v1", qualificationId: "audit", executePath: "builtin", normalizationEvidence: "local-normalization-guard", timeoutEvidence: "local-timeout-guard", launcherMs: 20000, commandMs: 20000, stdinMs: 0, rpcMs: 20000, cleanupMs: 0, settlementMs: 0, interpreterAndStdlib: true, shellProfilesAndLoader: true, privateStdinAndCleanup: true, normalReturnMeansExited: true, exclusiveThroughStartup: true, noStartupWriters: true }, repositories: [{ path: "", headCommit: "a".repeat(40), branchName: "task", originUrl: null, gitSha256: "b".repeat(64) }] };
    const file = path.join(root, SEED_REGISTRY_NAME);
    const publish = (entries: unknown[] = [entry]) => fs.writeFile(file, canonical({ version: 1, entries }) + "\n", { mode: 0o600 });
    await publish(); return { root, entry, file, publish };
  }
  it("reads private canonical policy and observes revocation", async () => {
    const f = await fixture(); expect(await readTrustedProjectSeeds(f.root)).toEqual([f.entry]);
    await fs.rm(f.file); expect(await readTrustedProjectSeeds(f.root)).toEqual([]);
  });
  it.each([".codex", ".claude", ".pi", ".config/gh", ".ssh", ".aws", "sessions", "nested/.env.production",
    ".paperclip-native-config-before", ".paperclip.json", ".paperclipfoo", "sub/.paperclip-x", ".paperclipXconfig", ".paperclip-repositoriesX/child",
    ".paperclip-repositories/../x", ".paperclip-repositories/a.b", ".paperclip-repositories/x/y", ".paperclip-repositories/雪",
    ".paperclip-repositories", ".paperclip-repositories/child\n",
    ".paperclip-repositories/child/.env", ".paperclip-repositories/child/.paperclip-x",
    "nested/.paperclip-repositories/child", ".PAPERCLIP-repositories/child",
  ])("cannot publish protected repository/root expectations at %s", async relative => {
    const f = await fixture();
    f.entry.repositories[0].path = relative; await f.publish();
    expect(await readTrustedProjectSeeds(f.root)).toEqual([]);
    f.entry.repositories[0].path = ""; f.entry.remoteRoot = `/workspace/${relative}`; await f.publish();
    expect(await readTrustedProjectSeeds(f.root)).toEqual([]);
  });
  it.each(["child", "project_Name-123", `task-repo-${"a".repeat(24)}`])("publishes the stock managed repository child %s but never a protected remote root", async child => {
    const f = await fixture();
    f.entry.repositories[0].path = `.paperclip-repositories/${child}`; await f.publish();
    expect(await readTrustedProjectSeeds(f.root)).toEqual([f.entry]);
    f.entry.repositories[0].path = ""; f.entry.remoteRoot = `/workspace/.paperclip-repositories/${child}`; await f.publish();
    expect(await readTrustedProjectSeeds(f.root)).toEqual([]);
  });
  it.each(["file-link", "parent-link", "hardlink", "file-mode", "directory-mode", "oversized", "duplicate-entry", "duplicate-key", "unknown-field", "bad-root", "bad-repo", "mutable", "unqualified-interpreter", "unqualified-shell", "unqualified-stdin", "unqualified-settlement", "startup-writer"])("rejects %s policy instead of granting seed authority", async fault => {
    const f = await fixture();
    if (fault === "file-link") { const target = f.file + ".target"; await fs.rename(f.file, target); await fs.symlink(target, f.file); }
    if (fault === "parent-link") { const alias = f.root + "-alias"; roots.push(alias); await fs.symlink(f.root, alias); expect(await readTrustedProjectSeeds(alias)).toEqual([]); return; }
    if (fault === "hardlink") await fs.link(f.file, f.file + ".link");
    if (fault === "file-mode") await fs.chmod(f.file, 0o644);
    if (fault === "directory-mode") await fs.chmod(f.root, 0o755);
    if (fault === "oversized") await fs.writeFile(f.file, " ".repeat(1024 * 1024 + 1));
    if (fault === "duplicate-entry") await f.publish([f.entry, { ...f.entry, publicationId: "other" }]);
    if (fault === "duplicate-key") await fs.writeFile(f.file, (await fs.readFile(f.file, "utf8")).replace('"version":1', '"version":0,"version":1'));
    if (fault === "unknown-field") await f.publish([{ ...f.entry, trusted: true }]);
    if (fault === "bad-root") { f.entry.remoteRoot = "/workspace/../other"; await f.publish(); }
    if (fault === "bad-repo") { f.entry.repositories[0].path = "../other"; await f.publish(); }
    if (fault === "mutable") { f.entry.source.id = "image:latest"; await f.publish(); }
    const launchFaults: Record<string, string> = { "unqualified-interpreter": "interpreterAndStdlib", "unqualified-shell": "shellProfilesAndLoader", "unqualified-stdin": "privateStdinAndCleanup", "unqualified-settlement": "normalReturnMeansExited", "startup-writer": "noStartupWriters" };
    if (launchFaults[fault]) { (f.entry.launch as Record<string, unknown>)[launchFaults[fault]] = false; await f.publish(); }
    expect(await readTrustedProjectSeeds(f.root)).toEqual([]);
  });
});
