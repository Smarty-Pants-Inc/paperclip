import { readFileSync, rmSync } from "node:fs";
import path from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { applyPendingMigrations, closeRegisteredClients, createDb, plugins } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { pluginLoader } from "../services/plugin-loader.js";
import { pluginRegistryService } from "../services/plugin-registry.js";
import { ensureBundledPlugins } from "../services/bundled-plugins.js";
import { managedPluginAutoApproval, PLUGIN_AUTO_APPROVE_ENV } from "../services/managed-plugin-auto-approve.js";
import { bundledImageFixture } from "./helpers/bundled-image-fixture.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork policy: a managed boot never grants a bundled plugin capabilities by itself unless the operator opts in
// with PAPERCLIP_PLUGIN_AUTO_APPROVE_CAPABILITIES=on. Real registry rows, the real boot provisioner and the
// bundled-image fixture; the boot options are exactly the ones app.ts takes from managedPluginAutoApproval.
const externalDatabaseUrl = process.env.PAPERCLIP_BUNDLED_PLUGIN_TEST_DATABASE_URL?.trim();
const support = externalDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;

describePostgres("managed boot: plugin capability approval needs the operator's opt-in", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const roots: string[] = [];
  const fixture = (...args: Parameters<typeof bundledImageFixture>) => {
    const result = bundledImageFixture(...args);
    roots.push(result.root);
    return result;
  };
  beforeAll(async () => {
    if (externalDatabaseUrl) {
      await applyPendingMigrations(externalDatabaseUrl);
      database = { connectionString: externalDatabaseUrl, cleanup: () => closeRegisteredClients(externalDatabaseUrl) };
    } else {
      database = await startEmbeddedPostgresTestDatabase("managed-plugin-auto-approve-");
    }
    db = createDb(database.connectionString);
  }, 90_000);
  afterEach(async () => {
    await db.delete(plugins);
    for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
  });
  afterAll(async () => { await database?.cleanup(); });

  const loaderFor = (image: ReturnType<typeof fixture>) => pluginLoader(db, {
    localPluginDir: path.join(image.root, "lost-home"), prebuiltOnly: true,
    resolvePackageRoot: image.resolver.resolve, assertPackageActivation: image.resolver.assertActivation,
    enableLocalFilesystem: false, enableNpmDiscovery: false,
  });

  /** One managed boot composed as app.ts composes it (managed defaults, then the helper's options), then the real provisioner. */
  async function managedBoot(image: ReturnType<typeof fixture>, env: NodeJS.ProcessEnv) {
    const load = vi.fn();
    await ensureBundledPlugins(
      image.installs,
      { registry: pluginRegistryService(db), loader: loaderFor(image), lifecycle: { load }, logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn() } },
      { reinstallUninstalled: true, preservePackagePath: true, ...managedPluginAutoApproval({ managed: true, operatorManagedPlugins: true, env }) },
    );
    return { load, row: await pluginRegistryService(db).getByKey(image.manifest.id) };
  }

  /** A plugin the operator approved with one capability, on its old image, ready. */
  async function approvedOnOldImage() {
    const old = fixture({ capabilities: ["issues.read"] });
    await loaderFor(old).installPlugin({ localPath: old.packageRoot });
    const registry = pluginRegistryService(db);
    const row = (await registry.getByKey(old.manifest.id))!;
    await registry.updateStatus(row.id, { status: "ready" });
    return row;
  }

  for (const [label, env] of [["unset", {}], ["any value but on", { [PLUGIN_AUTO_APPROVE_ENV]: "true" }]] as const) {
    it(`with the opt-in ${label}, an upgrade asking for a new capability waits for approval`, async () => {
      const row = await approvedOnOldImage();
      const image = fixture({ version: "1.1.0", capabilities: ["issues.read", "issues.create"] });
      const { row: after } = await managedBoot(image, env);
      expect(after?.id).toBe(row.id);
      expect(after?.status).toBe("upgrade_pending");
    });

    it(`with the opt-in ${label}, an operator's uninstall stands across a reboot`, async () => {
      const row = await approvedOnOldImage();
      await db.update(plugins).set({ status: "uninstalled" }).where(eq(plugins.id, row.id));
      const image = fixture({ version: "1.1.0", capabilities: ["issues.read", "issues.create"] });
      const { row: after, load } = await managedBoot(image, env);
      expect(after?.status).toBe("uninstalled");
      expect(after?.manifestJson.capabilities).toEqual(["issues.read"]);
      expect(load).not.toHaveBeenCalled();
    });
  }

  it("app.ts takes the three grant options only from the helper", () => {
    const app = readFileSync(new URL("../app.ts", import.meta.url), "utf8");
    const call = app.slice(app.indexOf("ensureBundledPlugins(\n    bundledPluginInstalls"), app.indexOf("app.locals.bundledPluginManifestsReady"));
    expect(call).toContain("...managedPluginAutoApproval({ managed: managedAutoInstallKeys !== null, operatorManagedPlugins })");
    for (const key of ["reinstallUninstalled", "autoApproveDistributionCapabilities", "recoverUpgradePendingDistributionPlugins"]) {
      expect(call).not.toMatch(new RegExp(`\\b${key}\\s*:`));
    }
  });

  it("with the exact opt-in, the boot follows upstream: it approves the upgrade and reinstalls an uninstalled plugin", async () => {
    const env = { [PLUGIN_AUTO_APPROVE_ENV]: "on" };
    const first = await approvedOnOldImage();
    const image = fixture({ version: "1.1.0", capabilities: ["issues.read", "issues.create"] });
    const { row: upgraded } = await managedBoot(image, env);
    expect(upgraded?.id).toBe(first.id);
    expect(upgraded?.status).not.toBe("upgrade_pending");
    expect(upgraded?.manifestJson.capabilities).toEqual(["issues.read", "issues.create"]);

    await db.update(plugins).set({ status: "uninstalled" }).where(eq(plugins.id, first.id));
    const { row: reinstalled, load } = await managedBoot(image, env);
    expect(reinstalled?.status).not.toBe("uninstalled");
    expect(load).toHaveBeenCalledWith(first.id);
  });
});
