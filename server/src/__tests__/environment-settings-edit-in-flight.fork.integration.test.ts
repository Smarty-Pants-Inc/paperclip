import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, environments } from "@paperclipai/db";
import { describeEmbeddedPostgres } from "./helpers/native-restart.js";
import { environmentService } from "../services/environments.js";
import { prepareHeartbeatWorkspace } from "../services/heartbeat/workspace-preparation.js";
import {
  assertExecutionConfigurationCurrent,
  readExecutionConfigurationRows,
} from "../services/heartbeat/execution-configuration-fence.js";
import {
  db,
  fixture,
  leases,
  useWorkspacePreparationHarness,
} from "../services/heartbeat/__tests__/workspace-preparation-harness.js";

// Fork integration proof: a run start that has already read an environment's
// settings keeps those settings through workspace acquisition. An edit that
// lands after that read applies to later starts, including an edit that revokes
// provider access or the execution allowlist.

function sandboxConfig(image: string, provider = "fake") {
  return { provider, image, reuseLease: false };
}

async function seedSandboxEnvironment(image: string) {
  const [row] = await db.insert(environments).values({
    name: `Environment edit ${randomUUID()}`,
    driver: "sandbox",
    status: "active",
    config: sandboxConfig(image),
    envVars: { SETTINGS_REVISION: image },
  }).returning();
  return row!;
}

describeEmbeddedPostgres("environment settings edit while a run start is in flight (fork)", () => {
  useWorkspacePreparationHarness();

  async function prepareForEnvironment(
    environment: NonNullable<Awaited<ReturnType<ReturnType<typeof environmentService>["getById"]>>>,
    options: { executionMode?: "any" | "kubernetes" } = {},
  ) {
    const f = await fixture();
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: {} })
      .where(eq(agents.id, f.input.agent.id));
    f.input.agent = { ...f.input.agent, adapterType: "paperclip_runner", adapterConfig: {} };
    f.input.environment.selectedEnvironmentId = environment.id;
    f.input.environment.selectedEnvironmentForConfig = environment;
    f.input.environment.environmentResolution = { environmentId: environment.id, source: "agent" };
    f.input.policy.executionPolicy = { executionMode: options.executionMode ?? "any" };
    return f;
  }

  it("keeps the settings the start read when an edit lands before acquisition", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    const selected = await environmentService(db).getById(seeded.id);
    expect(selected?.config).toMatchObject({ provider: "fake", image: "image-before" });
    const f = await prepareForEnvironment(selected!);

    // The edit commits after the start selected its environment, before the
    // run reaches lease acquisition and box creation.
    await environmentService(db).update(seeded.id, {
      config: sandboxConfig("image-after"),
    });

    const prepared = await prepareHeartbeatWorkspace(db, f.input);
    const [lease] = await leases(f.input.run.id);
    expect(lease?.metadata).toMatchObject({ provider: "fake", image: "image-before" });
    expect(prepared.selectedEnvironment?.config).toMatchObject({ provider: "fake", image: "image-before" });
  });

  it("control: a start after the edit uses the new settings", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    await environmentService(db).update(seeded.id, {
      config: sandboxConfig("image-after"),
    });

    const fresh = await environmentService(db).getById(seeded.id);
    expect(fresh?.config).toMatchObject({ image: "image-after" });
    const f = await prepareForEnvironment(fresh!);
    const prepared = await prepareHeartbeatWorkspace(db, f.input);
    const [lease] = await leases(f.input.run.id);
    expect(lease?.metadata).toMatchObject({ provider: "fake", image: "image-after" });
    expect(prepared.selectedEnvironment?.config).toMatchObject({ provider: "fake", image: "image-after" });
  });

  it("control: an edit that revokes the box provider is refused for a later start", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    await environmentService(db).update(seeded.id, {
      config: sandboxConfig("image-after", "revoked-provider"),
    });

    const fresh = await environmentService(db).getById(seeded.id);
    const f = await prepareForEnvironment(fresh!);
    await expect(prepareHeartbeatWorkspace(db, f.input)).rejects.toThrow(
      'Sandbox provider "revoked-provider" is not registered as a built-in provider and no matching plugin is available.',
    );
    expect(await leases(f.input.run.id)).toEqual([]);
  });

  it("control: the execution allowlist refuses a later start on an environment that no longer meets it", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    const fresh = await environmentService(db).getById(seeded.id);
    const f = await prepareForEnvironment(fresh!, { executionMode: "kubernetes" });
    await expect(prepareHeartbeatWorkspace(db, f.input)).rejects.toThrow(
      "Untrusted execution on a non-Kubernetes environment is refused.",
    );
  });

  it("the dispatch configuration fence does not refuse a start for an environment edit it pinned", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    const snapshot = await readExecutionConfigurationRows(db, {
      companyId: randomUUID(),
      environmentId: seeded.id,
      projectId: null,
    });
    await environmentService(db).update(seeded.id, {
      config: sandboxConfig("image-after"),
    });
    await expect(db.transaction(async tx => {
      await assertExecutionConfigurationCurrent(tx as never, snapshot, [], 0);
    })).resolves.toBeUndefined();

    // A deleted environment is still refused: the start cannot outlive its row.
    await environmentService(db).remove(seeded.id);
    await expect(db.transaction(async tx => {
      await assertExecutionConfigurationCurrent(tx as never, snapshot, [], 0);
    })).rejects.toThrow("Configuration changed before launch");
  });
});
