import { randomBytes, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { beforeAll } from "vitest";
import { companySkills, companySkillVersions, createDb } from "@paperclipai/db";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";
import { describeMaintenanceDatabase, maintenanceTest } from "./helpers/maintenance/routes-test-harness.js";

function errorText(error: unknown): string {
  if (error instanceof AggregateError) {
    return [error.message, ...error.errors.map(errorText)].join("\n");
  }
  if (error instanceof Error) return error.stack ?? error.message;
  return String(error);
}

function leafErrorMessages(error: unknown): string[] {
  if (error === undefined) return [];
  if (error instanceof AggregateError) {
    const inner = error.errors.flatMap(leafErrorMessages);
    return inner.length ? inner : [error.message];
  }
  return [error instanceof Error ? error.message : String(error)];
}

describeMaintenanceDatabase("skill package archive abort at maintenance shutdown", () => {
  beforeAll(async () => {
    await prepareMaintenanceRuntime();
  }, 150_000);

  maintenanceTest("stops cleanly when a skill package archive entry is aborted at SIGTERM", { timeout: 120_000 }, async ({ databaseUrl, expect }) => {
    const server = await startMaintenanceServer(databaseUrl, { serverRole: "controller" });
    const fixture = createDb(databaseUrl, { maxConnections: 1 });
    let stoppedChild = false;
    try {
      const company = await server.api<{ id: string }>("POST", "/companies", { name: "Archive shutdown fixture" });

      const skillId = randomUUID();
      await fixture.insert(companySkills).values({
        id: skillId,
        companyId: company.id,
        key: `company/${company.id}/large`,
        slug: "large",
        name: "Large legacy skill",
        markdown: "# Large\n",
        sourceType: "managed",
      });
      const first = randomBytes(8 * 1024 * 1024).toString("base64");
      const second = randomBytes(2 * 1024 * 1024).toString("base64");
      await fixture.insert(companySkillVersions).values({
        companyId: company.id,
        companySkillId: skillId,
        revisionNumber: 1,
        fileInventory: [
          { path: "assets/a.bin", kind: "asset", encoding: "base64", content: first },
          { path: "assets/b.bin", kind: "asset", encoding: "base64", content: second },
          { path: "SKILL.md", kind: "skill", content: "# Large\n" },
        ],
        migrationAt: new Date(),
      });
      await fixture.$client`select pg_notify('paperclip_work_v1', ${JSON.stringify({
        version: 1,
        origin: "shutdown-fixture",
        topic: "skill-packages",
      })})`;

      const uploadRoot = path.join(server.directory, "instances", "maintenance-test", "skills", company.id, "__packages__", "v2");
      let stagedArchive: string | undefined;
      for (const deadline = Date.now() + 30_000; Date.now() < deadline && !stagedArchive;) {
        const entries = await fs.readdir(uploadRoot, { withFileTypes: true }).catch(() => []);
        for (const entry of entries) {
          if (!entry.isDirectory() || !entry.name.startsWith(".upload-")) continue;
          const candidate = path.join(uploadRoot, entry.name, "files.tar.gz");
          const stat = await fs.stat(candidate).catch(() => null);
          if (stat && stat.size >= 256 * 1024) {
            stagedArchive = candidate;
            break;
          }
        }
        if (!stagedArchive) await delay(2);
      }
      expect(stagedArchive).toBeDefined();

      process.kill(server.pid!, "SIGTERM");
      let stopError: unknown;
      try {
        await server.stop();
      } catch (error) {
        stopError = error;
      }
      stoppedChild = true;

      const shutdownReport = `${stopError === undefined ? "" : errorText(stopError)}\n${server.output}`;
      expect({
        exitCode: server.exitCode,
        signalCode: server.signalCode,
        forcedKill: server.forcedKill,
      }).toEqual({ exitCode: 0, signalCode: null, forcedKill: false });
      expect(shutdownReport).not.toMatch(
        /uncaught|unhandled|Emitted 'error' event|AbortError: The operation was aborted|Maintenance child shutdown timed out|Maintenance child did not exit after shutdown|Maintenance child exited \((?!0\/null)[^)]+\)/i,
      );
      const stopErrors = leafErrorMessages(stopError);
      expect(stopErrors.length).toBeLessThanOrEqual(1);
      expect(stopErrors.filter(message => !/^Maintenance child exited \(0\/null\)(?::|$)/.test(message))).toEqual([]);
    } finally {
      if (!stoppedChild) await server.stop().catch(() => {});
      await fixture.$client.end({ timeout: 1 });
    }
  });
});
