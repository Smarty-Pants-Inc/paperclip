// What native-runner-restart-checkpoint-cost.integration.test.ts sets up: a run whose transport nobody reads. That test stops at its
// first check, because it counts only saves that begin with insert, update or delete, and a save begins with "with locked_owner as".
// native-runner-restart-checkpoint-cost.fork.integration.test.ts counts them for a run that is read; this one for the run nobody reads.
import { writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { eq } from "drizzle-orm";
import { checkpointDb, livenessDb, nativeRunFinalizations } from "@paperclipai/db";
import { expect } from "vitest";
import { createRunnerdCodexTransport, type DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";
import { nativeRestartFixture, describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";

const savesCheckpoint = (query: string) => /\b(insert into|update|delete from)\s+"?native_runner_checkpoints"?/i.test(query);

describeEmbeddedPostgres("a streamed text that nobody reads", () => {
  const environment = nativeRestartFixture();

  realProcessIt.each([8, 8_192])("comes in to its end and costs no checkpoint: %i chunks", async (chunks) => {
    const { runtimeRoot, companyId, successor } = environment.current;
    const fixture = await environment.seedRun(`UNREAD-STREAM-${chunks}`);
    const root = resolve(runtimeRoot, fixture.runId), releaseOutput = resolve(root, "release-output");
    const binding = { companyId, issueId: fixture.issueId, runId: fixture.runId };
    const owner = { ...binding, authorityRunId: fixture.runId, bootId: successor.bootId, generation: 1, leaseOwner: "cost-controller" };
    await fixture.db.update(nativeRunFinalizations).set({ controllerBootId: owner.bootId, controllerPid: successor.pid,
      controllerProcessStartedAt: successor.processStartedAt, controllerGeneration: 1, leaseOwner: owner.leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 900_000) }).where(eq(nativeRunFinalizations.runId, fixture.runId));
    const statements: string[] = [];
    const clients = [...new Set([fixture.db.$client, checkpointDb(fixture.db).$client, livenessDb(fixture.db).$client])];
    const debugs = clients.map(client => client.options.debug);
    for (const client of clients) client.options.debug = (_connection, query) => { statements.push(query); };
    const write = nativeRunnerCheckpointWriter(fixture.db, owner);
    let authority!: DurablePrpControlPlane;
    const { transport } = createRunnerdCodexTransport({ ...environment.transportOptions(fixture, root),
      codexArgs: ["--state-file", resolve(root, "provider.json"), "--linger-after-turn-start",
        "--held-output", "--held-output-count", String(chunks), "--held-output-release-file", releaseOutput],
      controlPlaneRegistration: async core => {
        authority = core;
        core.setCheckpointPersistence(async checkpoint => {
          expect([...checkpoint.changedRecords.values()].join("\n")).not.toContain("still computing");
          await write(checkpoint);
        });
        return registerRunnerPrpAuthority({ ...binding, authority: core });
      },
    });
    try {
      await transport.request("thread/start", { cwd: root, dynamicTools: [] });
      await transport.request("turn/start", { input: [{ type: "text", text: "Produce the scripted stream." }] });
      await waitForCondition("settled control setup before releasing text", () =>
        authority.store.state.commands.every(command => command.status === "completed")
        && authority.store.state.committedEvents.some(event => event.eventType === "turn.started"));
      await authority.flushCheckpoint();
      expect(statements.filter(savesCheckpoint).length).toBeGreaterThan(0);
      statements.length = 0;
      await writeFile(releaseOutput, "release\n", { flag: "wx" });
      await waitForCondition(`the final scripted text chunk of ${chunks}`, () => authority.store.state.committedEvents
        .some(event => event.eventType === "item.delta" && JSON.stringify(event.envelope).includes(`still computing ${chunks - 1} `)), 480_000);
      await authority.flushCheckpoint();
      expect(statements).toEqual([]);
      // A new control operation is saved, and counted.
      authority.queueCommand("session.snapshot", {}, `cost-positive-control-${chunks}`);
      await authority.flushCheckpoint();
      expect(statements.filter(savesCheckpoint).length).toBeGreaterThan(0);
    } finally {
      clients.forEach((client, index) => { client.options.debug = debugs[index]; });
      await transport.close();
    }
  }, 540_000);
});
