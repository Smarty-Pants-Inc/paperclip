// Fork: the close of a kept session fails. The run's record and the server's log say why in fixed names, never in the error's own words, which can
// carry paths, addresses or what a provider said. Real queue, PostgreSQL, executor, Runner, sandbox files and object storage; the provider and the
// model are stand-ins. The last two cases walk through the source: an error that is new on the way to a failed close needs a name as well.
import { readFile, readdir, symlink, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { heartbeatRunEvents } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { logger } from "../../middleware/logger.js";
import * as storage from "./native-harness-backup-storage.js";
import { closeWarmNativeSessionsForEnvironment, warmCloseFailureFields } from "./native-session-executor.js";
import { errorsOnTheRoadsToAFailedClose } from "./native-warm-close-failure-roads.fork.test-support.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a kept session whose close fails", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task | null = null;
  let restoreState: (() => Promise<void>) | undefined;
  afterEach(async () => {
    vi.restoreAllMocks();
    try { await restoreState?.(); }
    finally { restoreState = undefined; await t?.close(); t = null; }
  });

  boxIt.each<[string, (task: Task) => Promise<unknown>, Record<string, string | null>]>([
    ["a link lies among the files to save", async task => {
      const files = [...task.boxes.values()][0]!.outside("/box"), state = (await readdir(files, { recursive: true })).find(name => name.endsWith("/runner/runner-state.json"))!;
      await symlink("/data/person-notes", join(files, dirname(state), "pi-sessions", "model", "person-notes"));
    }, { failureKind: "link_refused", failureCode: "native_harness_archive_link_refused", closeStage: "upload", closeReason: null }],
    ["the provider gives out no files", async task => { task.provider.refuse = transfer => transfer.direction === "out"; },
      { failureKind: "other", failureCode: "runner_harness_state_mismatch:provider_state_unreadable", closeStage: null, closeReason: null }],
    ["the Runner was killed with unsent work", async task => {
      // A dead Runner whose outbox is empty can now close successfully. Unsent work must still hold the session.
      const box = [...task.boxes.values()][0]!, files = box.outside("/box");
      const state = (await readdir(files, { recursive: true })).find(name => name.endsWith("/runner/runner-state.json"))!;
      box.halt();
      await expect.poll(() => box.runners(), { timeout: 60_000 }).toBe(0);
      const path = join(files, state), original = await readFile(path, "utf8");
      restoreState = () => writeFile(path, original);
      await writeFile(path, JSON.stringify({ ...JSON.parse(original), outbox: [{ unsent: true }] }));
    },
      { failureKind: "runner_did_not_stop", failureCode: "native_session_close_unrecoverable:suspend_not_completed", closeStage: null, closeReason: null }],
    ["the database refuses the save in words that nobody has listed", async task => {
      await task.db.execute(sql`create function refuse_save() returns trigger language plpgsql as $$ begin raise exception '/data/person-notes at 203.0.113.7'; end $$`);
      await task.db.execute(sql`create trigger refuse_save before insert or update on native_harness_backups for each row execute function refuse_save()`);
    }, { failureKind: "database_failed", failureCode: "unforeseen_database_query_error", closeStage: "upload", closeReason: null }],
  ])("%s", async (_what, fault, names) => {
    t = await refusingSandboxTask(fixture);
    const [run] = await t.wake();
    expect(run!.status, run!.error ?? "the turn").toBe("succeeded");
    await fault(t);
    const warned = vi.spyOn(logger, "warn");
    try {
      const closed = await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      expect(closed).toMatchObject({ closed: 0, failed: 1 });
    } finally {
      await t.db.execute(sql`drop trigger if exists refuse_save on native_harness_backups`);
      await t.db.execute(sql`drop function if exists refuse_save()`);
    }
    // The close itself doesn't wait for its record.
    const recorded = () => t!.db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, run!.id), eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")));
    await expect.poll(async () => (await recorded()).length, { timeout: 30_000, interval: 50 }).toBe(1);
    const record = await recorded();
    expect(record).toMatchObject([{ payload: { reason: "idle expiry", closeAttempt: 1, ...names } }]);
    const logged = JSON.stringify(warned.mock.calls.filter(([about]) => JSON.stringify(about).includes("failureCode")));
    expect(logged).toContain(names.failureCode);
    expect(JSON.stringify(record) + logged).not.toMatch(/person|notes|203\.0/);
  }, 200_000);
});

describe("the names of a failed close", () => {
  const { errors, unread } = errorsOnTheRoadsToAFailedClose();

  it("knows every error on the roads to it", () => {
    // Each must be found by the walk, or the walk itself has lost its way.
    for (const message of ["runner_harness_state_mismatch: checkpoint_directory_missing", "native_harness_archive_invalid",
      "native_harness_storage_owner_superseded", "S3 upload part is incomplete", "Plugin Runner state unavailable",
      "provider_transport_failed: runner did not durably suspend before checkpoint"]) {
      expect(errors.map(error => error.message), "the walk no longer finds it").toContain(message);
    }
    const nameless = errors.filter(({ message }) => warmCloseFailureFields(new Error(message)).failureCode.startsWith("unforeseen_"));
    expect(nameless, "give these a name in warm-close-failure-names.fork.ts").toEqual([]);
  });

  it("knows the errors whose message the source does not show on the spot", () => {
    expect(unread).toEqual([
      // The deadline and the stall of a transfer: the codes below.
      "server/src/services/native-runtime/native-harness-backup-storage.ts#arm: code",
      "server/src/services/native-runtime/native-harness-backup-storage.ts#outer: input.deadlineCode",
      "server/src/services/native-runtime/native-harness-backup-storage.ts#withTransferProgressDeadline: code",
      "server/src/services/native-runtime/native-harness-backup-storage.ts#withTransferProgressDeadline: input.deadlineCode",
      // Its callers' codes are found where they are given.
      "server/src/services/native-runtime/native-harness-session-export.ts#NativeHarnessSessionExportError: code",
      // What a worker threw, by its own message: the codes above.
      "server/src/services/native-runtime/native-runner-checkpoint-crypto-pool.ts#reconstructError: error.message",
      // The words for the person whose saved conversation can't be read at a start. No close says them.
      "server/src/services/native-runtime/unread-saved-conversation.fork.ts#unreadSaveError: words",
      // Something thrown that was no error at all.
      "server/src/storage/s3-provider.ts#handleFailure: String(error)",
      "server/src/storage/s3-provider.ts#handleFailure: String(reopenError)",
      "server/src/storage/s3-provider.ts#resumableBody: String(error)",
      "server/src/storage/s3-provider.ts#resumableBody: String(reopenError)",
    ]);
    const codes = (Object.values(storage) as unknown[]).filter((value): value is string => typeof value === "string" && value.startsWith("native_harness_"));
    expect(codes).toHaveLength(4);
    for (const code of codes) expect(warmCloseFailureFields(new Error(code)).failureCode).toBe(code);
    for (const code of Object.values(PLUGIN_RPC_ERROR_CODES)) {
      expect(warmCloseFailureFields(new JsonRpcCallError({ code, message: "person-notes" })).failureCode).toMatch(/^plugin_/);
    }
  });
});
