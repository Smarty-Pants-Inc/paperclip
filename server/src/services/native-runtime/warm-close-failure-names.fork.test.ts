import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { NativeSessionCloseUnrecoverableError } from "../../vendor/paperclip-runner/index.js";
import { captureNativeHarnessArchive } from "./native-harness-backup-archive.js";
import * as storage from "./native-harness-backup-storage.js";
import { warmCloseFailureFields } from "./native-session-executor.js";
import { errorsOnTheRoadsToAFailedClose } from "./native-warm-close-failure-roads.fork.test-support.js";
import { RemoteRunnerRecoveryError } from "./remote-runner-recovery-diagnostics.js";
import { noteWarmCloseFailure } from "./warm-close-failure-names.fork.js";

const PRIVATE = "/data/person-notes at 203.0.113.7";
const roots: string[] = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

describe("the names of a failed warm close", () => {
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
      expect(warmCloseFailureFields(new JsonRpcCallError({ code, message: PRIVATE })).failureCode).toMatch(/^plugin_/);
    }
  });

  it.each([
    ["how the Runner's stop ended", new NativeSessionCloseUnrecoverableError({ runnerSuspended: false, proofWindowEnd: "suspend_not_completed" }),
      { failureKind: "runner_did_not_stop", failureCode: "native_session_close_unrecoverable:suspend_not_completed" }],
    ["a turn that did not settle", new NativeSessionCloseUnrecoverableError({ runnerSuspended: true, proofWindowEnd: "proven" }),
      { failureKind: "turn_not_settled", failureCode: "native_session_close_unrecoverable:proven" }],
    ["a check of the Runner", new RemoteRunnerRecoveryError({ stage: "process_verification", reason: "process_not_running" }),
      { failureKind: "runner_gone", failureCode: "runner_remote_process_identity_unavailable", closeStage: "process_verification",
        closeReason: "process_not_running" }],
    ["a code and its detail", new Error("runner_harness_state_mismatch: provider_identity_incomplete (mode_binding)"),
      { failureKind: "other", failureCode: "runner_harness_state_mismatch:provider_identity_incomplete" }],
    ["a code before a path", new Error(`runner_harness_backup_unsupported_entry:${PRIVATE}`),
      { failureKind: "file_kind_refused", failureCode: "runner_harness_backup_unsupported_entry" }],
    ["the first of several errors", new AggregateError([new Error("native_harness_backup_entry_limit"), new Error(PRIVATE)], PRIVATE),
      { failureKind: "too_many_files", failureCode: "native_harness_backup_entry_limit" }],
    ["the cause behind an unknown error", new Error(PRIVATE, { cause: new Error("native_session_lease_lost") }),
      { failureKind: "conversation_owned_elsewhere", failureCode: "native_session_lease_lost" }],
    ["a cut connection during the upload", noteWarmCloseFailure(Object.assign(new Error(PRIVATE), { code: "ECONNRESET" }), { stage: "upload" }),
      { failureKind: "upload_interrupted", failureCode: "network_econnreset", closeStage: "upload" }],
    ["a database error", Object.assign(new Error(PRIVATE), { name: "PostgresError", code: "57014" }),
      { failureKind: "database_failed", failureCode: "unforeseen_database_error" }],
    ["an unforeseen error, by its class and stage", noteWarmCloseFailure(new TypeError(PRIVATE), { stage: "publish" }),
      { failureKind: "other", failureCode: "unforeseen_type_error", closeStage: "publish" }],
    ["a class nobody listed", Object.assign(new Error(PRIVATE), { name: PRIVATE, code: PRIVATE }),
      { failureKind: "other", failureCode: "unforeseen_error" }],
    ["something that is no error", PRIVATE, { failureKind: "other", failureCode: "unforeseen_value" }],
  ])("names %s, and never its text", (_what, error, names) => {
    const fields = warmCloseFailureFields(error);
    expect(fields).toEqual({ closeStage: null, closeReason: null, ...names });
    expect(JSON.stringify(fields)).not.toMatch(/person|private|203/);
  });

  it("tells an archive's refused link from a refused kind of file, with one message for both", async () => {
    const failureOf = async (put: (root: string) => Promise<unknown>) => {
      const root = await mkdtemp(join(tmpdir(), "warm-close-names-"));
      roots.push(root);
      await mkdir(join(root, "saved"));
      await writeFile(join(root, "saved", "manifest.json"), "{}");
      await put(join(root, "saved"));
      const error = await captureNativeHarnessArchive(join(root, "saved"), join(root, "archive")).then(() => null, failure => failure);
      expect(error).toMatchObject({ message: "native_harness_archive_invalid" });
      return warmCloseFailureFields(error);
    };
    expect(await failureOf(root => symlink("/etc/hosts", join(root, "link"))))
      .toMatchObject({ failureKind: "link_refused", failureCode: "native_harness_archive_link_refused" });
    expect(await failureOf(async root => execFileSync("mkfifo", [join(root, "pipe")])))
      .toMatchObject({ failureKind: "file_kind_refused", failureCode: "native_harness_archive_file_kind_refused" });
  });
});
