import { readFile } from "node:fs/promises";
import { and, desc, eq } from "drizzle-orm";
import { nativeHarnessBackups, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { loadConfig } from "../src/config.js";
import { fileCommandWriter } from "../src/secrets/file-command-writer.fork.js";
import { getStorageService } from "../src/storage/index.js";
import { createStorageProviderFromConfig } from "../src/storage/provider-registry.js";
import { bounded } from "../src/services/native-runtime/checkpoint-restore.fork.js";
import { UnreadCheckpoint } from "../src/services/native-runtime/checkpoint-file.fork.js";
import { assertServerCutoff, candidate, checkpointTimeout, InvalidServerCutoff, moveCheckpoint, Refused, walk } from "../src/services/native-runtime/checkpoint-move.fork.js";
import { reference, receiveObject } from "../src/services/native-runtime/native-harness-object.js";

async function verifyStore(db: Db, companyId: string) {
  const provider = createStorageProviderFromConfig(loadConfig());
  if (!provider.listObjects || provider.id !== "s3") throw new Refused("a listable object store is required");
  await provider.listObjects({ prefix: companyId + "/runner-checkpoints/", signal: AbortSignal.timeout(30_000) });
  const [sample] = await bounded(db, tx => tx.select().from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.status, "current")))
    .orderBy(desc(nativeHarnessBackups.createdAt)).limit(1));
  if (!sample) throw new Refused("no stored conversation to verify");
  const ref = reference(sample);
  const signal = AbortSignal.timeout(60_000);
  const object = await getStorageService().getObject(companyId, ref.objectKey, { signal });
  await receiveObject(object, ref, undefined, signal);
}

function reason(error: unknown) {
  return error instanceof Refused ? error.message : error instanceof UnreadCheckpoint ? error.kind : "database or store failure";
}

// The digest describes the pre-move ciphertext. Restore uses the same
// validated list for selection, not as a digest of the resealed journal.
export async function readArchiveCheck(company: string, file: string, report: (id: string, error: Refused) => void) {
  const entries: unknown = JSON.parse(await readFile(file, "utf8"));
  if (!Array.isArray(entries) || !entries.length || entries.length > 10_000) throw new Refused("expected 1 to 10000 comparisons");
  const ids = new Set<string>();
  const accepted: { runId: string; contentSha256: string }[] = [];
  for (const entry of entries) {
    const id = entry?.runId;
    if (typeof id !== "string" || !isUuidLike(id)) { report("invalid ID", new Refused("invalid comparison")); continue; }
    if (entry.companyId !== company || typeof entry.contentSha256 !== "string" || !/^[a-f0-9]{64}$/.test(entry.contentSha256)
      || ids.has(id)) { report(id, new Refused("wrong company, digest or duplicate")); continue; }
    ids.add(id);
    accepted.push({ runId: id, contentSha256: entry.contentSha256 });
  }
  return accepted;
}

function parseCutoff(value: string | undefined) {
  // Use an explicit UTC instant and compare at database precision. Never
  // assume the operator's local time zone or normalize an impossible date.
  if (!value || !/^\d{4}-\d\d-\d\dT(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,6})?Z$/.test(value)) {
    throw new Refused("--servers-ended-before requires a UTC time like 2026-01-01T00:00:00Z");
  }
  return value;
}

export async function checkpointMove(db: Db, command: "dry" | "move", args: string[]) {
  const [company, ...options] = args;
  let days = 3, manifest: string | undefined, apply = false;
  let serversEndedBefore: string | undefined;
  const seen = new Set<string>();
  if (!company || !isUuidLike(company)) throw new Refused("company UUID required");
  while (options.length) {
    const flag = options.shift()!;
    if (seen.has(flag)) throw new Refused("duplicate option");
    seen.add(flag);
    if (flag === "--days") {
      days = Number(options.shift());
      if (!Number.isSafeInteger(days) || days < 2 || days > 36500) throw new Refused("invalid age");
    } else if (command === "move" && flag === "--archive-check") manifest = options.shift();
    else if (command === "move" && flag === "--servers-ended-before") serversEndedBefore = parseCutoff(options.shift());
    else if (command === "move" && flag === "--apply") apply = true;
    else throw new Refused("unknown option");
  }
  const confirmation = serversEndedBefore
    ? { serversEndedBefore, operatorConfirmation: `Operator confirms no server process started before ${serversEndedBefore} is still running.` }
    : undefined;
  let eligible = 0, refused = 0, moved = 0, records = 0;
  const report = (id: string, error: unknown) => {
    console.error(id, command === "dry" ? checkpointTimeout(error) ?? reason(error) : reason(error));
    refused++;
  };
  if (command === "dry") {
    for await (const run of walk(db, company, days)) {
      try {
        const rows = await moveCheckpoint(db, run, days);
        console.log(run.runId, "eligible", rows);
        eligible++; records += rows;
      } catch (error) { report(run.runId, error); }
    }
  } else {
    if (!manifest) throw new Refused("--archive-check is required");
    const keyFile = loadConfig().secretsMasterKeyFilePath;
    // A timed-out query can also reject the transaction at commit, even
    // after the proof itself has returned a refusal.
    const writer = await bounded(db, tx => fileCommandWriter(tx, keyFile)).catch(error => {
      const timeout = checkpointTimeout(error);
      if (timeout) console.error(timeout);
      return { reason: "master_key_unverified" } as const;
    });
    if (writer.reason) {
      console.error(writer.reason);
      process.exitCode = 1;
    }
    if (confirmation && (!writer.reason || writer.reason === "server_key_mismatch")) {
      // A refused proof returns no list. Still report contradicting boots
      // when an older server with no key registration is the reason.
      await bounded(db, tx => assertServerCutoff(tx, confirmation.serversEndedBefore, writer.reason ? undefined : writer.servers));
    }
    if (writer.reason) return;
    if (confirmation) console.error(confirmation.operatorConfirmation);
    const entries = await readArchiveCheck(company, manifest, report);
    if (apply) await verifyStore(db, company);
    for (const entry of entries) {
      const id = entry.runId;
      try {
        const run = await bounded(db, tx => candidate(tx, company, id, days, serversEndedBefore));
        const rows = await moveCheckpoint(db, run, days, entry.contentSha256, apply, writer.cipher);
        console.log(id, apply ? "moved" : "would move", rows);
        eligible++; records += rows;
        if (apply) moved++;
      } catch (error) {
        report(id, error);
        if (error instanceof InvalidServerCutoff) break;
      }
    }
  }
  console.log(JSON.stringify({ command, apply, eligible, moved, records, refused, ...confirmation }));
  if (refused) process.exitCode = 1;
}
