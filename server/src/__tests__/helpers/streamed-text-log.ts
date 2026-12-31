import { createHash } from "node:crypto";
import { expect } from "vitest";
import type { Db } from "@paperclipai/db";
import { objectLogProvider } from "../../services/heartbeat/__tests__/object-log-fixture.js";
import { createObjectRunLogStore } from "../../services/object-run-log-store.js";
import { createNativeRunLogCoverageVerifier, createNativeRunLogExporter } from "../../services/native-runtime/native-run-log-export.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";

let observedLayout: string | undefined;

// The S3 journal and exporter are real. Only the object provider is local;
// read back through a new store with no writer handles or cached segments.
export async function coldStreamLog(db: Db, binding: {companyId: string; agentId: string; runId: string}) {
  const { companyId, agentId, runId } = binding;
  const keys = new Set<string>();
  const provider = objectLogProvider(async ({ objectKey }) => { keys.add(objectKey); });
  const store = () => createObjectRunLogStore({ provider, keyPrefix: "main/run-logs", assertWriterAuthority: async () => undefined });
  const writer = store();
  const handle = await writer.begin({ companyId, agentId, runId, newRun: true });
  const exporter = createNativeRunLogExporter({ db, companyId, runId, afterCursor: 0,
    enqueue: async (cursor, chunk) => {
      await writer.enqueue!(handle, { stream: "stdout", ts: new Date().toISOString(), chunk,
        seq: cursor, sourceCursor: cursor, preservesSourceCoverage: true });
    }, flush: () => writer.flush!(handle) });
  await exporter.recover();
  const summary = await writer.finalize(handle);
  // Record the product's stock layout once; every key must use it and all three ids.
  expect(keys.size).toBeGreaterThan(0);
  for (const key of keys) {
    const layout = key.split("/")[2]!;
    expect(layout).toMatch(/^segments-v[0-9]+$/);
    if (!observedLayout) {
      observedLayout = layout;
      console.info("object log layout", layout);
    }
    expect(key.startsWith(`main/run-logs/${observedLayout}/${companyId}/${agentId}/${runId}/`)).toBe(true);
  }
  const reader = store();
  const { content, nextOffset } = await reader.read({ store: "s3_segments", logRef: handle.logRef }, { limitBytes: 4 * 1024 * 1024 });
  const bytes = Buffer.from(content);
  expect(bytes.length).toBe(summary.bytes);
  if (nextOffset !== undefined) expect(nextOffset).toBe(bytes.length);
  const verifier = createNativeRunLogCoverageVerifier(db, companyId, runId);
  await verifier.write(bytes);
  const through = await verifier.finish();
  const events = content.trimEnd().split("\n").map(line => JSON.parse(JSON.parse(line).chunk).event as PrpEvent);
  console.info("cold segments", { runId, keys: keys.size, through, records: events.length, sha256: createHash("sha256").update(bytes).digest("hex") });
  return { through, events };
}
