import { z } from "zod";
import { loadStorageConfig, type StorageConfig } from "../storage/config.js";
import { createStorageProviderFromConfig } from "../storage/provider-registry.js";
import { storeName, pieceStoreWord, matchesLogStore } from "./run-log-journal-stores.js";
import { RunLogPieceError } from "./run-log-pieces.js";

const digits = "0123456789abcdef";
const table = z.array(z.object({
  name: z.string().regex(storeName), region: z.string().trim().min(1), bucket: z.string().trim().min(1),
  address: z.string().url().regex(/^https?:\/\//).transform(address => new URL(address).origin),
  digits: z.string().regex(/^[0-9a-f]+$/),
}).strict());

export function resolveRunEvidenceStorage(config: StorageConfig = loadStorageConfig()) {
  if (config.storageProvider !== "s3") return undefined;
  const provider = createStorageProviderFromConfig(config);
  const keyPrefix = "run-logs";
  const configured = process.env.PAPERCLIP_RUN_LOG_STORES;
  let stores: z.infer<typeof table> | undefined;
  return {
    provider, keyPrefix, tracePrefix: "provider-traces",
    pieces(runId: string, recorded?: string) {
      const bad = () => new RunLogPieceError("run_log_piece_store");
      if (!stores) {
        try {
          const parsed = table.parse(configured === undefined ? [{
            name: "main", bucket: config.storageS3Bucket, region: config.storageS3Region, digits,
            address: config.storageS3Endpoint || `https://s3.${config.storageS3Region}.amazonaws.com`,
          }] : JSON.parse(configured));
          if (parsed.map(s => s.digits).join("").split("").sort().join("") !== digits ||
              new Set(parsed.map(s => s.name)).size !== parsed.length) throw bad();
          stores = parsed;
        } catch { throw bad(); }
      }
      const entry = stores.find(s => s.digits.includes(runId[0]!));
      if (!entry || recorded && !matchesLogStore(pieceStoreWord(entry.name), recorded)) throw bad();
      const { region, ...mark } = entry;
      const store = pieceStoreWord(mark.name);
      return {
        keyPrefix, store, mark,
        create: () => createStorageProviderFromConfig({
          ...config, storageS3Bucket: mark.bucket, storageS3Region: region, storageS3Endpoint: mark.address,
        }),
      };
    },
  };
}
