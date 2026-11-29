import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";

/** Hash every byte; let callers validate each chunk before it is hashed. */
export async function hashFile(
  filePath: string,
  algorithm = "sha256",
  onChunk?: (chunk: Buffer) => void,
): Promise<string> {
  const hash = createHash(algorithm);
  for await (const chunk of createReadStream(filePath, { highWaterMark: 4 * 1024 * 1024 })) {
    onChunk?.(chunk);
    hash.update(chunk);
  }
  return hash.digest("hex");
}
