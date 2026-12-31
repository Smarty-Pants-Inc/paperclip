import { createSshCommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/ssh";
import {
  MAX_REMOTE_DELIVERABLE_BYTES,
  REMOTE_CHUNK_HEADER_OVERHEAD_BYTES,
  REMOTE_FILE_STREAM_CHUNK_BYTES,
} from "./remote-deliverable-file.js";

// Keep the existing command budget unless a small attachment limit leaves
// no room for the offset and identity alongside one full base64 piece.
const pieceBytes = Math.min(MAX_REMOTE_DELIVERABLE_BYTES, REMOTE_FILE_STREAM_CHUNK_BYTES);
export const NATIVE_SSH_MAX_BUFFER_BYTES = Math.max(
  4 * Math.ceil(MAX_REMOTE_DELIVERABLE_BYTES / 3),
  REMOTE_CHUNK_HEADER_OVERHEAD_BYTES + 4 * Math.ceil(pieceBytes / 3),
);

/** The command transport used by a native session on an operator-bound SSH host. */
export function createNativeSshCommandRunner(
  input: Pick<Parameters<typeof createSshCommandManagedRuntimeRunner>[0], "spec" | "defaultCwd">,
) {
  return createSshCommandManagedRuntimeRunner({
    ...input,
    maxBufferBytes: NATIVE_SSH_MAX_BUFFER_BYTES,
  });
}
