// Server-only, fixed-shape storage failure details for error reporting. The
// provider that owns the protocol normalizes them; reporting reads only this
// record and never the provider's error payload.

export type StorageFailureOperation =
  | "put_object"
  | "get_object"
  | "read_object_body"
  | "head_object"
  | "delete_object"
  | "create_multipart_upload"
  | "upload_part"
  | "complete_multipart_upload";

export interface StorageFailureDiagnostics {
  provider: "s3";
  operation: StorageFailureOperation;
  errorCode: string;
  httpStatus: number | null;
  requestId: string | null;
  attempts: number | null;
}

const recorded = new WeakMap<object, Readonly<StorageFailureDiagnostics>>();

/** Keep the first record: it names the call that actually failed. */
export function recordStorageFailure(error: unknown, diagnostics: StorageFailureDiagnostics): void {
  if (!error || typeof error !== "object" || recorded.has(error)) return;
  recorded.set(error, Object.freeze({ ...diagnostics }));
}

/** A short code for a log line. The error itself can carry an object key, a path or a provider's own text. */
export function storageErrorCode(error: unknown): string {
  const storage = storageFailureDiagnosticsFor(error);
  if (storage) return storage.errorCode;
  const code = error instanceof Error
    ? Object.getOwnPropertyDescriptor(error, "code")?.value ?? Object.getOwnPropertyDescriptor(error, "name")?.value
    : undefined;
  return typeof code === "string" && /^[A-Za-z][A-Za-z0-9._-]{0,63}$/.test(code) ? code : "unknown";
}

export function storageFailureDiagnosticsFor(error: unknown): Readonly<StorageFailureDiagnostics> | null {
  if (!error || typeof error !== "object") return null;
  return recorded.get(error) ?? null;
}
