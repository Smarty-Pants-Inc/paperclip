import type { StorageProvider as StorageProviderId } from "@paperclipai/shared";
import type { Readable } from "node:stream";

export interface PutObjectInput {
  objectKey: string;
  signal?: AbortSignal;
  // Readable bodies stream straight to the backend (contentLength must be the
  // exact byte size); Buffer stays supported for small payloads.
  body: Buffer | Readable;
  contentType: string;
  contentLength: number;
  /**
   * Absolute path of a private file whose bytes are exactly `body`. A provider
   * may read ranges of it instead of the stream, so parts can upload in
   * parallel and be resent after a transient failure.
   */
  sourceFile?: string;
  /**
   * Hex SHA-256 of `sourceFile`, to be sent along: a store that can refuses
   * other bytes and keeps the sum with the version it makes. Others ignore it.
   */
  storeSha256?: string;
}

/**
 * The backend verified every uploaded byte against a digest the client sent
 * with it (Content-MD5 on each request), so a read-back is not needed to
 * prove the stored content.
 */
export interface PutObjectReceipt {
  integrity: "server_verified_md5";
  /** The version this upload made, and the SHA-256 the store must now report for it: only if the sum went along and the store keeps versions. */
  stored?: { versionId: string; sha256: string };
}

export interface GetObjectInput {
  objectKey: string;
  // S3 reads cancel pending requests and their response streams.
  signal?: AbortSignal;
  range?: {
    start: number;
    end: number;
  };
  /**
   * Read exactly this object version. The provider sends it on the first
   * request and on every resumed range, and returns the version it served; a
   * provider without object versions refuses the read.
   */
  versionId?: string;
}

export interface HeadObjectInput extends GetObjectInput {
  /** Also report the version, and the SHA-256 that the store holds for it. */
  storeSum?: true;
}

export interface DeleteObjectInput {
  objectKey: string;
  signal?: AbortSignal;
  /** Remove every version and delete marker of this exact key before returning. */
  allVersions?: boolean;
}

export interface GetObjectResult {
  stream: Readable;
  contentType?: string;
  contentLength?: number;
  etag?: string;
  lastModified?: Date;
  /** The object version the store served, when it reports one. */
  versionId?: string;
}

export interface HeadObjectResult {
  exists: boolean;
  contentType?: string;
  contentLength?: number;
  etag?: string;
  lastModified?: Date;
  /** The version that the answer is about, when the store reports one. */
  versionId?: string;
  /** Only on request (`storeSum`), and only if the store reports it. As S3 writes it: base64, and `-<parts>` behind the sum of the parts' sums. */
  storeSha256?: string;
}

export interface PresignObjectInput {
  objectKey: string;
  expiresInSeconds: number;
  contentType?: string;
  contentLength?: number;
}

export interface PresignedUrlResult {
  url: string;
  method: "PUT" | "GET";
  headers: Record<string, string>;
  expiresAt: Date;
}

export interface StorageProvider {
  id: StorageProviderId;
  readonly immutableObjectNamespace?: string;
  putObject(input: PutObjectInput): Promise<void | PutObjectReceipt>;
  getObject(input: GetObjectInput): Promise<GetObjectResult>;
  headObject(input: HeadObjectInput): Promise<HeadObjectResult>;
  deleteObject(input: DeleteObjectInput): Promise<void>;

  placeOf?(objectKey: string): ObjectPlace;
  presignPutObject?(input: PresignObjectInput): Promise<PresignedUrlResult>;
  presignGetObject?(input: PresignObjectInput): Promise<PresignedUrlResult>;

  putObjectConditional?(input: PutObjectInput & (
    | { ifNoneMatch: "*"; ifMatch?: never }
    | { ifMatch: string; ifNoneMatch?: never }
  )): Promise<{ etag: string }>;

  abortIncompleteUploads?(input: { objectKey: string; signal?: AbortSignal }): Promise<number>;

  listObjects?(input: { prefix: string; continuationToken?: string; signal?: AbortSignal }): Promise<{
    keys: string[];
    continuationToken?: string;
  }>;
}

export type PutFileInput = {
  signal?: AbortSignal;
  /** Server-allocated, company-prefixed key for durable idempotent uploads. Never accept from client input. */
  objectKey?: string;
  companyId: string;
  namespace: string;
  originalFilename: string | null;
  contentType: string;
} & ({ body: Buffer } | { body: Readable; byteSize: number; sha256: string; sourceFile?: string;
  /** Send `sha256` along, for the store to check and to keep. Needs `sourceFile`. */
  storeSum?: boolean });

export interface PutFileResult {
  provider: StorageProviderId;
  objectKey: string;
  contentType: string;
  byteSize: number;
  sha256: string;
  originalFilename: string | null;
  /** Present only when the backend verified every byte on receipt. */
  integrity?: PutObjectReceipt["integrity"];
  stored?: PutObjectReceipt["stored"];
}

/** Where this store keeps an object. A sum or a version says something only about the object at one such place. */
export type ObjectPlace = { /** "amazon", "s3 <host>" for any other store of that kind, or the provider's own id. */ provider: string; bucket: string | null; key: string };

export interface StorageService {
  placeOf?(objectKey: string): ObjectPlace;
  provider: StorageProviderId;
  readonly immutableObjectNamespace?: string;
  putFile(input: PutFileInput): Promise<PutFileResult>;
  getObject(companyId: string, objectKey: string, options?: Pick<GetObjectInput, "range" | "signal" | "versionId">): Promise<GetObjectResult>;
  headObject(companyId: string, objectKey: string, options?: Pick<HeadObjectInput, "signal" | "versionId" | "storeSum">): Promise<HeadObjectResult>;
  deleteObject(companyId: string, objectKey: string, options?: Pick<DeleteObjectInput, "signal" | "allVersions">): Promise<void>;
  abortIncompleteUploads?(companyId: string, objectKey: string, options?: { signal?: AbortSignal }): Promise<number>;
  presignPutObject?(companyId: string, objectKey: string, options: Omit<PresignObjectInput, "objectKey">): Promise<PresignedUrlResult>;
  presignGetObject?(companyId: string, objectKey: string, options: Omit<PresignObjectInput, "objectKey">): Promise<PresignedUrlResult>;
}
