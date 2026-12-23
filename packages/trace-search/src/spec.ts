/**
 * The S3 Vectors resources trace search uses, as data. Docs read 2026-12-15:
 * - https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-indexes.html
 * - https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-configuring-full-text-search.html
 * - https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-limitations.html
 * - https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-hybrid-search.html
 *
 * Index name, dimension, distance metric and non-filterable keys cannot change after
 * creation. Any key not listed as non-filterable is filterable.
 */
export const TRACE_SEARCH_REGION = "eu-central-1";
/** The vector bucket comes only from the deployment (PAPERCLIP_TRACE_SEARCH_BUCKET); there is no default. */
export function traceSearchBucket(env: NodeJS.ProcessEnv = process.env): string {
  const bucket = env.PAPERCLIP_TRACE_SEARCH_BUCKET?.trim();
  if (!bucket) throw new Error("trace_search_bucket_unset: set PAPERCLIP_TRACE_SEARCH_BUCKET");
  return bucket;
}
export const EMBEDDING_MODEL = "Xenova/bge-small-en-v1.5";
export const EMBEDDING_DIMENSION = 384;
/** bge-small-en-v1.5 reads at most 512 tokens, special tokens included. */
export const EMBEDDING_MAX_TOKENS = 512;
/** The model repository commit the files are fetched at (not the moving main revision). */
export const EMBEDDING_MODEL_REVISION = "ea104dacec62c0de699686887e3f920caeb4f3e3";
/** sha256 of onnx/model_quantized.onnx at that revision. */
export const MODEL_SHA256 = "6c9c6101a956d62dfb5e7190c538226c0c5bb9cb27b651234b6df063ee7dbfe4";
/** sha256 of the model's tokenizer.json, the file passage token counts are made with. */
export const TOKENIZER_SHA256 = "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66";

/** The BM25 field. Standard analyzer (no language): identifiers are not stemmed.
 * The index reserves link, ts, agent_name, seq and part_index as non-filterable, but the
 * ingest no longer writes them: the tool derives them at query time. An unused key costs nothing. */
export const TEXT_FIELD = "text";
export const NON_FILTERABLE_KEYS = ["text", "link", "source", "ts", "agent_name", "seq", "part_index"] as const;
/** ts_start and ts_end are epoch milliseconds (numbers), for since/until filters. */
export const FILTERABLE_KEYS = ["run_id", "session_id", "agent_id", "role", "tool", "entry_type", "ts_start", "ts_end"] as const;

/** Limits (s3-vectors-limitations.html). */
export const LIMITS = {
  vectorsPerPut: 500,
  fullTextFieldBytes: 100 * 1024,
  queryTextChars: 1024,
  /** One page of a single-page search (the CLI and searchTraces). */
  maxTopK: 100,
  /**
   * The most candidates one ranked QueryVectors query can return: "Top-K results per QueryVectors request: Up to
   * 10,000" (s3-vectors-limitations.html, read 2026-12-15). They come page by page: the same request is repeated
   * with each response's nextToken until there is none (s3-vectors-query.html, read 2026-12-15).
   */
  maxCandidates: 10_000,
} as const;

/** PutVectors bills at least 128 KB per request (S3 pricing page, read 2026-12-15). */
export const MIN_BILLED_PUT_BYTES = 128 * 1024;

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** One ENHANCED index per company. */
export function traceIndexName(companyId: string): string {
  const id = companyId.trim().toLowerCase();
  // The value is not echoed: an invalid id is input this package does not log.
  if (!UUID.test(id)) throw new Error("trace_search_company_id_invalid");
  return `traces-${id}`;
}

export function createIndexInput(companyId: string, bucket: string) {
  return {
    vectorBucketName: bucket,
    indexName: traceIndexName(companyId),
    dataType: "float32" as const,
    dimension: EMBEDDING_DIMENSION,
    distanceMetric: "cosine" as const,
    metadataConfiguration: {
      nonFilterableMetadataKeys: [...NON_FILTERABLE_KEYS],
      textSearchConfigurations: [{ metadataKey: TEXT_FIELD }],
    },
  };
}

export function createBucketInput(bucket: string) {
  return { vectorBucketName: bucket, encryptionConfiguration: { sseType: "AES256" as const } };
}

/** IAM policy documents for the approvers. `account` is the AWS account id. */
export function iamPolicies(account: string, bucket: string, region = TRACE_SEARCH_REGION) {
  const bucketArn = `arn:aws:s3vectors:${region}:${account}:bucket/${bucket}`;
  const indexArn = `${bucketArn}/index/traces-*`;
  const policy = (sid: string, actions: string[], resources: string[]) => ({
    Version: "2012-10-17",
    Statement: [{ Sid: sid, Effect: "Allow", Action: actions, Resource: resources }],
  });
  return {
    provisioner: policy("TraceSearchProvision", ["s3vectors:CreateVectorBucket", "s3vectors:GetVectorBucket",
      "s3vectors:CreateIndex", "s3vectors:GetIndex", "s3vectors:ListIndexes"], [bucketArn, indexArn]),
    // A same-key PutVectors overwrites, so the indexer needs no DeleteVectors.
    indexer: policy("TraceSearchIndex", ["s3vectors:PutVectors", "s3vectors:GetIndex", "s3vectors:ListIndexes"],
      [bucketArn, indexArn]),
    // QueryVectors needs GetVectors too when it uses queryTexts, a filter or returnMetadata.
    searcher: policy("TraceSearchQuery", ["s3vectors:QueryVectors", "s3vectors:GetVectors"], [indexArn]),
  };
}
