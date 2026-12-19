import { CreateIndexCommand, CreateVectorBucketCommand, GetIndexCommand, GetVectorBucketCommand } from "@aws-sdk/client-s3vectors";
import type { VectorsClient } from "./ingest.js";
import { createBucketInput, createIndexInput, traceSearchBucket } from "./spec.js";

export type ProvisionStep = { operation: string; input: Record<string, unknown>; outcome: "planned" | "created" | "exists" };

const notFound = (error: unknown) => !!error && typeof error === "object" && (error as { name?: string }).name === "NotFoundException";

/**
 * Create the vector bucket and one index per company, or (dry run) return the exact
 * requests. An existing bucket or index is left as it is.
 */
export async function provisionTraceSearch(input: {
  companyIds: string[];
  bucket?: string;
  createBucket?: boolean;
  client?: VectorsClient;
  dryRun?: boolean;
}): Promise<ProvisionStep[]> {
  const bucket = input.bucket ?? traceSearchBucket();
  const steps: ProvisionStep[] = [];
  const dryRun = input.dryRun !== false;
  if (!dryRun && !input.client) throw new Error("trace_search_client_required");
  const exists = async (command: object) => {
    try { await input.client!.send(command); return true; }
    catch (error) { if (notFound(error)) return false; throw error; }
  };
  if (input.createBucket) {
    const request = createBucketInput(bucket);
    if (dryRun) steps.push({ operation: "CreateVectorBucket", input: request, outcome: "planned" });
    else if (await exists(new GetVectorBucketCommand({ vectorBucketName: bucket }))) steps.push({ operation: "CreateVectorBucket", input: request, outcome: "exists" });
    else { await input.client!.send(new CreateVectorBucketCommand(request)); steps.push({ operation: "CreateVectorBucket", input: request, outcome: "created" }); }
  }
  for (const companyId of input.companyIds) {
    const request = createIndexInput(companyId, bucket);
    if (dryRun) { steps.push({ operation: "CreateIndex", input: request, outcome: "planned" }); continue; }
    if (await exists(new GetIndexCommand({ vectorBucketName: bucket, indexName: request.indexName }))) {
      steps.push({ operation: "CreateIndex", input: request, outcome: "exists" });
      continue;
    }
    await input.client!.send(new CreateIndexCommand(request));
    steps.push({ operation: "CreateIndex", input: request, outcome: "created" });
  }
  return steps;
}
