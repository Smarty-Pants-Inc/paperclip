// Fork-only guard, kept apart from the upstream file openapi-routes.test.ts.
// The hand-written OpenAPI converter in routes/openapi.ts turns a Zod type it
// does not know into `{}`. A route whose JSON request body is `{}` tells a
// client and an agent (the `search_api` tool reads this document) nothing
// about the fields it may send. This guard reads the document through the real
// `/openapi.json` route and fails for every operation whose JSON request body
// schema is empty.
import express from "express";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { openApiRoutes } from "../routes/openapi.js";

type Operation = { requestBody?: { content?: Record<string, { schema?: unknown }> } };

const HTTP_METHODS = new Set(["get", "put", "post", "delete", "options", "head", "patch"]);

// An operation may be listed here only with the reason its JSON body is
// deliberately empty. The list is empty: no route has such a body.
const deliberatelyEmptyJsonBodies = new Map<string, string>([]);

function isEmptySchema(schema: unknown): boolean {
  return (
    schema !== null &&
    typeof schema === "object" &&
    !Array.isArray(schema) &&
    Object.keys(schema as object).length === 0
  );
}

describe("OpenAPI document: JSON request bodies", () => {
  it("describes the fields of every application/json request body", async () => {
    const app = express();
    app.use("/api", openApiRoutes());
    const response = await request(app).get("/api/openapi.json");
    expect(response.status).toBe(200);

    const offenders: string[] = [];
    let jsonBodies = 0;
    for (const [path, item] of Object.entries<Record<string, Operation>>(response.body.paths)) {
      for (const [method, operation] of Object.entries(item)) {
        if (!HTTP_METHODS.has(method)) continue;
        const media = operation.requestBody?.content?.["application/json"];
        if (!media) continue;
        jsonBodies += 1;
        const operationId = `${method.toUpperCase()} ${path}`;
        if (isEmptySchema(media.schema) && !deliberatelyEmptyJsonBodies.has(operationId)) {
          offenders.push(operationId);
        }
      }
    }

    // The scan must reach the catalog, or an empty result proves nothing.
    expect(jsonBodies).toBeGreaterThan(100);
    expect(
      offenders,
      `${offenders.length} operation(s) publish an empty \`{}\` schema for their application/json request body. ` +
        `The OpenAPI converter (server/src/routes/openapi.ts) does not know the Zod type of the body: ${offenders.join(", ")}`,
    ).toEqual([]);
  });
});
