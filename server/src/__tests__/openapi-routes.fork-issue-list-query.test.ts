import express from "express";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { errorHandler } from "../middleware/index.js";
import { openApiRoutes } from "../routes/openapi.js";

// Guard for the query contract of GET /api/companies/{companyId}/issues.
//
// The list of keys comes from the handler's own source, so a key added to the
// handler without an OpenAPI entry fails here and is named. An agent learns the
// filters only from the generated document (search_api reads it), so each
// documented key also needs a description.
//
// This is a fork-only file: openapi-routes.test.ts is an upstream file.

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ISSUES_ROUTE_SOURCE = fs.readFileSync(
  path.resolve(__dirname, "../routes/issues.ts"),
  "utf8",
);

const LIST_ROUTE_START = 'router.get("/companies/:companyId/issues", async';
// The next route registered after the list handler ends its body.
const LIST_ROUTE_END = "  router.get(";

function listHandlerSource() {
  const start = ISSUES_ROUTE_SOURCE.indexOf(LIST_ROUTE_START);
  expect(start, "list handler not found in routes/issues.ts").toBeGreaterThan(-1);
  const end = ISSUES_ROUTE_SOURCE.indexOf(
    LIST_ROUTE_END,
    start + LIST_ROUTE_START.length,
  );
  expect(end, "end of list handler not found in routes/issues.ts").toBeGreaterThan(start);
  return ISSUES_ROUTE_SOURCE.slice(start, end);
}

// Keys the handler reads through `parseIssueListUuidQueryParams(req.query)`.
function uuidQueryKeys() {
  const match =
    /const ISSUE_LIST_UUID_QUERY_PARAMS = \[([\s\S]*?)\] as const;/.exec(
      ISSUES_ROUTE_SOURCE,
    );
  expect(match, "ISSUE_LIST_UUID_QUERY_PARAMS not found in routes/issues.ts").not.toBeNull();
  return [...match![1]!.matchAll(/"([^"]+)"/g)].map((entry) => entry[1]!);
}

function handlerQueryKeys() {
  const source = listHandlerSource();
  const keys = new Set<string>();
  for (const match of source.matchAll(/req\.query\.([A-Za-z_$][\w$]*)/g)) {
    keys.add(match[1]!);
  }
  for (const match of source.matchAll(/req\.query\[\s*["'`]([^"'`]+)["'`]\s*\]/g)) {
    keys.add(match[1]!);
  }
  // Any other use of the whole `req.query` hides keys from this guard. The one
  // known use hands it to the UUID parser; a new one fails instead of passing
  // unseen.
  const uuidParserCall = "parseIssueListUuidQueryParams(req.query)";
  const otherWholeQueryUses = [
    ...source.split(uuidParserCall).join("").matchAll(/req\.query(?![\w$.[])/g),
  ];
  expect(
    otherWholeQueryUses.length,
    "the list handler reads req.query in a form this guard cannot list",
  ).toBe(0);
  if (source.includes(uuidParserCall)) {
    for (const key of uuidQueryKeys()) keys.add(key);
  }
  return [...keys].sort();
}

async function documentedListQueryParameters() {
  const app = express();
  app.use("/api", openApiRoutes());
  app.use(errorHandler);
  const response = await request(app).get("/api/openapi.json");
  expect(response.status).toBe(200);
  const operation =
    response.body.paths["/api/companies/{companyId}/issues"]?.get;
  expect(operation, "GET /api/companies/{companyId}/issues is not documented").toBeTruthy();
  return (operation.parameters as Array<{
    name: string;
    in: string;
    description?: string;
  }>).filter((parameter) => parameter.in === "query");
}

describe("GET /api/companies/{companyId}/issues query documentation", () => {
  it("documents every query key the handler reads", async () => {
    const handlerKeys = handlerQueryKeys();
    expect(handlerKeys.length).toBeGreaterThan(40);
    const documented = new Set(
      (await documentedListQueryParameters()).map((parameter) => parameter.name),
    );
    const missing = handlerKeys.filter((key) => !documented.has(key));
    expect(missing, `handler reads query keys the OpenAPI entry does not document`).toEqual([]);
  });

  it("describes every documented query parameter", async () => {
    const withoutDescription = (await documentedListQueryParameters())
      .filter((parameter) => !parameter.description?.trim())
      .map((parameter) => parameter.name);
    expect(withoutDescription, "documented query parameters without a description").toEqual([]);
  });
});
