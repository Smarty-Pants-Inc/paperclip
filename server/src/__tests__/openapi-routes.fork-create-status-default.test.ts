// Fork-only, kept apart from the upstream file openapi-routes.test.ts.
// The create-issue schemas fill in `status` when a caller omits it: `todo` for a
// task with an assignee, `backlog` for one without. An assigned task in
// `backlog` gets no assignment wake, so it never starts. So the OpenAPI document
// (the `search_api` tool reads it) must not tell a caller to send `status`, and
// the example body that `call_api` prints when it refuses a call must not carry
// one: that example takes the first listed value of a field, and the first
// status is `backlog`.
import express from "express";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { createChildIssueSchema, createIssueSchema } from "@paperclipai/shared";
import { openApiRoutes } from "../routes/openapi.js";
import { queueIssueAssignmentWakeup } from "../services/issue-assignment-wakeup.js";
import { runnerApiOperation } from "../services/native-runtime/runner-api-catalog.js";
import {
  assertRunnerApiDispatchable,
  validateRunnerApiCall,
} from "../services/native-runtime/runner-api-client.js";

type JsonSchema = {
  type?: string;
  enum?: unknown[];
  properties?: Record<string, JsonSchema>;
  items?: JsonSchema;
  required?: string[];
};
type Body = Record<string, unknown>;
type CreatedTask = { status: string; assigneeAgentId?: string | null };

const assigneeAgentId = "22222222-2222-4222-8222-222222222222";
const context = {
  companyId: "company-a",
  issueId: "issue-a",
  issueIdentifier: "API-1",
  runId: "run-a",
  workMode: "standard",
};

// The routes that create tasks with a create-issue schema: where a task's body
// sits in the request body, and the schema the route parses each task with.
const createRoutes: Array<{
  operationId: string;
  pathParams: Record<string, string>;
  taskSchema: (body: JsonSchema) => JsonSchema;
  taskBodies: (body: Body) => Body[];
  parseTask: (task: Body) => CreatedTask;
}> = [
  {
    operationId: "POST /api/companies/{companyId}/issues",
    pathParams: {},
    taskSchema: (body) => body,
    taskBodies: (body) => [body],
    parseTask: (task) => createIssueSchema.parse(task),
  },
  {
    operationId: "POST /api/issues/{id}/children",
    pathParams: { id: "parent-issue" },
    taskSchema: (body) => body,
    taskBodies: (body) => [body],
    parseTask: (task) => createChildIssueSchema.parse(task),
  },
  {
    operationId: "POST /api/issues/{id}/accepted-plan-decompositions",
    pathParams: { id: "parent-issue" },
    taskSchema: (body) => body.properties!.children!.items!,
    // An example with an empty `children` list creates no task, so the caller
    // adds one child of its own.
    taskBodies: (body) => {
      const children = (body.children as Body[] | undefined) ?? [];
      return children.length ? children : [{}];
    },
    parseTask: (task) => createChildIssueSchema.parse(task),
  },
];

async function requestBodySchema(operationId: string): Promise<JsonSchema> {
  const app = express();
  app.use("/api", openApiRoutes());
  const response = await request(app).get("/api/openapi.json");
  expect(response.status).toBe(200);
  const [method, path] = operationId.split(" ");
  return response.body.paths[path!][method!.toLowerCase()].requestBody.content["application/json"].schema;
}

// A body made only from the fields the document lists as required, each with
// its first listed value, as a caller that follows the document sends it.
function bodyFromRequiredFields(schema: JsonSchema): unknown {
  if (schema.type === "array") return schema.items ? [bodyFromRequiredFields(schema.items)] : [];
  if (schema.enum?.length) return schema.enum[0];
  if (schema.type !== "object") return "value";
  const properties = schema.properties ?? {};
  return Object.fromEntries(
    (schema.required ?? []).map((name) => [name, bodyFromRequiredFields(properties[name]!)]),
  );
}

function refusal(call: () => unknown): string | undefined {
  try {
    call();
  } catch (error) {
    return (error as Error).message;
  }
  return undefined;
}

// The example bodies `call_api` prints when it refuses a create: for a body
// that is not a JSON object, and for a missing body if it refuses that too.
function printedExampleBodies(operationId: string, pathParams: Record<string, string>): Body[] {
  const notAnObject = { operationId, pathParams, body: JSON.stringify({ title: "Fix the login page" }) };
  const noBody = { operationId, pathParams };
  const messages = [
    refusal(() => validateRunnerApiCall(notAnObject, context)),
    refusal(() =>
      assertRunnerApiDispatchable(
        runnerApiOperation(operationId),
        validateRunnerApiCall(noBody, context).input,
        noBody,
      ),
    ),
  ];
  expect(messages[0], "call_api refuses a body that is not a JSON object").toBeDefined();
  return messages.filter((message): message is string => message !== undefined).map((message) => {
    const example = /for example: (\{.*\})/i.exec(message)?.[1];
    expect(example, message).toBeDefined();
    return JSON.parse(example!).body as Body;
  });
}

// Creates the tasks of a request body as a caller that adds a title and an
// assignee to it would, with the create-issue schema the route parses them
// with, and queues each one's assignment wake. Returns their statuses and the
// agents woken.
async function createAssigned(route: (typeof createRoutes)[number], body: Body) {
  const woken: string[] = [];
  const statuses: string[] = [];
  for (const taskBody of route.taskBodies(body)) {
    const task = route.parseTask({ title: "Fix the login page", ...taskBody, assigneeAgentId });
    statuses.push(task.status);
    await queueIssueAssignmentWakeup({
      heartbeat: { wakeup: async (agentId) => void woken.push(agentId) },
      issue: { id: "new-task", assigneeAgentId: task.assigneeAgentId ?? null, status: task.status },
      reason: "issue_assigned",
      mutation: "create",
      contextSource: "issue.create",
    });
  }
  return { statuses, woken };
}

describe("OpenAPI document: status on the create-issue routes", () => {
  it.each(createRoutes)("does not list status as required for $operationId", async (route) => {
    const task = route.taskSchema(await requestBodySchema(route.operationId));
    // The document still describes status and its values; the first is backlog.
    expect(task.properties?.status?.enum?.[0]).toBe("backlog");
    expect(task.required ?? []).not.toContain("status");
  });

  it.each(createRoutes)(
    "starts an assigned task made from the document's required fields for $operationId",
    async (route) => {
      const body = bodyFromRequiredFields(await requestBodySchema(route.operationId)) as Body;
      expect(await createAssigned(route, body)).toEqual({
        statuses: ["todo"],
        woken: [assigneeAgentId],
      });
    },
  );

  it.each(createRoutes)(
    "starts an assigned task made from the example call_api prints for $operationId",
    async (route) => {
      const examples = printedExampleBodies(route.operationId, route.pathParams);
      expect(examples.length).toBeGreaterThan(0);
      for (const example of examples) {
        expect(await createAssigned(route, example)).toEqual({
          statuses: ["todo"],
          woken: [assigneeAgentId],
        });
      }
    },
  );
});
