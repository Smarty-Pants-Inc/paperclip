// Fork: the operator's list of saved model names that another model answers. Display only.
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import type { Db } from "@paperclipai/db";
import { healthRoutes } from "../routes/health.js";
import { getModelAnswerNames, MODEL_ANSWER_NAMES_ENV } from "../services/model-answer-names.fork.js";

const list = [{ saved: "example-model-1", savedLabel: "Model 1", shown: "Model 2", since: "2026-12-21T22:31:00Z" }];

function get(value: string | undefined, actor: "board" | "none") {
  const app = express();
  app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: actor }; next(); });
  app.use("/health", healthRoutes({ execute: async () => [{ ok: 1 }] } as unknown as Db, { deploymentMode: "authenticated",
    deploymentExposure: "private", authReady: true, companyDeletionEnabled: true,
    runtimeEnv: value === undefined ? {} : { [MODEL_ANSWER_NAMES_ENV]: value } }));
  return request(app).get("/health").expect(200);
}

it("gives a signed-in page the operator's names, and nobody else", async () => {
  expect((await get(JSON.stringify(list), "board")).body.modelAnswers).toEqual(list);
  expect((await get(JSON.stringify(list), "none")).body).not.toHaveProperty("modelAnswers");
});

it.each([undefined, "", "[]", "{", '[{"saved":"a/b","savedLabel":"A","shown":"B","since":"2026-12-21T22:31:00Z"}]',
  '[{"saved":"a","savedLabel":"A","shown":"B","since":"yesterday"}]'])("leaves the response as it was: %s", async value => {
  expect((await get(value, "board")).body).not.toHaveProperty("modelAnswers");
  expect(getModelAnswerNames({ [MODEL_ANSWER_NAMES_ENV]: value })).toEqual([]);
});
