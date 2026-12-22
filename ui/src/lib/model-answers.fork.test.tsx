// @vitest-environment jsdom
// Fork: pages print the model that answers a saved name.
import { act } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { expect, it } from "vitest";
import { queryKeys } from "./queryKeys";
import { modelAnswer, modelTotalsLabel, savedNameNote, useModelAnswers } from "./model-answers";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
const list = [{ saved: "example-model-1", savedLabel: "Model 1", shown: "Model 2", since: "2026-12-21T22:31:00Z" }];

it("renames only a listed name, with or without its provider prefix", () => {
  expect(modelAnswer(list, "paperclip/example-model-1")?.shown).toBe("Model 2");
  expect(modelAnswer(list, "example-model-1")).toBe(list[0]);
  expect(savedNameNote(list[0]!)).toBe("Saved name: Model 1");
  for (const other of ["example-model", "other-model", "", null, undefined]) expect(modelAnswer(list, other)).toBeUndefined();
  expect(modelAnswer([], "example-model-1")).toBeUndefined();
});

it("keeps the own name of a run from before the change", () => {
  expect(modelAnswer(list, "example-model-1", "2026-12-21T22:30:59Z")).toBeUndefined();
  expect(modelAnswer(list, "example-model-1", new Date("2026-12-21T22:31:00Z"))?.shown).toBe("Model 2");
});

it("names both models in a total", () => {
  expect(modelTotalsLabel(list, "example-model-1")).toMatch(/^Model 2 \(Model 1 until Dec 2[12]\)$/);
  expect(modelTotalsLabel(list, "example-model-3")).toBe("example-model-3");
});

it("reads the list the app already loaded, and shows a later change of it", async () => {
  const client = new QueryClient();
  const Name = () => <>{modelAnswer(useModelAnswers(), "example-model-1")?.shown ?? "example-model-1"}</>;
  const host = document.createElement("div"), root = createRoot(host);
  act(() => root.render(<QueryClientProvider client={client}><Name /></QueryClientProvider>));
  expect(host.textContent).toBe("example-model-1");
  await act(async () => { client.setQueryData(queryKeys.health, { status: "ok", modelAnswers: list }); await new Promise(done => setTimeout(done)); });
  expect(host.textContent).toBe("Model 2");
  await act(async () => { client.setQueryData(queryKeys.health, { status: "ok" }); await new Promise(done => setTimeout(done)); });
  expect(host.textContent).toBe("example-model-1");
  act(() => root.unmount());
});
