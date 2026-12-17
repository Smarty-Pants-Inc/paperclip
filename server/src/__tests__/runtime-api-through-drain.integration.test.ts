import express from "express";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createPaperclipHttpServer } from "../http/server.js";
import { resolveLocalRuntimeApiUrl, runtimeApiInternals } from "../runtime-api.js";
import { closeHttpListenerForShutdown } from "../shutdown.js";
import { executeRunnerApi, type RunnerApiIo } from "../services/native-runtime/runner-api-client.js";
import { setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";

const context = { companyId: "company-a", issueId: "issue-a", issueIdentifier: "API-1", runId: "run-a", workMode: "standard" };
const io = (apiUrl: string, runId = context.runId): RunnerApiIo => ({
  apiUrl, token: "run-token",
  readFile: async () => { throw new Error("no files in this test"); },
  saveResponse: async () => { throw new Error("no saved responses in this test"); },
});
const log = { info: vi.fn(), warn: vi.fn(), error: vi.fn() };

// A draining controller still owns its live runs until each one finishes or is handed off, and every server call of
// those runs goes to this process's own runtime API: the URL the run's tool authority and its Runner's tunnel took
// when the run started (resolveLocalRuntimeApiUrl). At the shutdown signal only NEW work stops. A live run's calls
// keep being served until the run drain ends; only then does the listener close.
describe("the local runtime API through a controller's drain", () => {
  afterEach(() => { runtimeApiInternals.resetForTests(); setNativeExecutionActive("run-a", false); });

  it("serves a live run's server reads after the shutdown signal, refuses new requests, and closes after the run drain", async () => {
    const app = express();
    app.get("/api/companies/:companyId/projects", (_req, res) => { res.json([{ id: "project-a" }]); });
    const server = createPaperclipHttpServer(app, { apiUrl: "http://127.0.0.1" });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    try {
      // What a run's tool authority and its Runner's tunnel take when the run starts.
      const apiUrl = resolveLocalRuntimeApiUrl();
      // run-a executes in this process; run-b is another controller's run.
      setNativeExecutionActive("run-a", true);
      const readAs = (runId: string) => executeRunnerApi({ operationId: "GET /api/companies/{companyId}/projects" },
        { ...context, runId }, io(apiUrl));
      const read = () => readAs("run-a");
      expect(await read()).toMatchObject({ ok: true, status: 200 });

      // The signal (index.ts performShutdown, first step): run admission closes, and so do new requests.
      const closeRunAdmission = vi.fn();
      await closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log, closeRunAdmission,
        servesLiveRunsUntilRunDrain: true });
      expect(closeRunAdmission).toHaveBeenCalledOnce();

      // The live run still reads, at the same address its Runner's tunnel uses.
      const during = await read() as { error?: string; data?: unknown };
      expect(during.error).toBeUndefined();
      expect(during).toMatchObject({ ok: true, status: 200 });
      expect(JSON.stringify(during.data)).toContain("project-a");
      expect(resolveLocalRuntimeApiUrl()).toBe(apiUrl);
      // Anything that is not a call of a run live in this process is new work, and is refused: a request with no run,
      // and a call of a run this process does not execute.
      const fresh = await fetch(`${apiUrl}/api/companies/company-a/projects`);
      expect(fresh.status).toBe(503);
      expect(fresh.headers.get("connection")).toBe("close");
      expect(await readAs("run-b")).toMatchObject({ ok: false, status: 503 });

      // The run ended, and with it the run drain: its calls are refused now, and no call of it is left in flight, so
      // the final close (index.ts finalizeServerShutdown) cuts nothing.
      setNativeExecutionActive("run-a", false);
      expect(await read()).toMatchObject({ ok: false, status: 503 });
      expect(await closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log })).toBe("closed");
      expect(await read()).toMatchObject({ ok: false, error: "api_transport_failure" });
      expect(() => resolveLocalRuntimeApiUrl()).toThrow("local_runtime_api_listener_unavailable");
    } finally {
      if (server.listening) await new Promise<void>(resolve => server.close(() => resolve()));
    }
  }, 30_000);
});
