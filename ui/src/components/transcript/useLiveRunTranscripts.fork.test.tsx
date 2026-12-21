// @vitest-environment jsdom
// Fork-only cases moved out of useLiveRunTranscripts.test.tsx, which stays byte-equal to upstream.
import { act } from "react";
import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import { heartbeatsApi } from "@/api/heartbeats";
import { instanceSettingsApi } from "@/api/instanceSettings";
import {
  setLiveRunTranscriptsAdaptersLoaderForTest,
  useLiveRunTranscripts,
  type RunTranscriptSource,
} from "./useLiveRunTranscripts";

const streamState = { healthy: false, epoch: 0 };
const visibilityState = { visible: true };

vi.mock("@/context/LiveUpdatesProvider", () => ({
  useTranscriptLiveStream: () => ({ healthy: streamState.healthy, epoch: streamState.epoch }),
}));

vi.mock("@/lib/page-visibility", () => ({
  usePageVisibility: () => ({ visible: visibilityState.visible }),
}));

function TranscriptHarness({ runs, enableRealtimeUpdates = false }: { runs: RunTranscriptSource[]; enableRealtimeUpdates?: boolean }) {
  useLiveRunTranscripts({
    runs,
    companyId: "company-1",
    enableRealtimeUpdates,
  });
  return null;
}

describe("useLiveRunTranscripts hidden tab (fork-only)", () => {
  afterEach(() => {
    setLiveRunTranscriptsAdaptersLoaderForTest(null);
    streamState.healthy = false;
    streamState.epoch = 0;
    visibilityState.visible = true;
    vi.restoreAllMocks();
  });

  it("reads the run log at once on a hidden mount, keeps its live subscription, and does not lose catch-up on wake", async () => {
    vi.spyOn(instanceSettingsApi, "getGeneral").mockResolvedValue({
      censorUsernameInLogs: false,
    } as Awaited<ReturnType<typeof instanceSettingsApi.getGeneral>>);

    const calls: Array<{ runId: string; offset: number; limit: number }> = [];
    vi.spyOn(heartbeatsApi, "log").mockImplementation(async (runId, offset = 0, limit = 0) => {
      calls.push({ runId, offset, limit });
      return {
        runId,
        store: "local_file",
        logRef: `${runId}.log`,
        content: offset === 0 ? "initial-bytes\n" : "",
      };
    });

    visibilityState.visible = false;
    streamState.healthy = false;
    streamState.epoch = 0;

    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const container = document.body.appendChild(document.createElement("div"));
    const root = createRoot(container);
    const runs: RunTranscriptSource[] = [
      { id: "run-live", status: "running", adapterType: "codex_local" },
    ];

    const renderHarness = () =>
      act(async () => {
        root.render(
          <QueryClientProvider client={queryClient}>
            <TranscriptHarness runs={runs} enableRealtimeUpdates />
          </QueryClientProvider>,
        );
      });

    await renderHarness();
    await vi.waitFor(() => {
      expect(calls).toHaveLength(1);
    });
    expect(calls[0]).toMatchObject({ runId: "run-live", offset: 0, limit: 256_000 });

    // The live subscription advances while the tab is still hidden: the hook
    // catches up from the bytes it already read instead of deferring or resetting.
    streamState.healthy = true;
    streamState.epoch = 1;
    await renderHarness();
    await vi.waitFor(() => {
      expect(calls.length).toBeGreaterThanOrEqual(2);
    });
    expect(calls.at(-1)).toMatchObject({ runId: "run-live", offset: 14, limit: 256_000 });

    // Becoming visible preserves that catch-up and never restarts from offset zero.
    visibilityState.visible = true;
    await renderHarness();
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(calls.filter((call) => call.offset === 0)).toHaveLength(1);
    expect(calls.slice(1).every((call) => call.offset === 14)).toBe(true);

    await act(async () => {
      root.unmount();
    });
    container.remove();
    queryClient.clear();
  });
});
