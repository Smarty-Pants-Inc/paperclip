// @vitest-environment jsdom
// Fork guards for native Pi hiring on the Runtime tab (fork 57a812b9, df2fec67).
// Upstream's hire flow finishes a Pi card draft here, so the level must stay an explicit choice.
import { createRoot } from "react-dom/client";
import { act } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { beforeAll, describe, expect, it } from "vitest";
import { TooltipProvider } from "@/components/ui/tooltip";
import { CodexLocalConfigFields } from "./config-fields";

beforeAll(() => { Object.assign(globalThis, { IS_REACT_ACT_ENVIRONMENT: true }); });

async function renderRunner(config: Record<string, unknown>, inspect: (container: HTMLElement) => void | Promise<void>,
  changes: Record<string, unknown> = {}) {
  const container = document.createElement("div");
  document.body.appendChild(container);
  const root = createRoot(container);
  await act(async () => root.render(
    <QueryClientProvider client={new QueryClient()}>
      <TooltipProvider>
        <CodexLocalConfigFields mode="edit" isCreate={false} adapterType="paperclip_runner" values={null} set={null}
          config={config} eff={(_group, _field, original) => original}
          mark={(_group, field, value) => { changes[field] = value; }} models={[]} hideInstructionsFile />
      </TooltipProvider>
    </QueryClientProvider>,
  ));
  try { await inspect(container); } finally {
    await act(async () => root.unmount());
    container.remove();
  }
}

const levelSelect = (container: HTMLElement) =>
  container.querySelector('[aria-label="Pi thinking level"]') as HTMLSelectElement;

describe("native Pi thinking level (fork)", () => {
  it.each([{}, { piRpcThinkingLevel: "" }, { piRpcThinkingLevel: "auto" }, { modelReasoningEffort: "auto" }])(
    "requires an explicit level instead of showing Medium for %j", async extra => {
      await renderRunner({ provider: "pi_rpc", ...extra }, container => {
        const select = levelSelect(container);
        expect(select.value).toBe("");
        expect(select.required).toBe(true);
        const placeholder = select.querySelector('option[value=""]') as HTMLOptionElement;
        expect(placeholder.textContent).toBe("Select level (required)");
        expect(placeholder.disabled).toBe(true);
        expect(container.innerHTML).not.toContain("Unsupported saved thinking level");
        expect(Array.from(select.options).filter(option => !option.disabled).map(option => option.value))
          .toEqual(["off", "minimal", "low", "medium", "high", "xhigh", "max"]);
      });
    });

  it.each(["off", "minimal", "medium", "xhigh", "max"])("shows the saved level %s", async level => {
    await renderRunner({ provider: "pi_rpc", piRpcThinkingLevel: level }, container => {
      expect(levelSelect(container).value).toBe(level);
      expect(container.innerHTML).not.toContain("Select level (required)");
    });
  });

  it("reads a saved effort alias and maps none to off", async () => {
    await renderRunner({ provider: "pi_rpc", modelReasoningEffort: "high" }, container => {
      expect(levelSelect(container).value).toBe("high");
    });
    await renderRunner({ provider: "pi_rpc", effort: "none" }, container => {
      expect(levelSelect(container).value).toBe("off");
    });
  });

  it("saves the chosen level as piRpcThinkingLevel", async () => {
    const changes: Record<string, unknown> = {};
    await renderRunner({ provider: "pi_rpc" }, async container => {
      const select = levelSelect(container);
      await act(async () => {
        select.value = "low";
        select.dispatchEvent(new Event("change", { bubbles: true }));
      });
    }, changes);
    expect(changes).toEqual({ piRpcThinkingLevel: "low" });
  });

  it("keeps the ACPX Pi default unchanged", async () => {
    await renderRunner({ provider: "acpx", acpxAgent: "pi" }, container => {
      const select = levelSelect(container);
      expect(select.value).toBe("low");
      expect(select.required).toBe(false);
      expect(container.innerHTML).not.toContain("Select level (required)");
    });
  });
});
