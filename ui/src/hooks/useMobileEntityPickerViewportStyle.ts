import { useEffect, useState, type CSSProperties } from "react";

export type MobileEntityPickerViewportStyle = CSSProperties & {
  "--mobile-entity-picker-visual-viewport-height"?: string;
};

function readVisualViewportHeight() {
  const height = window.visualViewport?.height;
  return typeof height === "number" && Number.isFinite(height) && height > 0
    ? height
    : null;
}

/** Keeps mobile picker sheets inside the live viewport when a keyboard opens. */
export function useMobileEntityPickerViewportStyle(enabled = true): MobileEntityPickerViewportStyle {
  const [viewportState, setViewportState] = useState(() => ({
    enabled,
    height: enabled && typeof window !== "undefined" ? readVisualViewportHeight() : null,
  }));
  // Closed sheets have no viewport-dependent output. Read on opening, during
  // render, so the first mounted sheet still receives the live keyboard size.
  if (viewportState.enabled !== enabled) {
    setViewportState({ enabled, height: enabled ? readVisualViewportHeight() : null });
  }
  const height = viewportState.height;

  useEffect(() => {
    const viewport = window.visualViewport;
    if (!enabled || !viewport) return;
    const update = () => {
      const next = readVisualViewportHeight();
      if (next !== null) setViewportState(previous => previous.height === next ? previous : { enabled: true, height: next });
    };
    update();
    viewport.addEventListener("resize", update);
    viewport.addEventListener("scroll", update);
    return () => {
      viewport.removeEventListener("resize", update);
      viewport.removeEventListener("scroll", update);
    };
  }, [enabled]);

  return height === null
    ? {}
    : { "--mobile-entity-picker-visual-viewport-height": `${height}px` };
}
