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
  // Read on opening, during render, so the first mounted sheet receives the
  // live keyboard size. Keep that size through the dialog's closing animation.
  if (viewportState.enabled !== enabled) {
    setViewportState({ enabled, height: enabled ? readVisualViewportHeight() : viewportState.height });
  }
  const height = viewportState.height;

  useEffect(() => {
    const viewport = window.visualViewport;
    if (!viewport) return;
    const update = () => {
      const next = readVisualViewportHeight();
      if (next !== null) setViewportState(previous => previous.height === next ? previous : { ...previous, height: next });
    };
    // Avoid the initial closed-sheet read, but retain live resize handling
    // through exit animations, just as for the original always-enabled hook.
    if (enabled) update();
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
