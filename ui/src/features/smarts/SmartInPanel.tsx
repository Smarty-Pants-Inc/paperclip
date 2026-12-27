import { useEffect, useLayoutEffect, useRef } from "react";
import { usePanel } from "@/context/PanelContext";
import { SmartDocument } from "./SmartDocument";
import { dock, useWholeScreen } from "./whole-screen";

/** A living document in a task's side panel, with one step to the whole screen and back. */
export function SmartInPanel({ id, mobile, onClose, onTitle }: { id: string; mobile: boolean; onClose: () => void; onTitle?: (title: string) => void }) {
  const screen = useWholeScreen();
  const { setPanelHoldsDocument } = usePanel();
  useLayoutEffect(() => {
    if (mobile) return;
    setPanelHoldsDocument(true);
    return () => setPanelHoldsDocument(false);
  }, [mobile, setPanelHoldsDocument]);
  // A phone has no room beside the conversation, and its panel is a sheet that keeps the keyboard to itself.
  const moved = useRef(false);
  useEffect(() => {
    if (!mobile) return dock(id);
    if (moved.current) return;
    moved.current = true;
    onClose();
    screen.open(id);
  }, [id, mobile]);
  if (mobile) return null;
  return <SmartDocument id={id} view={screen.id === id ? "full" : "side"} onView={view => (view === "full" ? screen.open(id) : screen.leave())} onClose={screen.id === id ? screen.leave : onClose} onTitle={onTitle} />;
}
