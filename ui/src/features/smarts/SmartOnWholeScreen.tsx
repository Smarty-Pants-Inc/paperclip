import { createPortal } from "react-dom";
import { SmartDocument } from "./SmartDocument";
import { useSmartsEnabled } from "@/hooks/useSmartsEnabled";
import { useIsDocked, useWholeScreen } from "./whole-screen";

/** Shows the document that the address names, unless a side panel has it already. Mounted once, in the app's frame. */
export function SmartOnWholeScreen() {
  const screen = useWholeScreen();
  const docked = useIsDocked(screen.id);
  const { enabled } = useSmartsEnabled();
  if (!enabled || !screen.id || docked) return null;
  return createPortal(<SmartDocument key={screen.id} id={screen.id} view="full" onView={screen.leave} onClose={screen.leave} />, document.body);
}
