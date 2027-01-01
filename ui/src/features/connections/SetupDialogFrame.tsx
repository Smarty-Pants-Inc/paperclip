import { useState, type ReactNode } from "react";
import { DialogHeaderContext, SetupHeader, type StepHeaderProps } from "./ConnectionSetupHeader";

/**
 * For a dialog that grows while setup loads: it hangs from a fixed top edge
 * and not from the middle of the page, so what is above the new content stays
 * in place. On a phone every dialog already does.
 */
export const SETUP_DIALOG_ANCHOR = "md:top-(--sz-setup-dialog-top) md:translate-y-0";

/** For the `DialogContent` around a `SetupDialogFrame`. */
export const SETUP_DIALOG_LAYOUT = `flex max-h-(--sz-85vh) flex-col gap-0 overflow-hidden ${SETUP_DIALOG_ANCHOR}`;

/**
 * What a request card shows in its connection setup dialog. The requested
 * app's name and Cancel are there from the first frame. The setup's code, its
 * options and the app's own form arrive after that, in the body, which scrolls
 * by itself. A step's `StepHeader` fills this same header, so the name and
 * Cancel never move while setup loads.
 */
export function SetupDialogFrame({ app, onCancel, children }: {
  app: NonNullable<StepHeaderProps["appIdentity"]>;
  onCancel: () => void;
  children: ReactNode;
}) {
  const [stepHeader, setStepHeader] = useState<StepHeaderProps | null>(null);
  const requestHeader: StepHeaderProps = { appIdentity: app, step: "key", activeIndex: 0, labels: [], onCancel };
  return (
    <DialogHeaderContext.Provider value={setStepHeader}>
      <SetupHeader keepPlace {...(stepHeader ?? requestHeader)} />
      <div className="-mx-6 -mb-6 min-h-0 overflow-y-auto px-6 pb-6">
        {/* No step is lower than the loading one, so the window only grows. */}
        <div className="min-h-48">{children}</div>
      </div>
    </DialogHeaderContext.Provider>
  );
}
