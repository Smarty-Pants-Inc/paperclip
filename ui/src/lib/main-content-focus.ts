export function shouldFocusMainContentAfterNavigation(
  mainElement: HTMLElement | null,
  activeElement: Element | null,
): boolean {
  if (!(mainElement instanceof HTMLElement)) return false;
  if (!(activeElement instanceof HTMLElement)) return true;
  if (!document.contains(activeElement)) return true;
  if (activeElement === document.body || activeElement === document.documentElement) return true;
  return !mainElement.contains(activeElement);
}

export function scheduleMainContentFocus(mainElement: HTMLElement | null): () => void {
  if (!(mainElement instanceof HTMLElement)) return () => {};

  const focusedAtNavigation = document.activeElement;
  const frame = window.requestAnimationFrame(() => {
    const active = document.activeElement;
    // A menu opened or a field focused since then is the person's; taking its focus would close the menu.
    if (active !== focusedAtNavigation && active !== document.body) return;
    if (!shouldFocusMainContentAfterNavigation(mainElement, active)) return;
    mainElement.focus({ preventScroll: true });
  });

  return () => window.cancelAnimationFrame(frame);
}
