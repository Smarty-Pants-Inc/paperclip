// MADE UP: no real character pack. It stands where ui/src/lib/character-pack.ts stands, only in the pages that the flow
// ../character-pack-pages.fork.journey.ts builds. Its live face is an empty canvas, and its control is a box.
export const runtime = {
  createCharacter(host) {
    const canvas = document.createElement("canvas");
    canvas.dataset.madeUpFace = "";
    host.appendChild(canvas);
    return { setDefinition() {}, setAnimation() {}, destroy() { canvas.remove(); } };
  },
};
export const library = { characterDefinition: (appearance) => appearance, animationId: (state) => state };
export function mountLook(host, options) {
  let box;
  const show = ({ appearance }) => {
    if (appearance.characterVersion === "cap-v1") { box?.remove(); box = undefined; return; }
    if (box) return;
    box = document.createElement("section");
    box.setAttribute("aria-label", "Look");
    box.style.height = "320px";
    box.textContent = "Made-up look control";
    host.appendChild(box);
  };
  show(options);
  return { update: show, destroy() { box?.remove(); } };
}
