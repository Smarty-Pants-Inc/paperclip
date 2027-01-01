// The formulas' engine, fetched when a page first shows one.
type Katex = { render(latex: string, el: HTMLElement, options?: object): void };
const formulas = () => import('katex/dist/katex.mjs' as never) as Promise<{ default: Katex }>;

export default {
  render(latex: string, el: HTMLElement, options?: object) {
    formulas().then(k => k.default.render(latex, el, options)).catch(() => (el.textContent = latex));
  },
  // Only for pictures in menus that this page doesn't show.
  renderToString: () => '',
};
