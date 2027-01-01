// Lit looks for this hook when it loads, so it is set before anything imports Lit.
type Hook = (template: { createElement(html: unknown, options?: unknown): HTMLTemplateElement }, part: unknown) => void;
const scope = globalThis as { litHtmlPolyfillSupport?: Hook; smartsLitTemplate?: Parameters<Hook>[0] };
const before = scope.litHtmlPolyfillSupport;
scope.litHtmlPolyfillSupport = (template, part) => {
  before?.(template, part);
  scope.smartsLitTemplate = template;
};
export {};
