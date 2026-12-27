// `@blocksuite/affine-components` re-exports React versions of its file icons
// (`src/icons/file-icons-rc.ts`, via `@blocksuite/icons/rc`) for AFFiNE's React
// app. The wall renders the editor's own Lit components only and ships no
// React, so `react/jsx-runtime` resolves here. If anything ever calls it, it
// fails loudly instead of rendering nothing.
function noReact(): never {
  throw new Error('React components are not part of the wall (react/jsx-runtime is stubbed)');
}

export const jsx = noReact;
export const jsxs = noReact;
export const Fragment = Symbol.for('react.fragment');
