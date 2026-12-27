// Shiki's own JavaScript engine in place of its WebAssembly one, which our
// app's Content-Security-Policy does not allow. `forgiving`: a pattern that
// JavaScript cannot express is left out, and the rest of the language is coloured.
import { createJavaScriptRegexEngine } from '@shikijs/engine-javascript';

export const createOnigurumaEngine = () => createJavaScriptRegexEngine({ forgiving: true });
export const loadWasm = async () => {};
export default {};
