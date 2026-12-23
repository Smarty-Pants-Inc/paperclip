/**
 * Moves the 1Password provider's token out of the environment as soon as this module is imported, so that no process
 * started while the server is still loading inherits it.
 *
 * Two kinds of module import it:
 * - each module that starts a process while it loads (`getconf`, `git describe`). This is what the guarantee rests on:
 *   a module always runs after what it imports, also in the server's runtime bundle, where the order of unrelated
 *   imports changes. A new module of that kind must import it too.
 * - the server's entry point and each maintenance program, as their first import, so that it always runs.
 */
import { takeOnePasswordProviderToken } from "./onepassword-token.js";

takeOnePasswordProviderToken();
