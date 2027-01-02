export function unitTestsOff(): boolean;
/** The unit test files of the packages, as paths in the repository. */
export function unitTestFiles(): string[];
export function nodeTestArgs(args: string[]): string[];
/** What was asked for on the command line, apart from options and their values. */
export function named(args: string[]): string[];
/** Is this file asked for by name? */
export function isNamed(file: string, args: string[]): boolean;
/** True when a whole package was asked for and the rule has switched off all of its test files. */
export function packageIsAllUnitTests(directory: string, args: string[]): boolean;
/** The two lists from before the rule. They follow the same switch. */
export function offByList(files: string[] | undefined): string[];
