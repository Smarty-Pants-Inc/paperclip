// What the kit asks of a product, and the words both use. The kit itself knows no product.
import type { Browser } from '@e2e-dev/web';
import type { TestFixtures } from 'e2e';

export type App = TestFixtures['app'];
export type Screen = TestFixtures['screen'];
export type { Browser };
export type Locator = ReturnType<Screen['getByRole']>;

// One flow, as its file names it.
export interface Flow<X> {
  name: string;
  // the files of the app this flow would notice a fault in
  covers: string[];
  // who does it, and what each of them does: somebody who may not do it has steps of their own
  roles: Record<string, (x: X) => Promise<void>>;
  // the window sizes it runs in; all of them when left out
  sizes?: string[];
  // true when it changes nothing: such a flow can warm a server up before the time is taken
  warms?: boolean;
  // what its world needs besides the usual, made before the flow runs; what it returns stands in x.extra
  prepare?: (make: any) => Promise<object>;
}

// One flow for one role in one window size: what is run, counted and timed. It has a person, a world and a browser of its own, so
// nothing that another flow did can reach it. Its three letters name its person and its company: they come from its own name, so
// that they are the same in every run, whatever else runs.
export interface Unit { id: string; flow: string; role: string; size: string; person: string; letters: string }
// What one machine runs. `seconds` is the time it needs for its flows side by side, `work` all of them one after the other.
export interface Share { units: Unit[]; seconds: number; work: number }

// Seconds measured by earlier runs: to open the page, and for each flow after that.
export interface Times { open: number; flows: Record<string, number> }

// What the product has made: `worlds` by the unit's id, `people` with their sign-in, `shared` what it wants to keep for the next call.
export interface Made<World = any> { base: string; people: Record<string, { name: string; value: string }[]>; worlds: Record<string, World>; shared?: any }

// How to tell that a page is at rest, in the product's own markup.
// `bare` is a pattern for the addresses of pages that stand alone, without a main part and a menu.
export interface Rest { main: string; loading: string; placeholders: string; menu: string; window: string; closeNote: string; bare: string }

export interface Running { stop(): Promise<void> }

export interface Product<World = any, X = any> {
  root: string;
  base: string;
  sizes: Record<string, { width: number; height: number }>;
  rest: Rest;
  // start a server on a state folder; `fresh` when the state is still being made
  start(state: string, how: { fresh?: boolean; log: string }): Promise<Running>;
  // make the people and worlds of these units on the running server. The first call has no units: it makes what all machines share.
  // `before` is what an earlier call returned
  make(state: string, units: Unit[], flows: Map<string, Flow<X>>, before?: Made<World>): Promise<Made<World>>;
  // runs in the page after it was sent to `path`: '' as soon as it shows this world, or after 10 seconds what is wrong
  arrived(world: World, path: string): [(arg: any) => Promise<string>, any];
  // the page's other look (dark beside light), if it has one: runs in the page and changes over at once, without a fade; called
  // again, it changes back. Every state is photographed in both.
  other?: () => Promise<null>;
  // what is different on each picture though nobody changed anything (a time, an id), and the words that stand there instead while
  // the picture is taken
  moving: [pattern: string, instead: string][];
  // a selector for what goes away by itself after seconds (a note on the screen): whether a picture still shows it would be chance
  passing: string;
  // what a flow gets besides the kit's own things
  stage(made: Made<World>, world: World, kit: Stage): X;
}

// What the kit gives to every flow.
export interface Stage {
  app: App; screen: Screen; browser: Browser; role: string; size: string; person: string;
  // `nobody`: as somebody who isn't signed in
  go(path: string, as?: 'nobody'): Promise<void>;
  // one thing the person does, the check of what they then see, and a picture once the page is at rest. `chance` is a selector for the
  // parts that other flows, or the order in which the server gets things done, decide: the picture leaves them out
  step(what: string, does: () => Promise<unknown>, chance?: string): Promise<void>;
}
