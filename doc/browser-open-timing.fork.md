# Check a chat or task open in this browser

Open the chat or task directly, or reload it. Leave it in front until the page is quiet. Settings → Profile then lists the latest 20 opens under "Open times on this browser", with a median for each kind of open and a Clear button. To see every kept open, run this in the browser console on the same site:

```js
console.table(await window.chatOpen.read())
```

To copy the numbers in Chromium DevTools, run `copy(JSON.stringify(await window.chatOpen.read()))`. Copying is manual. To clear this browser's history, run `await window.chatOpen.clear()`. An open still in progress can finish after you clear.

## Reading the results

Each row is one document open. In-app navigation and Back/Forward restores do not start another measurement. A task link that the app rewrites to the task's own address (a missing or wrong company prefix, or a UUID replaced by the identifier) stays the same open; moving to another page or task is a departure. `direct` means a new navigation, not necessarily an empty browser cache. `reload` is a refresh. `page` is `chat` or `task`; `build` is the loaded page's source commit, or `null` if unknown.

- `newestMs`: milliseconds from navigation start to the first frame with part of the latest saved message body in view. The check clips the body to the scroller, pinned header, dock and viewport, then verifies the body is under the point tested. A long reply need not fit in full. An older message is not a substitute. A jump to an old message, an empty task, or a Classic view that has not rendered its last virtual row can give `-1` (not seen).
- `editableMs`: milliseconds to the first frame with a visible, enabled, writable text area or rich editor in the composer. An input inside a question card does not count. `-1` means no usable composer was seen.
- `longTaskCount`, `longTaskMs`, `longestTaskMs`: count, sum and maximum duration of browser-reported long tasks. These are not all main-thread work. Zero means none; `-1` means unsupported or interrupted.
- `outcome`: use **only `complete` rows** to compare long tasks. Measurement ends after two seconds without a resource response or long task following readiness. On a page missing a milestone, content paint starts the quiet window instead. A later milestone extends the window.

`hidden`, `navigated-away`, `reload-before-quiet` and `timeout` (30 seconds) retain only milestones already reached. Browsers do not always announce a reload to the outgoing page. Then the interruption appears as a departure. `missing` means a slot was reserved but the measurement is still running or its final write did not finish. A tab closed before a frame can be measured or a browser that denies storage can leave no sample.

## What stays here

The timing store holds at most 64 numeric samples in IndexedDB for this browser profile and site, shared across tabs and sign-ins. It stores no message text, names, page addresses, task or user identifiers, or wall-clock times. The recorder does not log or send the samples. Clearing timing history does not affect chat messages or the app's separate page cache.
