## Thinking Path

> - Paperclip runs agents.
> - The server image includes five agent commands.
> - Each command depends on other packages.
> - The image uses a fixed list so that a rebuild cannot select different releases.
> - This change updates that list for review.

## Linked Issues or Issue Description

Refs #3991. The image needs periodic updates without selecting versions at build time.

## What Changed

{{count}} locked packages changed, including additions and removals.

| Program | Old | New |
| --- | --- | --- |
{{table}}

## Verification

The refresh checked the npm release dates, tarball URLs and sums. Build the production image and run the command checks before merge.

## Risks

An updated program can change its behavior or platform support. Revert the manifest and lock together if necessary.

## Model Used

None. The refresh command generated the changes.

## Checklist

- [x] The manifest and lock changed together where needed.
- [x] The release checks passed.
- [ ] The production image and CI checks passed.
- [ ] An independent reviewer approved the update.

## Writers and callers

The refresh command writes the server CLI manifest and lock. The production stage reads them with npm ci. No function changes.
