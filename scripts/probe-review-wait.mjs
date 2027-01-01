#!/usr/bin/env node
// Prints the median of the review waits given as arguments, in minutes.
//
// usage: node scripts/probe-review-wait.mjs 28 39 50
const waits = process.argv.slice(2).map(Number);
if (waits.length === 0 || waits.some(Number.isNaN)) {
  console.error("give at least one wait, in minutes");
  process.exit(1);
}
const middle = Math.floor(waits.length / 2);
console.log(waits.length % 2 ? waits[middle] : (waits[middle - 1] + waits[middle]) / 2);
