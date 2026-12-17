// Run: node --test lab/load/   (also run from pytest when node is installed)
import { test } from "node:test";
import assert from "node:assert/strict";
import { draws } from "./rng.js";

test("reproducible for the same seed and iteration", () => {
  assert.deepEqual(draws(42, 7), draws(42, 7));
});

test("different iterations and seeds give different draws", () => {
  assert.notDeepEqual(draws(42, 0), draws(42, 1));
  assert.notDeepEqual(draws(42, 0), draws(43, 0));
});

test("keys are diverse and roughly uniform across iterations", () => {
  const keySpace = 1000;
  const n = 100000;
  const counts = new Array(keySpace).fill(0);
  const firstKeys = new Set();
  let reads = 0;
  for (let i = 0; i < n; i++) {
    const [uOp, uKey] = draws(1, i);
    const k = Math.floor(uKey * keySpace);
    counts[k]++;
    if (i < 50) firstKeys.add(k); // the first request of 50 VUs no longer collide
    if (uOp < 0.8) reads++;
  }
  assert.ok(firstKeys.size >= 45, `only ${firstKeys.size} distinct keys in first 50 requests`);
  assert.ok(Math.min(...counts) > 50 && Math.max(...counts) < 160, "key distribution far from uniform");
  assert.ok(Math.abs(reads / n - 0.8) < 0.01, "read ratio off");
});
