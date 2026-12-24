// Deterministic, per-request randomness for the k6 workload.
// Draws depend only on (run seed, scenario-wide iteration index), never on which VU
// runs the iteration, so every request gets its own (op, key) and a run is reproducible.

// mulberry32 step on a 32-bit state; returns [nextState, uniform in [0, 1)].
function mulberry32(state) {
  state = (state + 0x6d2b79f5) | 0;
  let t = Math.imul(state ^ (state >>> 15), 1 | state);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return [state, ((t ^ (t >>> 14)) >>> 0) / 4294967296];
}

// Mix seed and iteration into one well-spread 32-bit state (splitmix-style finalizer).
function mix(seed, iteration) {
  let h = (seed ^ Math.imul(iteration + 1, 0x9e3779b1)) | 0;
  h = Math.imul(h ^ (h >>> 16), 0x85ebca6b);
  h = Math.imul(h ^ (h >>> 13), 0xc2b2ae35);
  return (h ^ (h >>> 16)) | 0;
}

// Returns n uniforms in [0, 1) for request number `iteration` of a run seeded `seed`.
export function draws(seed, iteration, n = 2) {
  let state = mix(seed | 0, iteration | 0);
  const out = [];
  for (let i = 0; i < n; i++) {
    let u;
    [state, u] = mulberry32(state);
    out.push(u);
  }
  return out;
}
