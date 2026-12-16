import { test } from "node:test";
import assert from "node:assert/strict";
import { buildScenario, rateAt } from "./scenario.js";

// POC timings: warmup 60 + before 120 + settle 60 + after 120 = 360 s, margin 1800 s.
const profileS = 360;
const totalS = 360 + 1800;

for (const [family, factor] of [["ramp", 1.5], ["spike", 3]]) {
  test(`${family} reaches its peak within the nominal profile`, () => {
    const sc = buildScenario({ family, rps: 100, profileS, totalS });
    assert.equal(rateAt(sc, 180), 100 * factor); // peak at the end of stage 2 (2 x 90 s)
    assert.ok(rateAt(sc, 180) > rateAt(sc, 90));
    assert.equal(rateAt(sc, 270), 100); // back to nominal before the after window ends
    const stageSum = sc.stages.reduce((a, s) => a + parseInt(s.duration, 10), 0);
    assert.equal(stageSum, totalS);
    const last = sc.stages[sc.stages.length - 1];
    assert.equal(parseInt(last.duration, 10), 1800); // margin is only a final hold
    assert.equal(last.target, 100);
  });
}

test("steady runs at a constant rate for the whole duration", () => {
  const sc = buildScenario({ family: "steady", rps: 150, profileS, totalS });
  assert.equal(sc.executor, "constant-arrival-rate");
  assert.equal(sc.rate, 150);
  assert.equal(sc.duration, `${totalS}s`);
});
