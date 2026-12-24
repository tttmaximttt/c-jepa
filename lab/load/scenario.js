// k6 scenario for a workload family. Pure function so it can be tested with node.
//
// profileS: nominal length of the run (warmup + before + settle + after). Ramp and spike
//           stages are laid out over this length, so their peaks happen on schedule.
// totalS:   profileS plus a safety margin. The margin is only a final hold at the
//           nominal rate; the runner stops k6 explicitly at the end of the after window.
export function buildScenario({ family, rps, profileS, totalS }) {
  const preAllocatedVUs = Math.max(10, Math.ceil(rps / 10));
  if (family === "ramp" || family === "spike") {
    const peak = family === "spike" ? rps * 3 : rps * 1.5;
    const q = Math.floor(profileS / 4);
    const stages = [
      { target: rps, duration: `${q}s` },
      { target: peak, duration: `${q}s` },
      { target: rps, duration: `${q}s` },
      { target: rps, duration: `${profileS - 3 * q}s` },
    ];
    const hold = totalS - profileS;
    if (hold > 0) stages.push({ target: rps, duration: `${hold}s` });
    return {
      executor: "ramping-arrival-rate",
      startRate: Math.floor(rps / 2),
      timeUnit: "1s",
      preAllocatedVUs,
      maxVUs: Math.max(50, Math.ceil(peak * 2)),
      stages,
    };
  }
  return {
    executor: "constant-arrival-rate",
    rate: rps,
    timeUnit: "1s",
    duration: `${totalS}s`,
    preAllocatedVUs,
    maxVUs: Math.max(50, rps * 2),
  };
}

// Target arrival rate at time t (seconds) for a ramping scenario: linear within stages.
export function rateAt(scenario, t) {
  let rate = scenario.startRate;
  let start = 0;
  for (const st of scenario.stages) {
    const d = parseInt(st.duration, 10);
    if (t <= start + d) return rate + ((st.target - rate) * (t - start)) / d;
    rate = st.target;
    start += d;
  }
  return rate;
}
