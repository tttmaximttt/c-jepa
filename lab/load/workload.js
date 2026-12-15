// k6 load generator. All parameters come from env vars set by the runner.
//   TARGET         base URL of the system entrypoint (default http://api:8080)
//   FAMILY         steady | ramp | spike | read_heavy | write_heavy
//   RPS            target arrival rate (requests/s); ramp/spike scale around it
//   DURATION_S     total duration (warmup + before + settle + after)
//   READ_RATIO     fraction of requests with op=read
//   KEY_SPACE      distinct keys (drives cache hit ratio)
//   SEED           run seed; with the iteration index it fixes every request's op and key
import http from "k6/http";
import { check } from "k6";
import exec from "k6/execution";
import { draws } from "./rng.js";

const TARGET = __ENV.TARGET || "http://api:8080";
const FAMILY = __ENV.FAMILY || "steady";
const RPS = Number(__ENV.RPS || 100);
const DURATION_S = Number(__ENV.DURATION_S || 300);
const READ_RATIO = Number(__ENV.READ_RATIO || 0.8);
const KEY_SPACE = Number(__ENV.KEY_SPACE || 10000);
const SEED = Number(__ENV.SEED || 1);

function scenario() {
  const base = {
    executor: "constant-arrival-rate",
    rate: RPS,
    timeUnit: "1s",
    duration: `${DURATION_S}s`,
    preAllocatedVUs: Math.max(10, Math.ceil(RPS / 10)),
    maxVUs: Math.max(50, RPS * 2),
  };
  if (FAMILY === "ramp" || FAMILY === "spike") {
    // Same mean-ish load, but non-stationary. Use sparingly: harder to measure.
    const peak = FAMILY === "spike" ? RPS * 3 : RPS * 1.5;
    const q = Math.floor(DURATION_S / 4);
    return {
      executor: "ramping-arrival-rate",
      startRate: Math.floor(RPS / 2),
      timeUnit: "1s",
      preAllocatedVUs: base.preAllocatedVUs,
      maxVUs: Math.max(50, peak * 2),
      stages: [
        { target: RPS, duration: `${q}s` },
        { target: peak, duration: `${q}s` },
        { target: RPS, duration: `${q}s` },
        { target: RPS, duration: `${DURATION_S - 3 * q}s` },
      ],
    };
  }
  return base;
}

export const options = {
  scenarios: { load: scenario() },
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max"],
  discardResponseBodies: true,
};

export default function () {
  // Unique across all VUs in the run, so VUs never replay the same sequence.
  const [uOp, uKey] = draws(SEED, exec.scenario.iterationInTest);
  const op = uOp < READ_RATIO ? "read" : "write";
  const key = Math.floor(uKey * KEY_SPACE);
  const res = http.get(`${TARGET}/work?op=${op}&key=${key}`, { tags: { op } });
  check(res, { ok: (r) => r.status === 200 });
}
