// k6 load generator. All parameters come from env vars set by the runner.
//   TARGET         base URL of the system entrypoint (default http://api:8080)
//   FAMILY         steady | ramp | spike | read_heavy | write_heavy
//   RPS            target arrival rate (requests/s); ramp/spike scale around it
//   PROFILE_S      nominal run length (warmup + before + settle + after); ramp/spike
//                  stages are laid out over it
//   DURATION_S     PROFILE_S plus a safety margin (final hold; the runner stops k6)
//   READ_RATIO     fraction of requests with op=read
//   KEY_SPACE      distinct keys (drives cache hit ratio)
//   SEED           run seed; with the iteration index it fixes every request's op and key
import http from "k6/http";
import { check } from "k6";
import exec from "k6/execution";
import { draws } from "./rng.js";
import { buildScenario } from "./scenario.js";

const TARGET = __ENV.TARGET || "http://api:8080";
const FAMILY = __ENV.FAMILY || "steady";
const RPS = Number(__ENV.RPS || 100);
const PROFILE_S = Number(__ENV.PROFILE_S || 300);
const DURATION_S = Number(__ENV.DURATION_S || PROFILE_S);
const READ_RATIO = Number(__ENV.READ_RATIO || 0.8);
const KEY_SPACE = Number(__ENV.KEY_SPACE || 10000);
const SEED = Number(__ENV.SEED || 1);

export const options = {
  scenarios: { load: buildScenario({ family: FAMILY, rps: RPS, profileS: PROFILE_S, totalS: DURATION_S }) },
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max"],
  discardResponseBodies: true,
  // Re-resolve service names on every new connection. k6's default caches DNS for 5
  // minutes, so after a recreate (new container IP) it kept dialing the old address and
  // the after-window filled with dial timeouts.
  dns: { ttl: "0", select: "first", policy: "preferIPv4" },
};

export default function () {
  // Unique across all VUs in the run, so VUs never replay the same sequence.
  const [uOp, uKey] = draws(SEED, exec.scenario.iterationInTest);
  const op = uOp < READ_RATIO ? "read" : "write";
  const key = Math.floor(uKey * KEY_SPACE);
  const res = http.get(`${TARGET}/work?op=${op}&key=${key}`, { tags: { op } });
  check(res, { ok: (r) => r.status === 200 });
}
