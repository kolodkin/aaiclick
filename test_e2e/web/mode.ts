// Which backend this run targets, read by both playwright.config.ts (which
// processes to start) and the fixtures (whether to log in).
import { execFileSync } from "node:child_process";

/** `aaiclick.backend.is_local()` under `env`, asked of the server's own code so
 * the suite and the server never disagree (a remote ClickHouse with SQLite is
 * not local). */
export function isLocalFor(env: NodeJS.ProcessEnv): boolean {
  const check = "from aaiclick.backend import is_local; print(int(is_local()))";
  return execFileSync("uv", ["run", "--frozen", "python", "-c", check], { env, encoding: "utf8" }).trim() === "1";
}

// Asked once, in the runner: test workers inherit the answer through the env.
process.env.AAICLICK_E2E_LOCAL ??= isLocalFor(process.env) ? "1" : "0";
export const isLocal = process.env.AAICLICK_E2E_LOCAL === "1";
