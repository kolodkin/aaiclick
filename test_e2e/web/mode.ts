// Which backend this run targets, read by both playwright.config.ts (which
// processes to start) and the fixtures (whether to log in).

type Mode = "local" | "dist";

/** `"local"` (chdb + SQLite) or `"dist"` (ClickHouse + Postgres) under `env`.
 * The suite runs only these two, so one remote URL without the other is refused. */
export function modeFor(env: NodeJS.ProcessEnv): Mode {
  const remoteCh = !!env.AAICLICK_CH_URL && !env.AAICLICK_CH_URL.startsWith("chdb://");
  const remoteSql = !!env.AAICLICK_SQL_URL && !env.AAICLICK_SQL_URL.startsWith("sqlite");
  if (remoteCh !== remoteSql) {
    const set = remoteCh ? "AAICLICK_CH_URL" : "AAICLICK_SQL_URL";
    throw new Error(
      `e2e: set both AAICLICK_CH_URL and AAICLICK_SQL_URL to remote servers, or neither (only ${set} is)`,
    );
  }
  return remoteCh ? "dist" : "local";
}

export const isLocal = modeFor(process.env) === "local";

/** `AAICLICK_E2E_COVERAGE=1` records SPA and server coverage; build the SPA with it set too (vite.config.ts). */
export const COVERAGE = process.env.AAICLICK_E2E_COVERAGE === "1";
