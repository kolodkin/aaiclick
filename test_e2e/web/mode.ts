// Which backend this run targets, read by both playwright.config.ts (which
// processes to start) and the fixtures (whether to log in). Mirrors
// `aaiclick.backend.is_local()` for the two modes CI runs.
export const isLocal = !(process.env.AAICLICK_SQL_URL?.startsWith("postgres") ?? false);
