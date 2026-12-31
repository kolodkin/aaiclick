// Live updates over `GET /api/v0/events` (server-sent events).
//
// The stream carries one event kind, `changed`, with no payload: on every
// frame — and on every (re)connect, to catch up on anything missed — the
// whole React Query cache is invalidated and REST supplies fresh state.
// `EventSource` cannot send the bearer header, so the stream is read
// through `fetch` via the same auth chokepoint as every other request.
//
// While the stream is down, `isLiveConnected()` returns false and the
// QueryClient's default `refetchInterval` (see main.tsx) falls back to 2 s
// polling, so a proxy that buffers SSE degrades to the pre-SSE behaviour
// rather than a frozen UI.
import { useEffect } from "react";
import { useQueryClient, type QueryClient } from "@tanstack/react-query";
import { openStream } from "./client";

const RECONNECT_MIN_MS = 1000;
const RECONNECT_MAX_MS = 30000;

/** How often queries poll while the stream is down (main.tsx's `refetchInterval`). */
export const POLL_FALLBACK_MS = 2000;

// The query keys a jobs/tasks/groups commit can change. Listed rather than
// invalidating everything, because two keys deliberately opt out of the
// stream: ["task-logs"] is written outside the SQL commit (so it polls while a
// task runs) and ["registered-jobs"] changes only through its own mutations.
// An untargeted invalidateQueries() refetches both on every signal — up to
// twice a second on a busy job, which is more traffic than the polling this
// replaces.
const LIVE_KEYS = [["jobs"], ["job"], ["job-graph"], ["job-timings"], ["task"]];

function invalidateLive(qc: QueryClient): void {
  for (const queryKey of LIVE_KEYS) {
    // React Query folds an invalidation into a first load still in flight,
    // whose answer may predate the change: refetch once that load settles.
    for (const query of qc.getQueryCache().findAll({ queryKey, fetchStatus: "fetching" })) {
      if (query.state.data !== undefined) continue;
      const refetch = () => void qc.invalidateQueries({ queryKey: query.queryKey, exact: true });
      void query.promise?.then(refetch, () => {});
    }
    void qc.invalidateQueries({ queryKey });
  }
}

// How a query is kept current — what the freshness badge reports.
export type RefreshMode = "stream" | "poll" | "manual";

// The keys that opt out of the stream, and what drives them instead. Every
// other answer comes from LIVE_KEYS above rather than being restated, so a key
// dropped from the stream cannot leave a badge still claiming "live".
const OPT_OUT_MODES: Record<string, RefreshMode> = {
  "task-logs": "poll",
  "registered-jobs": "manual",
};

export function refreshMode(key: string): RefreshMode {
  return LIVE_KEYS.some(([live]) => live === key) ? "stream" : (OPT_OUT_MODES[key] ?? "manual");
}

let connected = false;
const liveListeners = new Set<() => void>();

function notifyLive(): void {
  for (const listener of liveListeners) listener();
}

export function isLiveConnected(): boolean {
  return connected;
}

// useSyncExternalStore store contract: `connected` is a plain module variable
// (main.tsx reads it from a non-React refetchInterval closure), so React needs
// a subscription to learn when it flips.
export function subscribeLive(onChange: () => void): () => void {
  liveListeners.add(onChange);
  return () => liveListeners.delete(onChange);
}

// Split the decoded byte stream into SSE frames (blank-line delimited) and
// call `onEvent` with each frame's `event:` name. Comments (`: keepalive`)
// have no event field and are dropped.
async function readFrames(body: ReadableStream<Uint8Array>, onEvent: (name: string) => void): Promise<void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  for (;;) {
    const { value, done } = await reader.read();
    if (done) return;
    buffer += decoder.decode(value, { stream: true });
    let end = buffer.indexOf("\n\n");
    while (end !== -1) {
      const frame = buffer.slice(0, end);
      buffer = buffer.slice(end + 2);
      for (const line of frame.split("\n")) {
        if (line.startsWith("event:")) onEvent(line.slice(6).trim());
      }
      end = buffer.indexOf("\n\n");
    }
  }
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener("abort", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

// Mount once, after auth resolves. Keeps one stream open for the lifetime of
// the app and reconnects with capped exponential backoff.
export function useLiveUpdates(): void {
  const qc = useQueryClient();
  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;

    const setConnected = (value: boolean) => {
      if (connected === value) return;
      connected = value;
      notifyLive();
      // Refetch now: on connect to catch up, on disconnect so the fallback
      // interval gets re-evaluated when that fetch settles.
      invalidateLive(qc);
    };

    const run = async () => {
      let backoff = RECONNECT_MIN_MS;
      while (!signal.aborted) {
        try {
          const res = await openStream("/events", signal);
          // A 401 that survived the silent refresh already sent the app back
          // to the login screen; do not hammer the endpoint from there.
          if (res.status === 401) return;
          if (!res.ok || !res.body) throw new Error(`events stream: ${res.status}`);
          setConnected(true);
          backoff = RECONNECT_MIN_MS;
          await readFrames(res.body, (name) => {
            if (name === "changed") invalidateLive(qc);
          });
        } catch {
          // Network error or abort — fall through to the reconnect wait.
        }
        // Abort check first: a superseded loop (effect re-run, StrictMode's
        // dev double-mount) must not write the shared flag on its way out.
        // Its late `false` would otherwise land after the replacement loop's
        // `true` and strand the UI on polling with a live stream open. The
        // cleanup below still records the disconnect for the teardown case.
        if (signal.aborted) return;
        setConnected(false);
        await sleep(backoff, signal);
        backoff = Math.min(backoff * 2, RECONNECT_MAX_MS);
      }
    };
    void run();

    return () => {
      controller.abort();
      // Record the disconnect without invalidating: this runs as the tree is
      // torn down (logout swaps in the login screen), where a refetch round
      // would fire with a token that is already gone.
      connected = false;
      notifyLive();
    };
  }, [qc]);
}

// Null component so App can mount the stream declaratively, inside the
// QueryClientProvider and only once the user is authenticated.
export function LiveUpdates(): null {
  useLiveUpdates();
  return null;
}
