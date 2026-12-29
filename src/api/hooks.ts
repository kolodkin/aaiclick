import { useEffect } from "react";
import { keepPreviousData, useMutation, useQuery, useQueryClient, type QueryKey } from "@tanstack/react-query";
import type { QueryRows } from "@qv/core";
import { deleteJSON, fetchJSON, postJSON, putJSON } from "./client";
import { isTaskStarted, isTerminalTask } from "../lib/status";
import { jobOfScope } from "../lib/viewer";
import type {
  ApiTokenCreated,
  ApiTokenView,
  AuditEntryView,
  ChangePasswordRequest,
  CreateApiTokenRequest,
  CreateUserRequest,
  Dashboard,
  DashboardResults,
  DashboardSummary,
  Deleted,
  InviteUserRequest,
  InviteView,
  JobDetail,
  JobGraphView,
  JobTimingsView,
  JobView,
  MfaSetupView,
  ObjectDetail,
  ObjectQueryRequest,
  ObjectView,
  Page,
  PasswordResetLinkView,
  RegisteredJobView,
  RegisterJobRequest,
  Role,
  RunJobRequest,
  SandboxConfigView,
  SandboxFileDetailView,
  SandboxFileView,
  SubmitSandboxRequest,
  TaskDetail,
  TaskLogs,
  UserView,
} from "./types";

// A mutation that refreshes one query key on success — the pattern behind
// every write in this file.
function useInvalidating<V, R>(queryKey: QueryKey, run: (value: V) => Promise<R>) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: run,
    onSuccess: () => qc.invalidateQueries({ queryKey }),
  });
}

export function useJobs() {
  return useQuery({
    queryKey: ["jobs"],
    queryFn: () => fetchJSON<Page<JobView>>("/jobs"),
  });
}

export function useJob(ref: string) {
  const qc = useQueryClient();
  return useQuery({
    queryKey: ["job", ref],
    queryFn: async () => {
      const job = await fetchJSON<JobDetail>(`/jobs/${encodeURIComponent(ref)}`);
      // A name resolves to the latest run, and its page links by id: seed the id's entry so those links show
      // the page at once. Only when empty, so a slow by-name answer never replaces newer by-id data.
      if (job.id !== ref && !qc.getQueryData(["job", job.id])) qc.setQueryData(["job", job.id], job);
      return job;
    },
    enabled: ref.length > 0,
  });
}

export function useJobGraph(ref: string) {
  return useQuery({
    queryKey: ["job-graph", ref],
    queryFn: () => fetchJSON<JobGraphView>(`/jobs/${encodeURIComponent(ref)}/graph`),
    enabled: ref.length > 0,
  });
}

export function useJobTimings(ref: string) {
  return useQuery({
    queryKey: ["job-timings", ref],
    queryFn: () => fetchJSON<JobTimingsView>(`/jobs/${encodeURIComponent(ref)}/timings`),
    enabled: ref.length > 0,
  });
}

export function useTask(id: string) {
  return useQuery({
    queryKey: ["task", id],
    queryFn: () => fetchJSON<TaskDetail>(`/tasks/${id}`),
    enabled: id.length > 0,
  });
}

// Logs reach task_logs from the task process on its own flush cadence, in a
// table the change hooks do not watch, so no /events signal marks a new line — a running task
// keeps the 2 s poll, and the `changed` signal for the final status write
// triggers the last refetch. `false`, not `undefined`: an unset
// interval inherits the QueryClient default and would poll a finished task's
// immutable logs every 2 s whenever the stream is down.
// `attempt` is the 1-based run to read, or null to follow the latest — the only
// one that can still grow, so the only one polled. `runs` gates the fetch:
// logs are keyed by registered run, so a task with none has nothing to read,
// whatever its status says (PENDING may be cleared, UPSTREAM_FAILED never ran).
export type LogTask = Pick<TaskDetail, "id" | "status" | "runs">;

export function useTaskLogs({ id, status, runs }: LogTask, attempt: number | null) {
  const started = isTaskStarted(status);
  const terminal = isTerminalTask(status);
  const qc = useQueryClient();
  const query = useQuery({
    queryKey: ["task-logs", id, attempt ?? "latest"],
    queryFn: () => fetchJSON<TaskLogs>(`/tasks/${id}/logs${attempt == null ? "" : `?attempt=${attempt}`}`),
    enabled: id.length > 0 && runs > 0,
    refetchInterval: attempt == null && started && !terminal ? 2000 : false,
    staleTime: attempt == null ? 0 : Infinity,
    // Keep the previous attempt on screen while the next one loads, so the
    // selector does not vanish and reappear on every click.
    placeholderData: (previous) => previous,
  });

  // Going terminal stops the timer, but whatever the task wrote since the last
  // poll is not on screen yet — and this key is not in LIVE_KEYS, so no
  // `changed` frame will ever fetch it. Without this the panel stays up to one
  // poll interval short of the truth, permanently.
  useEffect(() => {
    if (terminal && runs > 0) void qc.invalidateQueries({ queryKey: ["task-logs", id, "latest"] });
  }, [terminal, runs, id, qc]);

  return query;
}

// Registered jobs change only via register/enable/disable mutations, all of
// which invalidate this key — no background polling needed.
export function useRegisteredJobs() {
  return useQuery({
    queryKey: ["registered-jobs"],
    queryFn: () => fetchJSON<Page<RegisteredJobView>>("/registered-jobs"),
    refetchInterval: false,
  });
}

export function useSandboxConfig() {
  return useQuery({
    queryKey: ["sandbox-config"],
    queryFn: () => fetchJSON<SandboxConfigView>("/sandbox/config"),
    refetchInterval: false,
    staleTime: Infinity,
  });
}

// Pending and running are the statuses the background worker still moves on.
const isUnsettled = (status: SandboxFileView["status"]) => status === "pending" || status === "running";

export function useSandboxFiles() {
  return useQuery({
    queryKey: ["sandbox"],
    queryFn: () => fetchJSON<Page<SandboxFileView>>("/sandbox"),
    refetchInterval: (q) => (q.state.data?.items.some((f) => isUnsettled(f.status)) ? 5000 : false),
  });
}

// The source is pinned to its commit; only the status can change, and only
// until the background worker settles it.
export function useSandboxFile(id: string) {
  return useQuery({
    queryKey: ["sandbox", id],
    queryFn: () => fetchJSON<SandboxFileDetailView>(`/sandbox/${encodeURIComponent(id)}`),
    enabled: id.length > 0,
    refetchInterval: (q) => (q.state.data && isUnsettled(q.state.data.status) ? 5000 : false),
  });
}

export function useSubmitSandbox() {
  return useInvalidating(["sandbox"], (req: SubmitSandboxRequest) => postJSON<SandboxFileView>("/sandbox", req));
}

export function useRunJob() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (req: RunJobRequest) => postJSON<JobView>("/jobs:run", req),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["jobs"] }),
  });
}

export function useCancelJob() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (ref: string) => postJSON<JobView>(`/jobs/${encodeURIComponent(ref)}/cancel`),
    onSuccess: (_data, ref) => {
      qc.invalidateQueries({ queryKey: ["jobs"] });
      qc.invalidateQueries({ queryKey: ["job", ref] });
    },
  });
}

export function useRegisterJob() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (req: RegisterJobRequest) => postJSON<RegisteredJobView>("/registered-jobs", req),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["registered-jobs"] }),
  });
}

export function useToggleRegisteredJob() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ name, enabled }: { name: string; enabled: boolean }) =>
      postJSON<RegisteredJobView>(`/registered-jobs/${encodeURIComponent(name)}/${enabled ? "enable" : "disable"}`),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["registered-jobs"] }),
  });
}

export function useUnregisterJob() {
  return useInvalidating(["registered-jobs"], (name: string) =>
    deleteJSON<Deleted>(`/registered-jobs/${encodeURIComponent(name)}`),
  );
}

// --- viewer ---------------------------------------------------------------

const TASK_VALUES_LIMIT = 1000;

function jobParam(scope: string): string {
  const job = jobOfScope(scope);
  return job ? `?job=${encodeURIComponent(job)}` : "";
}

// A job scope lists its task inputs and results before its objects.
// shortcut: one page of TASK_VALUES_LIMIT rows, no paging; add a cursor when jobs outgrow it.
export function useObjects(scope: string) {
  const withValues = jobOfScope(scope) !== null;
  return useQuery({
    queryKey: ["objects", scope],
    queryFn: () =>
      fetchJSON<Page<ObjectView>>(
        `/objects${jobParam(scope)}${withValues ? `&kind=all&limit=${TASK_VALUES_LIMIT}` : ""}`,
      ),
    refetchInterval: false,
  });
}

export function useObject(scope: string, name: string) {
  return useQuery({
    queryKey: ["object", scope, name],
    queryFn: () => fetchJSON<ObjectDetail>(`/objects/${encodeURIComponent(name)}${jobParam(scope)}`),
    enabled: name.length > 0,
    refetchInterval: false,
  });
}

// One page of an object's rows. `POST /viewer/query` returns ClickHouse's
// JSONCompact verbatim — the kernel's `QueryRows` shape (`meta`, `data`) plus
// `rows` / `statistics`. A re-run (paging, a new order) keeps the previous page
// on screen until the next one lands.
export function useObjectRows(req: Omit<ObjectQueryRequest, "fmt">) {
  return useQuery({
    queryKey: ["object-rows", req],
    queryFn: () => postJSON<QueryRows>("/viewer/query", { ...req, fmt: "json" }),
    placeholderData: keepPreviousData,
    refetchInterval: false,
  });
}

export function useDashboards() {
  return useQuery({
    queryKey: ["dashboards"],
    queryFn: () => fetchJSON<Page<DashboardSummary>>("/viewer/dashboards"),
    refetchInterval: false,
  });
}

export function useDashboard(name: string) {
  return useQuery({
    queryKey: ["dashboard", name],
    queryFn: () => fetchJSON<Dashboard>(`/viewer/dashboards/${encodeURIComponent(name)}`),
    enabled: name.length > 0,
    refetchInterval: false,
  });
}

// Panels under one scope, column-oriented — the `window.queries` contract.
export const runQueries = (scope: string, queries: Dashboard["queries"]) =>
  postJSON<DashboardResults>("/viewer/runqueries", { scope, queries });

// --- API tokens ---------------------------------------------------------

export function useApiTokens() {
  return useQuery({
    queryKey: ["api-tokens"],
    queryFn: () => fetchJSON<Page<ApiTokenView>>("/auth/tokens"),
    refetchInterval: false,
  });
}

export function useCreateApiToken() {
  return useInvalidating(["api-tokens"], (req: CreateApiTokenRequest) =>
    postJSON<ApiTokenCreated>("/auth/tokens", req),
  );
}

export function useRevokeApiToken() {
  return useInvalidating(["api-tokens"], (id: string) => deleteJSON<void>(`/auth/tokens/${id}`));
}

// --- account ------------------------------------------------------------

export function useChangePassword() {
  return useMutation({
    mutationFn: (req: ChangePasswordRequest) => putJSON<void>("/auth/me/password", req),
  });
}

export function useMfaSetup() {
  return useMutation({ mutationFn: () => postJSON<MfaSetupView>("/auth/me/mfa/setup") });
}

export function useMfaEnable() {
  return useMutation({ mutationFn: (code: string) => postJSON<void>("/auth/me/mfa/enable", { code }) });
}

export function useMfaDisable() {
  return useMutation({
    mutationFn: (req: { password: string; code: string }) => postJSON<void>("/auth/me/mfa/disable", req),
  });
}

// --- users (admin) -------------------------------------------------

export function useUsers() {
  return useQuery({
    queryKey: ["users"],
    queryFn: () => fetchJSON<Page<UserView>>("/users?limit=200"),
    refetchInterval: false,
  });
}

function useUserMutation<V>(run: (v: V) => Promise<UserView>) {
  return useInvalidating(["users"], run);
}

export function useCreateUser() {
  return useUserMutation((req: CreateUserRequest) => postJSON<UserView>("/users", req));
}

export function useInviteUser() {
  // Invalidates ["users"] like the other user mutations, but returns an
  // InviteView rather than a UserView — the caller needs the minted link.
  return useInvalidating(["users"], (req: InviteUserRequest) => postJSON<InviteView>("/invites", req));
}

export function useSetRole() {
  return useUserMutation(({ id, role }: { id: string; role: Role }) =>
    putJSON<UserView>(`/users/${id}/role`, { role }),
  );
}

export function useSetDisabled() {
  return useUserMutation(({ id, disabled }: { id: string; disabled: boolean }) =>
    postJSON<UserView>(`/users/${id}/${disabled ? "disable" : "enable"}`),
  );
}

export function useSetUserPassword() {
  return useUserMutation(({ id, password }: { id: string; password: string }) =>
    putJSON<UserView>(`/users/${id}/password`, { password }),
  );
}

export function useCreateResetLink() {
  return useMutation({ mutationFn: (id: string) => postJSON<PasswordResetLinkView>(`/users/${id}/password-reset`) });
}

export function useResetUserMfa() {
  return useUserMutation((id: string) => postJSON<UserView>(`/users/${id}/mfa/reset`));
}

export function useSetUserEmail() {
  return useUserMutation(({ id, email }: { id: string; email: string | null }) =>
    putJSON<UserView>(`/users/${id}/email`, { email }),
  );
}

// --- audit (admin) -------------------------------------------------

export interface AuditQuery {
  username?: string;
  method?: string;
  path?: string;
  limit?: number;
}

export function useAudit(query: AuditQuery) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (value !== undefined && value !== "") params.set(key, String(value));
  }
  return useQuery({
    queryKey: ["audit", params.toString()],
    queryFn: () => fetchJSON<Page<AuditEntryView>>(`/audit?${params.toString()}`),
    refetchInterval: false,
    // Keep the previous page on screen while a changed filter loads, so typing
    // does not unmount the table on every keystroke.
    placeholderData: (previous) => previous,
  });
}
