// See docs/architecture/ui.md — "Task Detail (`@task <id>`)".
import { useTask } from "../api/hooks";
import { Chips } from "../components/Chips";
import { LiveStatus } from "../components/LiveStatus";
import { LogViewer } from "../components/LogViewer";
import { MetaGrid } from "../components/MetaGrid";
import { ScopeData } from "../components/ScopeData";
import { StatusBadge } from "../components/StatusBadge";
import { Truncated } from "../components/Truncated";
import { durationBetween, relativeTime } from "../lib/format";
import { scopeKey } from "../lib/viewer";
import type { TaskViewMode } from "../prompt";

export function TaskDetail({ id, view, onPrompt }: { id: string; view: TaskViewMode; onPrompt: (v: string) => void }) {
  const { data: task, isLoading, isError, dataUpdatedAt } = useTask(id);

  if (isLoading) return <p className="sub">loading…</p>;
  if (isError || !task)
    return (
      <>
        <h2>Task not found</h2>
        <p className="sub mono">#{id}</p>
        <Chips chips={[{ label: "@jobs", cmd: "@jobs" }]} onPrompt={onPrompt} />
      </>
    );

  return (
    <div className="task-page">
      <Chips
        chips={[
          { label: "@jobs", cmd: "@jobs" },
          { label: `← @job ${task.job_id}`, cmd: `@job ${task.job_id}` },
        ]}
        onPrompt={onPrompt}
      />
      <div className="detail-head">
        <div className="title-row">
          <h2>
            <span className="mono">{task.name}</span> <StatusBadge status={task.status} />
          </h2>
        </div>
        <p className="sub">
          <LiveStatus updatedAt={dataUpdatedAt} queryKey="task" />
        </p>
        <MetaGrid
          items={[
            { k: "Task ID", v: `#${task.id}`, mono: true },
            { k: "Job", v: String(task.job_id), mono: true },
            { k: "Attempt", v: `${task.attempt}/${task.max_retries}`, mono: true },
            {
              k: "Execution worker",
              v: task.execution_worker_id == null ? "—" : String(task.execution_worker_id),
              mono: true,
            },
            { k: "Started", v: relativeTime(task.started_at) },
            { k: "Duration", v: durationBetween(task.started_at, task.completed_at) },
            { k: "Entrypoint", v: <Truncated text={task.entrypoint} />, wide: true },
          ]}
        />
        {task.error && <div className="err">{task.error}</div>}
      </div>
      <Chips
        chips={[
          { label: "Log", cmd: `@task ${task.id}`, active: view === "log" },
          { label: "Data", cmd: `@task ${task.id} data`, active: view === "data", testId: "task-data-tab" },
        ]}
        onPrompt={onPrompt}
      />
      {view === "data" ? (
        <ScopeData
          scope={scopeKey(task.job_id)}
          object={null}
          taskId={task.id}
          refreshKey={task.status}
          onPrompt={onPrompt}
        />
      ) : (
        <LogViewer key={task.id} task={task} />
      )}
    </div>
  );
}
