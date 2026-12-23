import { useEffect, useState } from "react";
import {
  Activity,
  ChevronDown,
  ChevronRight,
  ListChecks,
  Radio,
  Wrench,
  X,
} from "lucide-react";
import type { ThreadBubble } from "../stream/reducer";
import type { SseConnectionState, TaskItem } from "../types/api";
import { formatRelativeTime, shortId } from "../utils/format";

interface ActivityDrawerProps {
  open: boolean;
  onClose: () => void;
  tasks: TaskItem[];
  focusedBubble: ThreadBubble | null;
  sseState: SseConnectionState;
  lastEventId: string;
  reconnectCount: number;
  effectiveExpSecs: number | null;
  durableDuplicatesIgnored: number;
  ephemeralAfterTerminalIgnored: number;
}

export function ActivityDrawer({
  open,
  onClose,
  tasks,
  focusedBubble,
  sseState,
  lastEventId,
  reconnectCount,
  effectiveExpSecs,
  durableDuplicatesIgnored,
  ephemeralAfterTerminalIgnored,
}: ActivityDrawerProps) {
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [expandedTool, setExpandedTool] = useState<number | null>(null);
  const [nowSecs, setNowSecs] = useState(() => Math.floor(Date.now() / 1000));

  useEffect(() => {
    if (!open) return;
    const id = setInterval(() => setNowSecs(Math.floor(Date.now() / 1000)), 1000);
    return () => clearInterval(id);
  }, [open]);

  if (!open) return null;

  const ttlSecs =
    effectiveExpSecs !== null ? Math.max(0, Math.floor(effectiveExpSecs - nowSecs)) : null;

  const body = (
    <div
      className="flex h-full flex-col border-l"
      style={{
        backgroundColor: "var(--bg-surface)",
        borderColor: "var(--border-hairline)",
        color: "var(--text-primary)",
      }}
    >
      <div
        className="flex h-16 shrink-0 items-center justify-between border-b px-4"
        style={{ borderColor: "var(--border-hairline)" }}
      >
        <div className="flex items-center gap-2">
          <span
            className="flex h-7 w-7 items-center justify-center rounded-xl"
            style={{ backgroundColor: "var(--pastel-lavender)", color: "var(--pastel-lavender-ink)" }}
          >
            <Activity className="h-4 w-4" />
          </span>
          <span className="font-display text-[17px] font-semibold">Activity</span>
        </div>
        <button
          type="button"
          onClick={onClose}
          aria-label="Close activity drawer"
          className="inline-flex h-8 w-8 items-center justify-center rounded-xl transition-colors hover:bg-[var(--bg-hover)]"
          style={{ color: "var(--text-secondary)" }}
        >
          <X className="h-4 w-4" />
        </button>
      </div>

      <div className="min-h-0 flex-1 space-y-5 overflow-y-auto p-4">
        {/* Live tasks */}
        <section>
          <div className="mb-2.5 flex items-center justify-between">
            <h3 className="m-0 text-[13px] font-extrabold" style={{ color: "var(--text-secondary)" }}>
              Live tasks
            </h3>
            <span
              className="rounded-full px-2 py-0.5 text-[12px] font-bold"
              style={{
                backgroundColor: tasks.length > 0 ? "var(--pastel-mint)" : "var(--bg-hover)",
                color: tasks.length > 0 ? "var(--pastel-mint-ink)" : "var(--text-secondary)",
              }}
            >
              {tasks.length}
            </span>
          </div>
          {tasks.length === 0 ? (
            <div
              className="rounded-2xl border px-3.5 py-3.5 text-[13px]"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-elevated)",
                color: "var(--text-muted)",
              }}
            >
              No background tasks running.
            </div>
          ) : (
            <ul className="m-0 list-none space-y-2.5 p-0">
              {tasks.map((task) => (
                <li
                  key={task.generationId}
                  className="rounded-2xl border p-3 text-[13px]"
                  style={{
                    borderColor: "var(--pastel-mint-border)",
                    backgroundColor: "var(--bg-elevated)",
                    boxShadow: "var(--shadow-card)",
                  }}
                >
                  <div className="font-bold" style={{ color: "var(--text-primary)" }}>
                    {task.description}
                  </div>
                  <div
                    className="mt-1.5 flex flex-wrap items-center gap-2 text-[12px] font-medium"
                    style={{ color: "var(--text-muted)" }}
                  >
                    <span>~{task.estimatedTurns} turns</span>
                    {task.steers > 0 && (
                      <span
                        className="rounded-full px-2 py-0.5 font-bold"
                        style={{
                          backgroundColor: "var(--pastel-butter)",
                          color: "var(--pastel-butter-ink)",
                        }}
                      >
                        {task.steers} note{task.steers === 1 ? "" : "s"}
                      </span>
                    )}
                    <span>{formatRelativeTime(Date.parse(task.registeredAt))}</span>
                  </div>
                  {task.latestSteer && (
                    <div
                      className="mt-2 rounded-xl px-2.5 py-1.5 text-[12px] font-medium"
                      style={{
                        backgroundColor: "var(--pastel-butter)",
                        color: "var(--pastel-butter-ink)",
                      }}
                    >
                      Guide: {task.latestSteer}
                    </div>
                  )}
                </li>
              ))}
            </ul>
          )}
        </section>

        {/* Focused generation trace */}
        <section>
          <h3
            className="m-0 mb-2.5 flex items-center gap-1.5 text-[13px] font-extrabold"
            style={{ color: "var(--text-secondary)" }}
          >
            <ListChecks className="h-4 w-4" />
            Execution trace
          </h3>
          {!focusedBubble ? (
            <div
              className="rounded-2xl border px-3.5 py-3.5 text-[13px]"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-elevated)",
                color: "var(--text-muted)",
              }}
            >
              Select a reply to view its steps and tools.
            </div>
          ) : (
            <div className="space-y-3">
              <div
                className="rounded-2xl border px-3.5 py-2.5 text-[12.5px]"
                style={{
                  borderColor: "var(--border-hairline)",
                  backgroundColor: "var(--bg-elevated)",
                }}
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="font-semibold">
                    @{focusedBubble.botHandle || "bot"}
                  </span>
                  <span
                    className="rounded-full px-2 py-0.5 text-[12px] font-bold"
                    style={{
                      backgroundColor:
                        focusedBubble.status === "failed"
                          ? "var(--pastel-rose)"
                          : focusedBubble.status === "delivered"
                            ? "var(--pastel-mint)"
                            : "var(--pastel-sky)",
                      color:
                        focusedBubble.status === "failed"
                          ? "var(--pastel-rose-ink)"
                          : focusedBubble.status === "delivered"
                            ? "var(--pastel-mint-ink)"
                            : "var(--pastel-sky-ink)",
                    }}
                  >
                    {focusedBubble.status}
                  </span>
                </div>
                <div
                  className="mt-1.5 flex items-center justify-between gap-2 text-[12px]"
                  style={{ color: "var(--text-muted)" }}
                >
                  <span>generationId</span>
                  <span className="truncate font-mono" title={focusedBubble.generationId ?? ""}>
                    {shortId(focusedBubble.generationId, 14)}
                  </span>
                </div>
              </div>

              {focusedBubble.planSteps.length > 0 && (
                <div>
                  <div className="mb-1.5 flex items-center justify-between">
                    <span className="text-[12.5px] font-bold" style={{ color: "var(--text-secondary)" }}>
                      Plan steps
                    </span>
                    <span
                      className="rounded-full px-2 py-0.5 text-[12px] font-bold"
                      style={{
                        backgroundColor: "var(--pastel-butter)",
                        color: "var(--pastel-butter-ink)",
                      }}
                    >
                      {focusedBubble.planSteps.length}
                    </span>
                  </div>
                  <ol className="m-0 list-none space-y-1.5 p-0">
                    {focusedBubble.planSteps.map((step) => (
                      <li
                        key={step.stepKey}
                        className="flex items-start gap-2.5 rounded-2xl border px-3 py-2 text-[13px]"
                        style={{
                          borderColor: "var(--border-hairline)",
                          backgroundColor: "var(--bg-elevated)",
                        }}
                      >
                        <span
                          className="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-full text-[12px] font-bold"
                          style={{
                            backgroundColor: "var(--pastel-butter)",
                            color: "var(--pastel-butter-ink)",
                          }}
                        >
                          {step.iteration}
                        </span>
                        <span className="min-w-0 flex-1">{step.text}</span>
                      </li>
                    ))}
                  </ol>
                </div>
              )}

              {focusedBubble.tools.length > 0 && (
                <div>
                  <div className="mb-1.5 flex items-center justify-between">
                    <span
                      className="flex items-center gap-1.5 text-[12.5px] font-bold"
                      style={{ color: "var(--text-secondary)" }}
                    >
                      <Wrench className="h-3.5 w-3.5" />
                      Tool calls
                    </span>
                    <span
                      className="rounded-full px-2 py-0.5 text-[12px] font-bold"
                      style={{
                        backgroundColor: "var(--pastel-coral)",
                        color: "var(--pastel-coral-ink)",
                      }}
                    >
                      {focusedBubble.tools.length}
                    </span>
                  </div>
                  <ul className="m-0 list-none space-y-1.5 p-0">
                    {focusedBubble.tools.map((tool) => {
                      const isOpen = expandedTool === tool.seq;
                      return (
                        <li
                          key={tool.seq}
                          className="overflow-hidden rounded-2xl border"
                          style={{
                            borderColor: "var(--border-hairline)",
                            backgroundColor: "var(--bg-elevated)",
                          }}
                        >
                          <button
                            type="button"
                            onClick={() => setExpandedTool(isOpen ? null : tool.seq)}
                            className="flex w-full items-center gap-2 px-3 py-2 text-left"
                          >
                            <span className="min-w-0 flex-1 truncate text-[13px] font-semibold">
                              {tool.name.replace(/[_-]+/g, " ")}
                            </span>
                            <span
                              className="rounded-full px-2 py-0.5 text-[12px] font-bold"
                              style={{
                                backgroundColor: "var(--pastel-mint)",
                                color: "var(--pastel-mint-ink)",
                              }}
                            >
                              {tool.status}
                            </span>
                            {isOpen ? (
                              <ChevronDown className="h-4 w-4 shrink-0" style={{ color: "var(--text-muted)" }} />
                            ) : (
                              <ChevronRight className="h-4 w-4 shrink-0" style={{ color: "var(--text-muted)" }} />
                            )}
                          </button>
                          {isOpen && (
                            <div
                              className="border-t px-3 py-2 text-[12.5px] break-words whitespace-pre-wrap"
                              style={{
                                borderColor: "var(--border-hairline)",
                                backgroundColor: "var(--bg-code)",
                                color: "var(--text-secondary)",
                              }}
                            >
                              {tool.detail || tool.text}
                            </div>
                          )}
                        </li>
                      );
                    })}
                  </ul>
                </div>
              )}

              {focusedBubble.reasoning && (
                <div>
                  <div className="mb-1.5 text-[12.5px] font-bold" style={{ color: "var(--text-secondary)" }}>
                    Reasoning
                  </div>
                  <div
                    className="max-h-48 overflow-y-auto rounded-2xl border px-3 py-2.5 text-[12.5px] leading-relaxed whitespace-pre-wrap"
                    style={{
                      borderColor: "var(--pastel-lavender-border)",
                      backgroundColor: "var(--pastel-lavender)",
                      color: "var(--text-primary)",
                    }}
                  >
                    {focusedBubble.reasoning}
                  </div>
                </div>
              )}
            </div>
          )}
        </section>

        {/* Collapsed by default connection inspector */}
        <section>
          <button
            type="button"
            onClick={() => setInspectorOpen((v) => !v)}
            className="flex w-full items-center justify-between rounded-2xl px-1 py-1 text-left"
            aria-expanded={inspectorOpen}
          >
            <span
              className="flex items-center gap-1.5 text-[13px] font-extrabold"
              style={{ color: "var(--text-secondary)" }}
            >
              <Radio className="h-4 w-4" />
              Connection details
            </span>
            {inspectorOpen ? (
              <ChevronDown className="h-4 w-4" style={{ color: "var(--text-muted)" }} />
            ) : (
              <ChevronRight className="h-4 w-4" style={{ color: "var(--text-muted)" }} />
            )}
          </button>
          {inspectorOpen && (
            <div
              className="mt-2 space-y-1.5 rounded-2xl border p-3 font-mono text-[12px]"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-elevated)",
              }}
            >
              <div className="flex justify-between gap-2">
                <span style={{ color: "var(--text-muted)" }}>stream</span>
                <span>{sseState}</span>
              </div>
              <div className="flex justify-between gap-2">
                <span style={{ color: "var(--text-muted)" }}>Last-Event-ID</span>
                <span className="truncate" title={lastEventId}>
                  {lastEventId || "0-0"}
                </span>
              </div>
              <div className="flex justify-between gap-2">
                <span style={{ color: "var(--text-muted)" }}>token TTL</span>
                <span>{ttlSecs !== null ? `${ttlSecs}s` : "—"}</span>
              </div>
              <div className="flex justify-between gap-2">
                <span style={{ color: "var(--text-muted)" }}>reconnects</span>
                <span>{reconnectCount}</span>
              </div>
              <div className="flex justify-between gap-2">
                <span style={{ color: "var(--text-muted)" }}>dups suppressed</span>
                <span>{durableDuplicatesIgnored + ephemeralAfterTerminalIgnored}</span>
              </div>
            </div>
          )}
        </section>
      </div>
    </div>
  );

  return (
    <>
      <aside className="hidden w-80 shrink-0 lg:block" aria-label="Activity panel">
        {body}
      </aside>
      <div className="fixed inset-0 z-40 flex justify-end lg:hidden" role="dialog" aria-modal="true">
        <button
          type="button"
          aria-label="Close activity panel"
          onClick={onClose}
          className="absolute inset-0"
          style={{ backgroundColor: "var(--backdrop)" }}
        />
        <aside className="relative z-10 h-full w-80 max-w-[90vw]">{body}</aside>
      </div>
    </>
  );
}
