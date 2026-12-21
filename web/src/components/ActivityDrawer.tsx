import { useEffect, useState } from "react";
import {
  Activity,
  ChevronDown,
  ChevronRight,
  Cpu,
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
  const [inspectorOpen, setInspectorOpen] = useState(true);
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
        className="flex h-12 shrink-0 items-center justify-between border-b px-3.5"
        style={{ borderColor: "var(--border-hairline)" }}
      >
        <div className="flex items-center gap-2">
          <Cpu className="h-4 w-4" style={{ color: "var(--accent-hover)" }} />
          <span className="text-[13px] font-semibold">Activity</span>
        </div>
        <button
          type="button"
          onClick={onClose}
          aria-label="Close activity drawer"
          className="inline-flex h-7 w-7 items-center justify-center rounded-md transition-colors hover:bg-[var(--bg-hover)]"
          style={{ color: "var(--text-secondary)" }}
        >
          <X className="h-4 w-4" />
        </button>
      </div>

      <div className="min-h-0 flex-1 space-y-4 overflow-y-auto p-3.5">
        {/* Live Tasks */}
        <section>
          <div className="mb-2 flex items-center justify-between">
            <h3
              className="m-0 flex items-center gap-1.5 text-[11px] font-medium tracking-wider uppercase"
              style={{ color: "var(--text-muted)" }}
            >
              <Activity className="h-3.5 w-3.5" />
              Live Tasks
            </h3>
            <span
              className="rounded px-1.5 py-0 font-mono text-[10.5px]"
              style={{
                backgroundColor: "var(--bg-elevated)",
                color: "var(--text-secondary)",
              }}
            >
              {tasks.length}
            </span>
          </div>
          {tasks.length === 0 ? (
            <div
              className="rounded-lg border px-3 py-3 text-[12px]"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-elevated)",
                color: "var(--text-muted)",
              }}
            >
              No background tasks running.
            </div>
          ) : (
            <ul className="m-0 list-none space-y-2 p-0">
              {tasks.map((task) => (
                <li
                  key={task.generationId}
                  className="rounded-lg border p-2.5 text-[12px]"
                  style={{
                    borderColor: "var(--border-hairline)",
                    backgroundColor: "var(--bg-elevated)",
                  }}
                >
                  <div className="font-medium" style={{ color: "var(--text-primary)" }}>
                    {task.description}
                  </div>
                  <div
                    className="mt-1 flex flex-wrap items-center gap-x-2 gap-y-0.5 font-mono text-[10.5px]"
                    style={{ color: "var(--text-muted)" }}
                  >
                    <span>{shortId(task.generationId, 10)}</span>
                    <span>~{task.estimatedTurns}t</span>
                    {task.steers > 0 && (
                      <span style={{ color: "var(--accent-hover)" }}>{task.steers} steer</span>
                    )}
                    <span>{formatRelativeTime(Date.parse(task.registeredAt))}</span>
                  </div>
                  {task.latestSteer && (
                    <div
                      className="mt-1.5 rounded border px-2 py-1 font-mono text-[10.5px]"
                      style={{
                        borderColor: "var(--border-hairline)",
                        backgroundColor: "var(--bg-surface)",
                        color: "var(--text-secondary)",
                      }}
                    >
                      Steer: {task.latestSteer}
                    </div>
                  )}
                </li>
              ))}
            </ul>
          )}
        </section>

        <div className="h-px" style={{ backgroundColor: "var(--border-hairline)" }} />

        {/* Focused Generation Timeline */}
        <section>
          <h3
            className="m-0 mb-2 flex items-center gap-1.5 text-[11px] font-medium tracking-wider uppercase"
            style={{ color: "var(--text-muted)" }}
          >
            <ListChecks className="h-3.5 w-3.5" />
            Execution Trace
          </h3>
          {!focusedBubble ? (
            <div
              className="rounded-lg border px-3 py-3 text-[12px]"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-elevated)",
                color: "var(--text-muted)",
              }}
            >
              Select or send a message to inspect its plan, tools, and provenance.
            </div>
          ) : (
            <div className="space-y-3">
              {/* Provenance */}
              <div
                className="rounded-lg border p-2.5 font-mono text-[11px]"
                style={{
                  borderColor: "var(--border-hairline)",
                  backgroundColor: "var(--bg-elevated)",
                }}
              >
                <div className="flex justify-between gap-2 py-0.5">
                  <span style={{ color: "var(--text-muted)" }}>generationId</span>
                  <span className="truncate" title={focusedBubble.generationId ?? ""}>
                    {shortId(focusedBubble.generationId, 16)}
                  </span>
                </div>
                <div className="flex justify-between gap-2 py-0.5">
                  <span style={{ color: "var(--text-muted)" }}>status</span>
                  <span
                    style={{
                      color:
                        focusedBubble.status === "failed"
                          ? "var(--status-error)"
                          : focusedBubble.status === "delivered"
                            ? "var(--status-live)"
                            : "var(--accent-hover)",
                    }}
                  >
                    {focusedBubble.status}
                  </span>
                </div>
                <div className="flex justify-between gap-2 py-0.5">
                  <span style={{ color: "var(--text-muted)" }}>bot / hop</span>
                  <span>
                    @{focusedBubble.botHandle || "bot"} · hop {focusedBubble.hop}
                  </span>
                </div>
              </div>

              {/* Plan steps */}
              {focusedBubble.planSteps.length > 0 && (
                <div>
                  <div
                    className="mb-1 text-[11px] font-medium"
                    style={{ color: "var(--text-secondary)" }}
                  >
                    Plan steps ({focusedBubble.planSteps.length})
                  </div>
                  <ol className="m-0 list-none space-y-1 p-0">
                    {focusedBubble.planSteps.map((step) => (
                      <li
                        key={step.stepKey}
                        className="flex items-start gap-2 rounded-md border px-2.5 py-1.5 text-[12px]"
                        style={{
                          borderColor: "var(--border-hairline)",
                          backgroundColor: "var(--bg-elevated)",
                        }}
                      >
                        <span
                          className="font-mono text-[10.5px]"
                          style={{ color: "var(--text-muted)" }}
                        >
                          {step.iteration}.
                        </span>
                        <span className="min-w-0 flex-1">{step.text}</span>
                      </li>
                    ))}
                  </ol>
                </div>
              )}

              {/* Tools */}
              {focusedBubble.tools.length > 0 && (
                <div>
                  <div
                    className="mb-1 flex items-center gap-1 text-[11px] font-medium"
                    style={{ color: "var(--text-secondary)" }}
                  >
                    <Wrench className="h-3 w-3" />
                    Tool calls ({focusedBubble.tools.length})
                  </div>
                  <ul className="m-0 list-none space-y-1 p-0">
                    {focusedBubble.tools.map((tool) => {
                      const isOpen = expandedTool === tool.seq;
                      return (
                        <li
                          key={tool.seq}
                          className="overflow-hidden rounded-md border"
                          style={{
                            borderColor: "var(--border-hairline)",
                            backgroundColor: "var(--bg-elevated)",
                          }}
                        >
                          <button
                            type="button"
                            onClick={() => setExpandedTool(isOpen ? null : tool.seq)}
                            className="flex w-full items-center gap-2 px-2.5 py-1.5 text-left"
                          >
                            <span className="min-w-0 flex-1 truncate font-mono text-[11.5px]">
                              {tool.name}
                            </span>
                            <span
                              className="font-mono text-[10px]"
                              style={{ color: "var(--text-muted)" }}
                            >
                              {tool.status}
                            </span>
                            {isOpen ? (
                              <ChevronDown className="h-3 w-3 shrink-0" style={{ color: "var(--text-muted)" }} />
                            ) : (
                              <ChevronRight className="h-3 w-3 shrink-0" style={{ color: "var(--text-muted)" }} />
                            )}
                          </button>
                          {isOpen && (
                            <div
                              className="border-t px-2.5 py-1.5 font-mono text-[11px] break-words whitespace-pre-wrap"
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

              {/* Live Reasoning */}
              {focusedBubble.reasoning && (
                <div>
                  <div
                    className="mb-1 text-[11px] font-medium"
                    style={{ color: "var(--text-secondary)" }}
                  >
                    Reasoning
                  </div>
                  <div
                    className="max-h-48 overflow-y-auto rounded-md border px-2.5 py-2 font-mono text-[11px] leading-relaxed whitespace-pre-wrap"
                    style={{
                      borderColor: "var(--border-hairline)",
                      backgroundColor: "var(--bg-code)",
                      color: "var(--text-secondary)",
                    }}
                  >
                    {focusedBubble.reasoning}
                  </div>
                </div>
              )}
            </div>
          )}
        </section>

        <div className="h-px" style={{ backgroundColor: "var(--border-hairline)" }} />

        {/* Collapsible Connection & Replay Inspector */}
        <section>
          <button
            type="button"
            onClick={() => setInspectorOpen((v) => !v)}
            className="flex w-full items-center justify-between text-left"
            aria-expanded={inspectorOpen}
          >
            <span
              className="flex items-center gap-1.5 text-[11px] font-medium tracking-wider uppercase"
              style={{ color: "var(--text-muted)" }}
            >
              <Radio className="h-3.5 w-3.5" />
              Connection &amp; Replay
            </span>
            {inspectorOpen ? (
              <ChevronDown className="h-3.5 w-3.5" style={{ color: "var(--text-muted)" }} />
            ) : (
              <ChevronRight className="h-3.5 w-3.5" style={{ color: "var(--text-muted)" }} />
            )}
          </button>
          {inspectorOpen && (
            <div
              className="mt-2 space-y-1 rounded-lg border p-2.5 font-mono text-[11px]"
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
          className="absolute inset-0 bg-black/55"
        />
        <aside className="relative z-10 h-full w-80 max-w-[90vw]">{body}</aside>
      </div>
    </>
  );
}
