import { useState, type ReactNode } from "react";
import {
  AlertTriangle,
  Brain,
  Check,
  ChevronDown,
  ChevronRight,
  Copy,
  ListChecks,
  Wrench,
} from "lucide-react";
import type { ThreadBubble } from "../stream/reducer";
import type { BotRecord } from "../types/api";
import { formatTime, shortId } from "../utils/format";
import { BotAvatar } from "./BotAvatar";

function CodeBlock({ language, code }: { language: string; code: string }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(code);
      setCopied(true);
      setTimeout(() => setCopied(false), 1600);
    } catch {
      // clipboard unavailable
    }
  };

  return (
    <div
      className="my-2 overflow-hidden rounded-lg border"
      style={{ borderColor: "var(--border-hairline)", backgroundColor: "var(--bg-code)" }}
    >
      <div
        className="flex items-center justify-between border-b px-3 py-1.5"
        style={{ borderColor: "var(--border-hairline)" }}
      >
        <span className="font-mono text-[11px]" style={{ color: "var(--text-muted)" }}>
          {language || "code"}
        </span>
        <button
          type="button"
          onClick={() => void handleCopy()}
          className="inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-[11px] transition-colors hover:opacity-100"
          style={{ color: "var(--text-secondary)" }}
          aria-label="Copy code block"
        >
          {copied ? <Check className="h-3 w-3" style={{ color: "var(--status-live)" }} /> : <Copy className="h-3 w-3" />}
          {copied ? "Copied" : "Copy"}
        </button>
      </div>
      <pre className="m-0 overflow-x-auto px-3 py-2.5 font-mono text-[12px] leading-relaxed">
        <code>{code}</code>
      </pre>
    </div>
  );
}

function renderInline(text: string, keyPrefix: string): ReactNode[] {
  const out: ReactNode[] = [];
  // Matches `code`, **bold**, *italic*, [label](url), or @handle
  const tokenRe =
    /(`[^`\n]+`|\*\*[^*\n]+\*\*|\*[^*\n]+\*|\[[^\]]+\]\((https?:\/\/[^)\s]+)\)|(^|[\s([{"'])(@[a-zA-Z0-9][a-zA-Z0-9_-]*))/g;
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let idx = 0;

  while ((match = tokenRe.exec(text)) !== null) {
    if (match.index > lastIndex) {
      out.push(text.slice(lastIndex, match.index));
    }
    const token = match[0];
    const key = `${keyPrefix}-${idx++}`;

    if (token.startsWith("`") && token.endsWith("`")) {
      out.push(
        <code
          key={key}
          className="rounded px-1 py-0.5 font-mono text-[12px]"
          style={{
            backgroundColor: "var(--bg-elevated)",
            border: "1px solid var(--border-hairline)",
          }}
        >
          {token.slice(1, -1)}
        </code>,
      );
    } else if (token.startsWith("**") && token.endsWith("**")) {
      out.push(
        <strong key={key} className="font-semibold">
          {token.slice(2, -2)}
        </strong>,
      );
    } else if (token.startsWith("*") && token.endsWith("*")) {
      out.push(<em key={key}>{token.slice(1, -1)}</em>);
    } else if (token.startsWith("[") && match[2]) {
      const labelEnd = token.indexOf("]");
      const label = token.slice(1, labelEnd);
      const href = match[2];
      out.push(
        <a key={key} href={href} target="_blank" rel="noopener noreferrer">
          {label}
        </a>,
      );
    } else if (match[4]) {
      const lead = match[3] || "";
      const mention = match[4];
      if (lead) out.push(lead);
      out.push(
        <span
          key={key}
          className="rounded px-1 py-0.5 font-mono text-[12px] font-medium"
          style={{ backgroundColor: "var(--accent-soft)", color: "var(--accent-hover)" }}
        >
          {mention}
        </span>,
      );
    } else {
      out.push(token);
    }
    lastIndex = match.index + token.length;
  }

  if (lastIndex < text.length) {
    out.push(text.slice(lastIndex));
  }
  return out;
}

/** Zero-XSS safe markdown renderer returning pure React nodes. */
function SafeMarkdown({ text }: { text: string }) {
  const blocks: ReactNode[] = [];
  const fenceRe = /```([a-zA-Z0-9_-]*)\n([\s\S]*?)```/g;
  let last = 0;
  let match: RegExpExecArray | null;
  let bIdx = 0;

  const pushProse = (segment: string) => {
    const lines = segment.split(/\r?\n/);
    let i = 0;
    while (i < lines.length) {
      const line = lines[i];
      if (!line.trim()) {
        i += 1;
        continue;
      }

      const heading = /^(#{1,3})\s+(.*)$/.exec(line);
      if (heading) {
        const level = heading[1].length;
        const content = renderInline(heading[2], `h-${bIdx}`);
        if (level === 1) blocks.push(<h1 key={`b-${bIdx++}`}>{content}</h1>);
        else if (level === 2) blocks.push(<h2 key={`b-${bIdx++}`}>{content}</h2>);
        else blocks.push(<h3 key={`b-${bIdx++}`}>{content}</h3>);
        i += 1;
        continue;
      }

      if (/^>\s?/.test(line)) {
        const quoteLines: string[] = [];
        while (i < lines.length && /^>\s?/.test(lines[i])) {
          quoteLines.push(lines[i].replace(/^>\s?/, ""));
          i += 1;
        }
        blocks.push(
          <blockquote key={`b-${bIdx++}`}>
            {renderInline(quoteLines.join(" "), `q-${bIdx}`)}
          </blockquote>,
        );
        continue;
      }

      if (/^[-*]\s+/.test(line)) {
        const items: ReactNode[] = [];
        while (i < lines.length && /^[-*]\s+/.test(lines[i])) {
          items.push(
            <li key={`li-${bIdx}-${items.length}`}>
              {renderInline(lines[i].replace(/^[-*]\s+/, ""), `ul-${bIdx}-${items.length}`)}
            </li>,
          );
          i += 1;
        }
        blocks.push(<ul key={`b-${bIdx++}`}>{items}</ul>);
        continue;
      }

      if (/^\d+\.\s+/.test(line)) {
        const items: ReactNode[] = [];
        while (i < lines.length && /^\d+\.\s+/.test(lines[i])) {
          items.push(
            <li key={`ol-${bIdx}-${items.length}`}>
              {renderInline(lines[i].replace(/^\d+\.\s+/, ""), `ol-${bIdx}-${items.length}`)}
            </li>,
          );
          i += 1;
        }
        blocks.push(<ol key={`b-${bIdx++}`}>{items}</ol>);
        continue;
      }

      const paraLines: string[] = [];
      while (
        i < lines.length &&
        lines[i].trim() !== "" &&
        !/^(#{1,3}\s+|>\s?|[-*]\s+|\d+\.\s+)/.test(lines[i])
      ) {
        paraLines.push(lines[i]);
        i += 1;
      }
      blocks.push(
        <p key={`b-${bIdx++}`}>
          {paraLines.map((pl, pIdx) => (
            <span key={pIdx}>
              {pIdx > 0 && <br />}
              {renderInline(pl, `p-${bIdx}-${pIdx}`)}
            </span>
          ))}
        </p>,
      );
    }
  };

  while ((match = fenceRe.exec(text)) !== null) {
    if (match.index > last) {
      pushProse(text.slice(last, match.index));
    }
    blocks.push(
      <CodeBlock
        key={`code-${bIdx++}`}
        language={match[1] || ""}
        code={match[2].replace(/\n$/, "")}
      />,
    );
    last = match.index + match[0].length;
  }

  if (last < text.length) {
    pushProse(text.slice(last));
  }

  return <div className="md-body">{blocks}</div>;
}

interface MessageBubbleProps {
  bubble: ThreadBubble;
  bot?: BotRecord;
  selected?: boolean;
  onSelect?: () => void;
}

export function MessageBubble({ bubble, bot, selected = false, onSelect }: MessageBubbleProps) {
  const [reasoningOpen, setReasoningOpen] = useState(false);
  const [copied, setCopied] = useState(false);

  if (bubble.role === "human") {
    return (
      <div className="flex justify-end">
        <div className="max-w-[82%] space-y-1">
          <div
            className="rounded-xl border px-3.5 py-2.5 text-[13.5px] leading-relaxed whitespace-pre-wrap"
            style={{
              backgroundColor: "var(--bg-elevated)",
              borderColor: "var(--border-hairline)",
              color: "var(--text-primary)",
            }}
          >
            {renderInline(bubble.text, bubble.key)}
          </div>
          <div
            className="flex items-center justify-end gap-2 font-mono text-[10.5px]"
            style={{ color: "var(--text-muted)" }}
          >
            <span>You</span>
            {bubble.createdAtMs && <span>{formatTime(bubble.createdAtMs)}</span>}
          </div>
        </div>
      </div>
    );
  }

  const displayName = bot?.name || bubble.botName || (bubble.botHandle ? `@${bubble.botHandle}` : "Assistant");
  const handle = bot?.handle || bubble.botHandle || "bot";
  const color = bot?.avatarColor || "#6366f1";
  const isRunning = bubble.status === "running" || bubble.status === "queued";
  const isFailed = bubble.status === "failed";

  const handleCopyReply = async () => {
    try {
      await navigator.clipboard.writeText(bubble.text);
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    } catch {
      // ignore clipboard errors
    }
  };

  return (
    <article
      className="group flex items-start gap-3 rounded-lg px-2 py-1.5 transition-colors"
      style={{
        backgroundColor: selected ? "var(--bg-elevated)" : "transparent",
      }}
      onClick={onSelect}
    >
      <BotAvatar name={displayName} color={color} size="md" running={isRunning} className="mt-0.5" />
      <div className="min-w-0 flex-1 space-y-1.5">
        <header className="flex flex-wrap items-center gap-x-2 gap-y-0.5">
          <span className="text-[13px] font-semibold" style={{ color: "var(--text-primary)" }}>
            {displayName}
          </span>
          <span className="font-mono text-[11px]" style={{ color: "var(--text-muted)" }}>
            @{handle}
          </span>
          {bubble.hop > 0 && (
            <span
              className="rounded border px-1.5 py-0 font-mono text-[10px]"
              style={{
                borderColor: "var(--border-hairline)",
                color: "var(--text-secondary)",
              }}
            >
              hop {bubble.hop}
            </span>
          )}
          {isRunning && (
            <span
              className="rounded px-1.5 py-0 font-mono text-[10px] font-medium"
              style={{ backgroundColor: "var(--accent-soft)", color: "var(--accent-hover)" }}
            >
              {bubble.status === "queued" ? "queued" : "streaming"}
            </span>
          )}
          {bubble.createdAtMs && (
            <span className="font-mono text-[10.5px]" style={{ color: "var(--text-muted)" }}>
              {formatTime(bubble.createdAtMs)}
            </span>
          )}
          {bubble.generationId && (
            <span
              className="hidden font-mono text-[10px] opacity-0 transition-opacity group-hover:opacity-100 sm:inline"
              style={{ color: "var(--text-muted)" }}
              title={bubble.generationId}
            >
              {shortId(bubble.generationId, 12)}
            </span>
          )}
          {bubble.text && (
            <button
              type="button"
              onClick={(e) => {
                e.stopPropagation();
                void handleCopyReply();
              }}
              className="ml-auto inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-[11px] opacity-0 transition-opacity group-hover:opacity-100 focus:opacity-100"
              style={{ color: "var(--text-muted)" }}
              aria-label="Copy message"
            >
              {copied ? <Check className="h-3 w-3" style={{ color: "var(--status-live)" }} /> : <Copy className="h-3 w-3" />}
              {copied ? "Copied" : "Copy"}
            </button>
          )}
        </header>

        {/* Collapsible reasoning block */}
        {bubble.reasoning && (
          <div>
            <button
              type="button"
              onClick={(e) => {
                e.stopPropagation();
                setReasoningOpen((v) => !v);
              }}
              className="inline-flex items-center gap-1.5 rounded-md border px-2 py-1 font-mono text-[11px] transition-colors"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-surface)",
                color: "var(--text-secondary)",
              }}
              aria-expanded={reasoningOpen}
            >
              <Brain className="h-3 w-3" />
              <span>Reasoning</span>
              {reasoningOpen ? <ChevronDown className="h-3 w-3" /> : <ChevronRight className="h-3 w-3" />}
            </button>
            {reasoningOpen && (
              <div
                className="mt-1.5 rounded-md border px-3 py-2 font-mono text-[11.5px] leading-relaxed whitespace-pre-wrap"
                style={{
                  borderColor: "var(--border-hairline)",
                  backgroundColor: "var(--bg-code)",
                  color: "var(--text-secondary)",
                }}
              >
                {bubble.reasoning}
              </div>
            )}
          </div>
        )}

        {/* Inline Plan / Tool pills */}
        {(bubble.planSteps.length > 0 || bubble.tools.length > 0) && (
          <div className="flex flex-wrap items-center gap-1.5" style={{ opacity: "var(--tool-opacity)" }}>
            {bubble.planSteps.length > 0 && (
              <span
                className="inline-flex items-center gap-1 rounded border px-2 py-0.5 font-mono text-[10.5px]"
                style={{
                  borderColor: "var(--border-hairline)",
                  backgroundColor: "var(--bg-surface)",
                  color: "var(--text-secondary)",
                }}
                title={bubble.planSteps.map((s) => `${s.iteration}. ${s.text}`).join("\n")}
              >
                <ListChecks className="h-3 w-3" />
                {bubble.planSteps[bubble.planSteps.length - 1].text ||
                  `${bubble.planSteps.length} plan step${bubble.planSteps.length === 1 ? "" : "s"}`}
              </span>
            )}
            {bubble.tools.map((tool) => (
              <span
                key={`${bubble.key}-tool-${tool.seq}`}
                className="inline-flex items-center gap-1 rounded border px-2 py-0.5 font-mono text-[10.5px]"
                style={{
                  borderColor: "var(--border-hairline)",
                  backgroundColor: "var(--bg-surface)",
                  color: "var(--text-secondary)",
                }}
                title={tool.detail || tool.text}
              >
                <Wrench className="h-3 w-3" />
                {tool.name}
              </span>
            ))}
          </div>
        )}

        {/* Message body */}
        <div className="text-[13.5px] leading-relaxed" style={{ color: "var(--text-primary)" }}>
          {bubble.text ? (
            <>
              <SafeMarkdown text={bubble.text} />
              {isRunning && <span className="streaming-cursor" aria-label="Streaming" />}
            </>
          ) : isRunning ? (
            <span className="inline-flex items-center gap-1.5 font-mono text-[12px]" style={{ color: "var(--text-muted)" }}>
              Thinking
              <span className="streaming-cursor" aria-label="Generating" />
            </span>
          ) : isFailed ? null : (
            <span className="font-mono text-[12px]" style={{ color: "var(--text-muted)" }}>
              (empty response)
            </span>
          )}
        </div>

        {/* Deterministic failure banner */}
        {isFailed && (
          <div
            className="flex items-start gap-2 rounded-md border px-2.5 py-1.5 font-mono text-[11.5px]"
            style={{
              backgroundColor: "var(--status-error-soft)",
              borderColor: "color-mix(in srgb, var(--status-error) 35%, transparent)",
              color: "var(--text-primary)",
            }}
          >
            <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" style={{ color: "var(--status-error)" }} />
            <span>{bubble.error || "Generation failed"}</span>
          </div>
        )}
      </div>
    </article>
  );
}
