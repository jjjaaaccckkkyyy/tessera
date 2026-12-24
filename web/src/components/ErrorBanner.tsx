import { AlertCircle, RefreshCw, X } from "lucide-react";

interface ErrorBannerProps {
  message: string;
  onRetry?: () => void;
  onDismiss?: () => void;
  className?: string;
}

export function ErrorBanner({ message, onRetry, onDismiss, className = "" }: ErrorBannerProps) {
  return (
    <div
      role="alert"
      className={`flex items-center gap-2.5 rounded-2xl border px-3.5 py-2.5 text-[13.5px] font-semibold ${className}`}
      style={{
        backgroundColor: "var(--pastel-rose)",
        borderColor: "var(--pastel-rose-border)",
        color: "var(--pastel-rose-ink)",
      }}
    >
      <AlertCircle className="h-4 w-4 shrink-0" />
      <span className="min-w-0 flex-1 break-words">{message}</span>
      {onRetry && (
        <button
          type="button"
          onClick={onRetry}
          className="inline-flex shrink-0 items-center gap-1.5 rounded-full border px-3 py-1 text-[12px] font-bold transition-colors"
          style={{
            color: "var(--text-primary)",
            borderColor: "var(--pastel-rose-border)",
            backgroundColor: "var(--bg-elevated)",
          }}
        >
          <RefreshCw className="h-3.5 w-3.5" />
          Retry
        </button>
      )}
      {onDismiss && (
        <button
          type="button"
          onClick={onDismiss}
          aria-label="Dismiss error"
          className="shrink-0 rounded-lg p-1 transition-colors hover:opacity-80"
          style={{ color: "var(--pastel-rose-ink)" }}
        >
          <X className="h-4 w-4" />
        </button>
      )}
    </div>
  );
}
