import { botInitials } from "../utils/format";

interface BotAvatarProps {
  name: string;
  color?: string;
  size?: "xs" | "sm" | "md" | "lg";
  running?: boolean;
  className?: string;
}

const SIZE_CLASSES: Record<NonNullable<BotAvatarProps["size"]>, string> = {
  xs: "w-5 h-5 text-[10px] rounded-[5px]",
  sm: "w-6 h-6 text-[10px] rounded-[6px]",
  md: "w-7 h-7 text-[11px] rounded-[7px]",
  lg: "w-9 h-9 text-[12px] rounded-[9px]",
};

export function BotAvatar({
  name,
  color = "#6366f1",
  size = "md",
  running = false,
  className = "",
}: BotAvatarProps) {
  return (
    <span
      className={`relative inline-flex shrink-0 items-center justify-center font-mono font-semibold text-white select-none ${SIZE_CLASSES[size]} ${className}`}
      style={{ backgroundColor: color || "#6366f1" }}
      aria-hidden="true"
    >
      {botInitials(name)}
      {running && (
        <span
          className="absolute -right-0.5 -bottom-0.5 h-2.5 w-2.5 rounded-full border-2"
          style={{
            backgroundColor: "var(--status-live)",
            borderColor: "var(--bg-surface)",
          }}
        />
      )}
    </span>
  );
}
