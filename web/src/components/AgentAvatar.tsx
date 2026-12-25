import { agentInitials } from "../utils/format";

interface AgentAvatarProps {
  name: string;
  color?: string;
  size?: "2xs" | "xs" | "sm" | "md" | "lg";
  running?: boolean;
  className?: string;
}

const SIZE_CLASSES: Record<NonNullable<AgentAvatarProps["size"]>, string> = {
  "2xs": "w-6 h-6 text-[10px] rounded-[30%]",
  xs: "w-7 h-7 text-[11px] rounded-[30%]",
  sm: "w-8 h-8 text-[12px] rounded-[30%]",
  md: "w-9 h-9 text-[13px] rounded-[30%]",
  lg: "w-14 h-14 text-[20px] rounded-[30%]",
};

function darkInkForHex(hex: string): string {
  const clean = hex.replace("#", "");
  if (clean.length !== 6) return "#FFFFFF";
  const r = parseInt(clean.slice(0, 2), 16) / 255;
  const g = parseInt(clean.slice(2, 4), 16) / 255;
  const b = parseInt(clean.slice(4, 6), 16) / 255;
  const lin = (v: number) => (v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4);
  const lum = 0.2126 * lin(r) + 0.7152 * lin(g) + 0.0722 * lin(b);
  return lum > 0.36 ? "#2D2438" : "#FFFFFF";
}

function shadeHex(hex: string, amount: number): string {
  const clean = hex.replace("#", "");
  if (clean.length !== 6) return hex;
  const clamp = (n: number) => Math.max(0, Math.min(255, Math.round(n)));
  const r = clamp(parseInt(clean.slice(0, 2), 16) * (1 - amount));
  const g = clamp(parseInt(clean.slice(2, 4), 16) * (1 - amount));
  const b = clamp(parseInt(clean.slice(4, 6), 16) * (1 - amount));
  return `#${[r, g, b].map((c) => c.toString(16).padStart(2, "0")).join("")}`;
}

export function AgentAvatar({
  name,
  color = "#3C8CE7",
  size = "md",
  running = false,
  className = "",
}: AgentAvatarProps) {
  const baseColor = color || "#3C8CE7";
  const bottomColor = shadeHex(baseColor, 0.24);
  const textColor = darkInkForHex(baseColor);

  return (
    <span
      className={`font-display relative inline-flex shrink-0 items-center justify-center font-semibold tracking-tight select-none ${SIZE_CLASSES[size]} ${className}`}
      style={{
        backgroundColor: bottomColor,
        backgroundImage: `linear-gradient(155deg, ${baseColor} 0%, ${bottomColor} 100%)`,
        color: textColor,
        boxShadow: "var(--shadow-avatar)",
      }}
      aria-hidden="true"
    >
      {agentInitials(name)}
      {running && (
        <span
          className="absolute -right-1 -bottom-1 h-3 w-3 rounded-full border-2"
          style={{
            backgroundColor: "var(--status-live)",
            borderColor: "var(--bg-surface)",
          }}
        />
      )}
    </span>
  );
}
