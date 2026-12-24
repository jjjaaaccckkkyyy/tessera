interface BrandMarkProps {
  size?: "sm" | "md" | "lg";
  className?: string;
}

const SIZE_PX: Record<NonNullable<BrandMarkProps["size"]>, number> = {
  sm: 28,
  md: 34,
  lg: 48,
};

export function BrandMark({ size = "md", className = "" }: BrandMarkProps) {
  const px = SIZE_PX[size];
  return (
    <span
      className={`inline-flex shrink-0 items-center justify-center ${className}`}
      style={{ width: px, height: px }}
      aria-hidden="true"
    >
      <svg viewBox="0 0 40 40" width={px} height={px} fill="none">
        <rect x="2" y="2" width="16.5" height="16.5" rx="6" fill="#F06E5B" />
        <rect x="4" y="3.5" width="12.5" height="4" rx="2" fill="#FFFFFF" fillOpacity="0.34" />

        <rect x="21.5" y="2" width="16.5" height="16.5" rx="6" fill="#3C8CE7" />
        <rect x="23.5" y="3.5" width="12.5" height="4" rx="2" fill="#FFFFFF" fillOpacity="0.34" />

        <rect x="2" y="21.5" width="16.5" height="16.5" rx="6" fill="#F2B83A" />
        <rect x="4" y="23" width="12.5" height="4" rx="2" fill="#FFFFFF" fillOpacity="0.38" />

        <rect x="21.5" y="21.5" width="16.5" height="16.5" rx="6" fill="#2FB085" />
        <rect x="23.5" y="23" width="12.5" height="4" rx="2" fill="#FFFFFF" fillOpacity="0.34" />
      </svg>
    </span>
  );
}
