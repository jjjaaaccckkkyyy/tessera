import { useState, type FormEvent } from "react";
import { Fingerprint, KeyRound, Mail, Moon, Sun } from "lucide-react";
import {
  beginAuthorizeRedirect,
  isWebAuthnAvailable,
  loginWithPasskey,
  registerPasskey,
  startEmailOtp,
  verifyEmailOtp,
} from "../auth/oauthFlow";
import { BrandMark } from "./BrandMark";
import { ErrorBanner } from "./ErrorBanner";

interface AuthScreenProps {
  initialError?: string | null;
  theme: "dark" | "light";
  onToggleTheme: () => void;
}

type Step = "email" | "otp" | "enroll-passkey";

export function AuthScreen({ initialError = null, theme, onToggleTheme }: AuthScreenProps) {
  const [step, setStep] = useState<Step>("email");
  const [email, setEmail] = useState("");
  const [code, setCode] = useState("");
  const [challengeId, setChallengeId] = useState("");
  const [enrollmentToken, setEnrollmentToken] = useState<string | null>(null);
  const [displayName, setDisplayName] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(initialError);

  const webAuthnReady = isWebAuthnAvailable();

  const handleStartOtp = async (e: FormEvent) => {
    e.preventDefault();
    if (!email.trim()) return;
    setError(null);
    setBusy(true);
    try {
      const res = await startEmailOtp(email);
      setChallengeId(res.challengeId);
      setStep("otp");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Could not send verification code.");
    } finally {
      setBusy(false);
    }
  };

  const handleVerifyOtp = async (e: FormEvent) => {
    e.preventDefault();
    if (!code.trim() || !challengeId) return;
    setError(null);
    setBusy(true);
    try {
      const res = await verifyEmailOtp(challengeId, code);
      if (res.enrollmentToken && webAuthnReady) {
        setEnrollmentToken(res.enrollmentToken);
        setStep("enroll-passkey");
      } else {
        await beginAuthorizeRedirect();
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : "Verification failed.");
    } finally {
      setBusy(false);
    }
  };

  const handlePasskeyLogin = async () => {
    if (!email.trim()) {
      setError("Enter your email address first to sign in with a passkey.");
      return;
    }
    setError(null);
    setBusy(true);
    try {
      await loginWithPasskey(email);
      await beginAuthorizeRedirect();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Passkey sign-in failed.");
    } finally {
      setBusy(false);
    }
  };

  const handleRegisterPasskey = async () => {
    if (!enrollmentToken) {
      await beginAuthorizeRedirect();
      return;
    }
    setError(null);
    setBusy(true);
    try {
      await registerPasskey(enrollmentToken, displayName);
      await beginAuthorizeRedirect();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Could not register passkey.");
    } finally {
      setBusy(false);
    }
  };

  return (
    <div
      className="auth-backdrop relative flex min-h-[100dvh] flex-col items-center justify-center overflow-hidden px-4 py-12"
      style={{ color: "var(--text-primary)" }}
    >
      <button
        type="button"
        onClick={onToggleTheme}
        aria-label={`Switch to ${theme === "dark" ? "light" : "dark"} mode`}
        className="pixar-btn absolute top-5 right-5 z-10 inline-flex h-10 w-10 items-center justify-center rounded-full border"
        style={{
          backgroundColor: "var(--bg-elevated)",
          borderColor: "var(--border-hairline)",
          color: "var(--text-secondary)",
          boxShadow: "var(--shadow-card)",
        }}
      >
        {theme === "dark" ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
      </button>

      {/* Soft modeled ambient pebbles kept clear of corners and controls */}
      <svg
        aria-hidden="true"
        className="pointer-events-none fixed bottom-10 left-10 hidden h-44 w-44 sm:block"
        viewBox="0 0 180 180"
        fill="none"
      >
        <defs>
          <filter id="pebbleShadowL" x="-20%" y="-20%" width="140%" height="140%">
            <feDropShadow dx="0" dy="8" stdDeviation="8" floodColor="#4A3422" floodOpacity="0.09" />
          </filter>
        </defs>
        <g filter="url(#pebbleShadowL)">
          <rect x="16" y="74" width="60" height="60" rx="20" fill="var(--pastel-coral-border)" />
          <rect x="24" y="81" width="44" height="10" rx="5" fill="#FFFFFF" fillOpacity="0.45" />
          <rect x="92" y="106" width="44" height="44" rx="15" fill="var(--pastel-butter-border)" />
          <rect x="98" y="111" width="32" height="7" rx="3.5" fill="#FFFFFF" fillOpacity="0.45" />
          <rect x="52" y="18" width="40" height="40" rx="14" fill="var(--pastel-lavender-border)" />
          <rect x="58" y="23" width="28" height="7" rx="3.5" fill="#FFFFFF" fillOpacity="0.45" />
        </g>
      </svg>
      <svg
        aria-hidden="true"
        className="pointer-events-none fixed right-16 bottom-12 hidden h-36 w-36 sm:block"
        viewBox="0 0 150 150"
        fill="none"
      >
        <defs>
          <filter id="pebbleShadowR" x="-20%" y="-20%" width="140%" height="140%">
            <feDropShadow dx="0" dy="8" stdDeviation="8" floodColor="#4A3422" floodOpacity="0.09" />
          </filter>
        </defs>
        <g filter="url(#pebbleShadowR)">
          <rect x="64" y="54" width="58" height="58" rx="19" fill="var(--pastel-sky-border)" />
          <rect x="72" y="61" width="42" height="10" rx="5" fill="#FFFFFF" fillOpacity="0.48" />
          <rect x="18" y="24" width="38" height="38" rx="13" fill="var(--pastel-mint-border)" />
          <rect x="24" y="29" width="26" height="6" rx="3" fill="#FFFFFF" fillOpacity="0.48" />
        </g>
      </svg>

      <div
        className="relative z-10 w-full max-w-[400px] rounded-[32px] border p-8 sm:p-9"
        style={{
          backgroundColor: "var(--bg-elevated)",
          borderColor: "var(--border-hairline)",
          boxShadow: "var(--shadow-float)",
        }}
      >
        <div className="mb-7 flex flex-col items-center text-center">
          <BrandMark size="lg" className="mb-4" />
          <h1 className="font-display m-0 text-[26px] leading-tight font-semibold tracking-tight">
            Welcome to Tessera
          </h1>
          <p className="mt-1.5 mb-0 text-[15px]" style={{ color: "var(--text-secondary)" }}>
            Your team of helpful AI companions
          </p>
        </div>

        {error && <ErrorBanner message={error} onDismiss={() => setError(null)} className="mb-5" />}

        {step === "email" && (
          <form onSubmit={(e) => void handleStartOtp(e)} className="space-y-4">
            <div>
              <label
                htmlFor="auth-email"
                className="mb-1.5 block text-[13px] font-bold"
                style={{ color: "var(--text-secondary)" }}
              >
                Email address
              </label>
              <input
                id="auth-email"
                type="email"
                required
                autoFocus
                autoComplete="email"
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                placeholder="you@example.com"
                className="w-full rounded-2xl border px-4 py-3 text-[15px] transition-shadow outline-none"
                style={{
                  backgroundColor: "var(--bg-canvas)",
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-primary)",
                }}
              />
            </div>

            <button
              type="submit"
              disabled={busy}
              className="pixar-btn pixar-primary flex w-full items-center justify-center gap-2 rounded-full px-4 py-3 text-[15px] font-bold disabled:opacity-60"
            >
              <Mail className="h-4 w-4" />
              {busy ? "Sending code…" : "Continue with email"}
            </button>

            <div className="relative py-1 text-center">
              <div
                className="absolute inset-x-0 top-1/2 h-px"
                style={{ backgroundColor: "var(--border-hairline)" }}
              />
              <span
                className="relative px-3 text-[12px] font-semibold"
                style={{ backgroundColor: "var(--bg-elevated)", color: "var(--text-muted)" }}
              >
                or
              </span>
            </div>

            <button
              type="button"
              disabled={busy || !webAuthnReady}
              onClick={() => void handlePasskeyLogin()}
              className="pixar-btn flex w-full items-center justify-center gap-2 rounded-full border px-4 py-2.5 text-[14px] font-bold disabled:opacity-55"
              style={{
                backgroundColor: "var(--bg-surface)",
                borderColor: "var(--border-hairline)",
                color: "var(--text-primary)",
              }}
            >
              <Fingerprint className="h-4 w-4" />
              {webAuthnReady ? "Sign in with passkey" : "Passkeys unavailable"}
            </button>
          </form>
        )}

        {step === "otp" && (
          <form onSubmit={(e) => void handleVerifyOtp(e)} className="space-y-4">
            <p className="m-0 text-center text-[14px]" style={{ color: "var(--text-secondary)" }}>
              Enter the code sent to{" "}
              <strong style={{ color: "var(--text-primary)" }}>{email}</strong>.
            </p>
            <div>
              <label
                htmlFor="auth-otp"
                className="mb-1.5 block text-[13px] font-bold"
                style={{ color: "var(--text-secondary)" }}
              >
                Verification code
              </label>
              <input
                id="auth-otp"
                type="text"
                inputMode="numeric"
                autoComplete="one-time-code"
                required
                autoFocus
                value={code}
                onChange={(e) => setCode(e.target.value)}
                placeholder="123456"
                className="w-full rounded-2xl border px-4 py-3 text-center font-mono text-[18px] tracking-[0.25em] outline-none"
                style={{
                  backgroundColor: "var(--bg-canvas)",
                  borderColor: "var(--border-strong)",
                  color: "var(--text-primary)",
                }}
              />
            </div>

            <button
              type="submit"
              disabled={busy}
              className="pixar-btn pixar-primary flex w-full items-center justify-center gap-2 rounded-full px-4 py-3 text-[15px] font-bold disabled:opacity-60"
            >
              <KeyRound className="h-4 w-4" />
              {busy ? "Verifying…" : "Verify and continue"}
            </button>

            <button
              type="button"
              onClick={() => {
                setStep("email");
                setCode("");
                setError(null);
              }}
              className="w-full rounded-full px-3 py-2 text-[13px] font-semibold"
              style={{ color: "var(--text-secondary)" }}
            >
              Use a different email
            </button>
          </form>
        )}

        {step === "enroll-passkey" && (
          <div className="space-y-4">
            <div className="text-center">
              <h2 className="font-display m-0 text-[18px] font-semibold">Add a passkey</h2>
              <p className="mt-1 mb-0 text-[14px]" style={{ color: "var(--text-secondary)" }}>
                Sign in faster next time without waiting for an email code.
              </p>
            </div>
            <div>
              <label
                htmlFor="auth-display-name"
                className="mb-1.5 block text-[13px] font-bold"
                style={{ color: "var(--text-secondary)" }}
              >
                Display name (optional)
              </label>
              <input
                id="auth-display-name"
                type="text"
                value={displayName}
                onChange={(e) => setDisplayName(e.target.value)}
                placeholder="Alex"
                className="w-full rounded-2xl border px-4 py-3 text-[15px] outline-none"
                style={{
                  backgroundColor: "var(--bg-canvas)",
                  borderColor: "var(--border-strong)",
                  color: "var(--text-primary)",
                }}
              />
            </div>
            <button
              type="button"
              disabled={busy}
              onClick={() => void handleRegisterPasskey()}
              className="pixar-btn pixar-primary flex w-full items-center justify-center gap-2 rounded-full px-4 py-3 text-[15px] font-bold disabled:opacity-60"
            >
              <Fingerprint className="h-4 w-4" />
              {busy ? "Registering…" : "Register passkey"}
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => void beginAuthorizeRedirect()}
              className="pixar-btn w-full rounded-full border px-4 py-2.5 text-[14px] font-bold"
              style={{
                borderColor: "var(--border-hairline)",
                backgroundColor: "var(--bg-surface)",
                color: "var(--text-secondary)",
              }}
            >
              Skip for now
            </button>
          </div>
        )}
      </div>
    </div>
  );
}
