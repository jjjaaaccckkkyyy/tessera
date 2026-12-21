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
      className="relative flex min-h-[100dvh] flex-col items-center justify-center px-4 py-10"
      style={{ backgroundColor: "var(--bg-canvas)", color: "var(--text-primary)" }}
    >
      <button
        type="button"
        onClick={onToggleTheme}
        aria-label={`Switch to ${theme === "dark" ? "light" : "dark"} mode`}
        className="absolute top-4 right-4 inline-flex h-8 w-8 items-center justify-center rounded-lg border transition-colors"
        style={{
          backgroundColor: "var(--bg-surface)",
          borderColor: "var(--border-hairline)",
          color: "var(--text-secondary)",
        }}
      >
        {theme === "dark" ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
      </button>

      <div
        className="w-full max-w-sm rounded-xl border p-6"
        style={{
          backgroundColor: "var(--bg-surface)",
          borderColor: "var(--border-hairline)",
        }}
      >
        <div className="mb-6 flex items-center gap-2.5">
          <div
            className="flex h-8 w-8 items-center justify-center rounded-lg font-mono text-[13px] font-bold"
            style={{ backgroundColor: "var(--accent)", color: "var(--accent-ink)" }}
          >
            T
          </div>
          <div>
            <h1 className="m-0 text-[16px] font-semibold tracking-tight">Tessera</h1>
            <p className="m-0 text-[12px]" style={{ color: "var(--text-muted)" }}>
              Multi-bot workspace
            </p>
          </div>
        </div>

        {error && <ErrorBanner message={error} onDismiss={() => setError(null)} className="mb-4" />}

        {step === "email" && (
          <form onSubmit={(e) => void handleStartOtp(e)} className="space-y-3.5">
            <div>
              <label
                htmlFor="auth-email"
                className="mb-1.5 block text-[12px] font-medium"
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
                className="w-full rounded-lg border px-3 py-2 text-[13.5px] outline-none"
                style={{
                  backgroundColor: "var(--bg-elevated)",
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-primary)",
                }}
              />
            </div>

            <button
              type="submit"
              disabled={busy || !email.trim()}
              className="flex w-full items-center justify-center gap-2 rounded-lg px-3 py-2 text-[13.5px] font-medium transition-opacity disabled:opacity-45"
              style={{ backgroundColor: "var(--accent)", color: "var(--accent-ink)" }}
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
                className="relative px-2 font-mono text-[10.5px]"
                style={{ backgroundColor: "var(--bg-surface)", color: "var(--text-muted)" }}
              >
                or
              </span>
            </div>

            <button
              type="button"
              disabled={busy || !webAuthnReady}
              onClick={() => void handlePasskeyLogin()}
              className="flex w-full items-center justify-center gap-2 rounded-lg border px-3 py-2 text-[13px] font-medium transition-opacity disabled:opacity-40"
              style={{
                backgroundColor: "var(--bg-elevated)",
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
          <form onSubmit={(e) => void handleVerifyOtp(e)} className="space-y-3.5">
            <p className="m-0 text-[12.5px]" style={{ color: "var(--text-secondary)" }}>
              Enter the one-time code sent to <strong style={{ color: "var(--text-primary)" }}>{email}</strong>.
            </p>
            <div>
              <label
                htmlFor="auth-otp"
                className="mb-1.5 block text-[12px] font-medium"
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
                className="w-full rounded-lg border px-3 py-2 font-mono text-[15px] tracking-widest outline-none"
                style={{
                  backgroundColor: "var(--bg-elevated)",
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-primary)",
                }}
              />
            </div>

            <button
              type="submit"
              disabled={busy || !code.trim()}
              className="flex w-full items-center justify-center gap-2 rounded-lg px-3 py-2 text-[13.5px] font-medium transition-opacity disabled:opacity-45"
              style={{ backgroundColor: "var(--accent)", color: "var(--accent-ink)" }}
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
              className="w-full rounded-lg px-3 py-1.5 text-[12.5px]"
              style={{ color: "var(--text-secondary)" }}
            >
              Use a different email
            </button>
          </form>
        )}

        {step === "enroll-passkey" && (
          <div className="space-y-3.5">
            <div>
              <h2 className="m-0 text-[14px] font-semibold">Add a passkey (optional)</h2>
              <p className="mt-1 mb-0 text-[12.5px]" style={{ color: "var(--text-secondary)" }}>
                Sign in faster next time without waiting for an email code.
              </p>
            </div>
            <div>
              <label
                htmlFor="auth-display-name"
                className="mb-1.5 block text-[12px] font-medium"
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
                className="w-full rounded-lg border px-3 py-2 text-[13.5px] outline-none"
                style={{
                  backgroundColor: "var(--bg-elevated)",
                  borderColor: "var(--border-hairline)",
                  color: "var(--text-primary)",
                }}
              />
            </div>
            <button
              type="button"
              disabled={busy}
              onClick={() => void handleRegisterPasskey()}
              className="flex w-full items-center justify-center gap-2 rounded-lg px-3 py-2 text-[13.5px] font-medium transition-opacity disabled:opacity-45"
              style={{ backgroundColor: "var(--accent)", color: "var(--accent-ink)" }}
            >
              <Fingerprint className="h-4 w-4" />
              {busy ? "Registering…" : "Register passkey"}
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => void beginAuthorizeRedirect()}
              className="w-full rounded-lg border px-3 py-2 text-[13px]"
              style={{
                borderColor: "var(--border-hairline)",
                color: "var(--text-secondary)",
              }}
            >
              Skip for now
            </button>
          </div>
        )}

        <p className="mt-5 mb-0 text-center font-mono text-[10.5px]" style={{ color: "var(--text-muted)" }}>
          Same-origin OAuth PKCE · in-memory tokens
        </p>
      </div>
    </div>
  );
}
