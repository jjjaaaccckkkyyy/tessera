/**
 * Same-origin OAuth PKCE redirect + Identity OTP / Passkey helpers.
 *
 * Only ephemeral PKCE `code_verifier` and `state` are placed in sessionStorage
 * for the duration of the `/oauth/authorize` -> `/callback` redirect and are
 * deleted immediately upon return. Zero tokens ever touch storage or URLs.
 */

import type {
  OAuthSessionInfo,
  OAuthSessionsResponse,
  OtpStartResponse,
  OtpVerifyResponse,
  ProfileResponse,
  RevokeAllSessionsResponse,
  RevokeSessionResponse,
  TokenResponse,
} from "../types/api";
import {
  base64UrlEncode,
  generatePkceChallenge,
  generateRandomBase64Url,
  getCsrfToken,
} from "./pkce";
import { clearTokens, setTokensFromResponse } from "./tokenStore";

const CLIENT_ID = "tessera-web";
const OAUTH_SCOPES =
  "openid prompts:write tasks:read steering:write outlets:write outlets:read";
const PKCE_VERIFIER_KEY = "tessera_pkce_verifier";
const PKCE_STATE_KEY = "tessera_pkce_state";
const SILENT_REDIRECT_KEY = "tessera_oauth_auto_redirects";
const SILENT_REDIRECT_MAX = 2;
const SILENT_REDIRECT_WINDOW_MS = 15_000;

export type OAuthCallbackResult = { ok: true } | { ok: false; error: string };

let inFlightCallback: Promise<OAuthCallbackResult> | null = null;
let lastCallbackResult: OAuthCallbackResult | null = null;

interface SilentRedirectTracker {
  count: number;
  startedAtMs: number;
}

function readSilentRedirectTracker(): SilentRedirectTracker | null {
  try {
    const raw = sessionStorage.getItem(SILENT_REDIRECT_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<SilentRedirectTracker>;
    if (
      typeof parsed.count === "number" &&
      Number.isFinite(parsed.count) &&
      typeof parsed.startedAtMs === "number" &&
      Number.isFinite(parsed.startedAtMs)
    ) {
      return { count: parsed.count, startedAtMs: parsed.startedAtMs };
    }
    return null;
  } catch {
    return null;
  }
}

export function canAttemptSilentAuthorize(nowMs = Date.now()): boolean {
  const tracker = readSilentRedirectTracker();
  if (!tracker) return true;
  if (nowMs - tracker.startedAtMs > SILENT_REDIRECT_WINDOW_MS) {
    return true;
  }
  return tracker.count < SILENT_REDIRECT_MAX;
}

export function recordSilentAuthorizeAttempt(nowMs = Date.now()): void {
  const tracker = readSilentRedirectTracker();
  const next: SilentRedirectTracker =
    !tracker || nowMs - tracker.startedAtMs > SILENT_REDIRECT_WINDOW_MS
      ? { count: 1, startedAtMs: nowMs }
      : { count: tracker.count + 1, startedAtMs: tracker.startedAtMs };
  try {
    sessionStorage.setItem(SILENT_REDIRECT_KEY, JSON.stringify(next));
  } catch {
    // ignore storage errors
  }
}

export function clearSilentAuthorizeAttempts(): void {
  try {
    sessionStorage.removeItem(SILENT_REDIRECT_KEY);
  } catch {
    // ignore storage errors
  }
}

export function hasPendingOAuthCallback(): boolean {
  return inFlightCallback !== null || lastCallbackResult !== null;
}

export function __resetOAuthFlowForTests(): void {
  inFlightCallback = null;
  lastCallbackResult = null;
}

function getRedirectUri(): string {
  return `${window.location.origin}/callback`;
}

export function isWebAuthnAvailable(): boolean {
  return (
    typeof window !== "undefined" &&
    typeof window.PublicKeyCredential !== "undefined" &&
    typeof navigator !== "undefined" &&
    typeof navigator.credentials !== "undefined" &&
    typeof navigator.credentials.get === "function" &&
    typeof navigator.credentials.create === "function"
  );
}

export async function checkOAuthSession(): Promise<OAuthSessionInfo | null> {
  try {
    const resp = await fetch("/oauth/session", {
      method: "GET",
      credentials: "same-origin",
      cache: "no-store",
    });
    if (resp.status === 401 || !resp.ok) return null;
    const data = (await resp.json()) as OAuthSessionInfo;
    return data.authenticated ? data : null;
  } catch {
    return null;
  }
}

export async function beginAuthorizeRedirect(options?: { silent?: boolean }): Promise<void> {
  lastCallbackResult = null;
  if (!options?.silent) {
    clearSilentAuthorizeAttempts();
  }
  const verifier = generateRandomBase64Url(32);
  const state = generateRandomBase64Url(24);
  const challenge = await generatePkceChallenge(verifier);

  sessionStorage.setItem(PKCE_VERIFIER_KEY, verifier);
  sessionStorage.setItem(PKCE_STATE_KEY, state);

  const params = new URLSearchParams({
    response_type: "code",
    client_id: CLIENT_ID,
    redirect_uri: getRedirectUri(),
    code_challenge: challenge,
    code_challenge_method: "S256",
    scope: OAUTH_SCOPES,
    state,
  });

  window.location.assign(`/oauth/authorize?${params.toString()}`);
}

export function isOAuthCallbackPath(): boolean {
  return window.location.pathname === "/callback";
}

async function runOAuthCallbackExchange(): Promise<OAuthCallbackResult> {
  const params = new URLSearchParams(window.location.search);
  const code = params.get("code");
  const returnedState = params.get("state");
  const oauthError = params.get("error");
  const oauthErrorDesc = params.get("error_description");

  // Always wipe query parameters from the URL immediately.
  window.history.replaceState({}, "", "/");

  const storedVerifier = sessionStorage.getItem(PKCE_VERIFIER_KEY);
  const storedState = sessionStorage.getItem(PKCE_STATE_KEY);
  sessionStorage.removeItem(PKCE_VERIFIER_KEY);
  sessionStorage.removeItem(PKCE_STATE_KEY);

  if (oauthError) {
    return { ok: false, error: oauthErrorDesc || oauthError };
  }
  if (!code || !returnedState) {
    return { ok: false, error: "Missing authorization code in callback." };
  }
  if (!storedVerifier || !storedState || storedState !== returnedState) {
    return { ok: false, error: "Invalid OAuth state. Please sign in again." };
  }

  const body = new URLSearchParams({
    grant_type: "authorization_code",
    client_id: CLIENT_ID,
    redirect_uri: getRedirectUri(),
    code,
    code_verifier: storedVerifier,
  });

  const resp = await fetch("/oauth/token", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: body.toString(),
    credentials: "same-origin",
  });

  if (!resp.ok) {
    const raw = await resp.text().catch(() => "");
    let message = `Token exchange failed (${resp.status})`;
    try {
      const parsed = JSON.parse(raw) as { error_description?: string; error?: string };
      message = parsed.error_description || parsed.error || message;
    } catch {
      // keep default
    }
    return { ok: false, error: message };
  }

  const tokens = (await resp.json()) as TokenResponse;
  setTokensFromResponse(tokens);
  clearSilentAuthorizeAttempts();
  return { ok: true };
}

export async function handleOAuthCallback(): Promise<OAuthCallbackResult> {
  if (inFlightCallback) {
    return inFlightCallback;
  }
  if (lastCallbackResult && !isOAuthCallbackPath()) {
    return lastCallbackResult;
  }
  const promise = runOAuthCallbackExchange()
    .then((result) => {
      lastCallbackResult = result;
      return result;
    })
    .finally(() => {
      inFlightCallback = null;
    });
  inFlightCallback = promise;
  return promise;
}

async function parseJsonError(resp: Response, fallback: string): Promise<string> {
  const text = await resp.text().catch(() => "");
  if (!text) return fallback;
  try {
    const parsed = JSON.parse(text) as {
      message?: string;
      error_description?: string;
      error?: string | { message?: string };
    };
    if (typeof parsed.message === "string") return parsed.message;
    if (typeof parsed.error_description === "string") return parsed.error_description;
    if (typeof parsed.error === "string") return parsed.error;
    if (parsed.error && typeof parsed.error === "object" && typeof parsed.error.message === "string") {
      return parsed.error.message;
    }
  } catch {
    // plain text fallback
  }
  return text.slice(0, 180) || fallback;
}

export async function startEmailOtp(email: string): Promise<OtpStartResponse> {
  const resp = await fetch("/identity/otp/start", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    credentials: "same-origin",
    body: JSON.stringify({ email: email.trim() }),
  });
  if (!resp.ok) {
    throw new Error(await parseJsonError(resp, `Failed to send code (${resp.status})`));
  }
  return (await resp.json()) as OtpStartResponse;
}

export async function verifyEmailOtp(challengeId: string, code: string): Promise<OtpVerifyResponse> {
  const resp = await fetch("/identity/otp/verify", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    credentials: "same-origin",
    body: JSON.stringify({ challengeId, code: code.trim() }),
  });
  if (!resp.ok) {
    throw new Error(await parseJsonError(resp, `Invalid verification code (${resp.status})`));
  }
  return (await resp.json()) as OtpVerifyResponse;
}

function base64UrlToArrayBuffer(b64u: string): ArrayBuffer {
  const padded = b64u.replace(/-/g, "+").replace(/_/g, "/");
  const mod = padded.length % 4;
  const full = mod === 0 ? padded : padded + "=".repeat(4 - mod);
  const binary = atob(full);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes.buffer;
}

function prepareCreationOptions(raw: Record<string, unknown>): PublicKeyCredentialCreationOptions {
  const pk = ((raw.publicKey as Record<string, unknown>) ?? raw) as Record<string, unknown>;
  const user = (pk.user ?? {}) as Record<string, unknown>;
  const exclude = Array.isArray(pk.excludeCredentials) ? pk.excludeCredentials : [];
  return {
    ...(pk as unknown as PublicKeyCredentialCreationOptions),
    challenge: base64UrlToArrayBuffer(String(pk.challenge)),
    user: {
      ...(user as unknown as PublicKeyCredentialUserEntity),
      id: base64UrlToArrayBuffer(String(user.id)),
    },
    excludeCredentials: exclude.map((item) => {
      const rec = item as Record<string, unknown>;
      return {
        ...(rec as unknown as PublicKeyCredentialDescriptor),
        id: base64UrlToArrayBuffer(String(rec.id)),
      };
    }),
  };
}

function prepareRequestOptions(raw: Record<string, unknown>): PublicKeyCredentialRequestOptions {
  const pk = ((raw.publicKey as Record<string, unknown>) ?? raw) as Record<string, unknown>;
  const allow = Array.isArray(pk.allowCredentials) ? pk.allowCredentials : [];
  return {
    ...(pk as unknown as PublicKeyCredentialRequestOptions),
    challenge: base64UrlToArrayBuffer(String(pk.challenge)),
    allowCredentials: allow.map((item) => {
      const rec = item as Record<string, unknown>;
      return {
        ...(rec as unknown as PublicKeyCredentialDescriptor),
        id: base64UrlToArrayBuffer(String(rec.id)),
      };
    }),
  };
}

export async function registerPasskey(
  enrollmentToken: string,
  displayName?: string,
): Promise<void> {
  if (!isWebAuthnAvailable()) {
    throw new Error("Passkeys are not supported in this browser.");
  }
  const startResp = await fetch("/identity/passkey/register/start", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    credentials: "same-origin",
    body: JSON.stringify({
      enrollmentToken,
      ...(displayName?.trim() ? { displayName: displayName.trim() } : {}),
    }),
  });
  if (!startResp.ok) {
    throw new Error(await parseJsonError(startResp, "Failed to start passkey registration"));
  }
  const startData = (await startResp.json()) as {
    challengeId: string;
    options: Record<string, unknown>;
  };

  const cred = (await navigator.credentials.create({
    publicKey: prepareCreationOptions(startData.options),
  })) as PublicKeyCredential | null;

  if (!cred) {
    throw new Error("Passkey registration was cancelled.");
  }

  const response = cred.response as AuthenticatorAttestationResponse;
  const finishBody = {
    challengeId: startData.challengeId,
    credential: {
      id: cred.id,
      rawId: base64UrlEncode(new Uint8Array(cred.rawId)),
      type: cred.type,
      response: {
        attestationObject: base64UrlEncode(new Uint8Array(response.attestationObject)),
        clientDataJSON: base64UrlEncode(new Uint8Array(response.clientDataJSON)),
        ...(typeof response.getTransports === "function"
          ? { transports: response.getTransports() }
          : {}),
      },
      clientExtensionResults: cred.getClientExtensionResults(),
    },
  };

  const finishResp = await fetch("/identity/passkey/register/finish", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    credentials: "same-origin",
    body: JSON.stringify(finishBody),
  });
  if (!finishResp.ok) {
    throw new Error(await parseJsonError(finishResp, "Failed to finish passkey registration"));
  }
}

export async function loginWithPasskey(email: string): Promise<void> {
  if (!isWebAuthnAvailable()) {
    throw new Error("Passkeys are not supported in this browser.");
  }
  const startResp = await fetch("/identity/passkey/login/start", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    credentials: "same-origin",
    body: JSON.stringify({ email: email.trim() }),
  });
  if (!startResp.ok) {
    throw new Error(await parseJsonError(startResp, "Failed to start passkey sign-in"));
  }
  const startData = (await startResp.json()) as {
    challengeId: string;
    options: Record<string, unknown>;
  };

  const cred = (await navigator.credentials.get({
    publicKey: prepareRequestOptions(startData.options),
  })) as PublicKeyCredential | null;

  if (!cred) {
    throw new Error("Passkey sign-in was cancelled.");
  }

  const response = cred.response as AuthenticatorAssertionResponse;
  const finishBody = {
    challengeId: startData.challengeId,
    credential: {
      id: cred.id,
      rawId: base64UrlEncode(new Uint8Array(cred.rawId)),
      type: cred.type,
      response: {
        authenticatorData: base64UrlEncode(new Uint8Array(response.authenticatorData)),
        clientDataJSON: base64UrlEncode(new Uint8Array(response.clientDataJSON)),
        signature: base64UrlEncode(new Uint8Array(response.signature)),
        ...(response.userHandle
          ? { userHandle: base64UrlEncode(new Uint8Array(response.userHandle)) }
          : {}),
      },
      clientExtensionResults: cred.getClientExtensionResults(),
    },
  };

  const finishResp = await fetch("/identity/passkey/login/finish", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    credentials: "same-origin",
    body: JSON.stringify(finishBody),
  });
  if (!finishResp.ok) {
    throw new Error(await parseJsonError(finishResp, "Passkey verification failed"));
  }
}

export async function updateDisplayName(displayName: string | null): Promise<ProfileResponse> {
  const csrf = getCsrfToken();
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
  };
  if (csrf) {
    headers["X-CSRF-Token"] = csrf;
  }
  const resp = await fetch("/identity/profile", {
    method: "PATCH",
    headers,
    credentials: "same-origin",
    body: JSON.stringify({ displayName }),
  });
  if (!resp.ok) {
    throw new Error(await parseJsonError(resp, `Failed to update profile (${resp.status})`));
  }
  return (await resp.json()) as ProfileResponse;
}

export async function listOAuthSessions(): Promise<OAuthSessionsResponse> {
  const resp = await fetch("/oauth/sessions", {
    method: "GET",
    credentials: "same-origin",
    cache: "no-store",
  });
  if (!resp.ok) {
    throw new Error(await parseJsonError(resp, `Failed to load active sessions (${resp.status})`));
  }
  return (await resp.json()) as OAuthSessionsResponse;
}

export async function revokeOAuthSession(familyId: string): Promise<RevokeSessionResponse> {
  const csrf = getCsrfToken();
  const headers: Record<string, string> = {};
  if (csrf) {
    headers["X-CSRF-Token"] = csrf;
  }
  const resp = await fetch(`/oauth/sessions/${encodeURIComponent(familyId)}`, {
    method: "DELETE",
    headers,
    credentials: "same-origin",
  });
  if (!resp.ok) {
    throw new Error(await parseJsonError(resp, `Failed to revoke session (${resp.status})`));
  }
  return (await resp.json()) as RevokeSessionResponse;
}

export async function revokeAllOAuthSessions(): Promise<RevokeAllSessionsResponse> {
  const csrf = getCsrfToken();
  const headers: Record<string, string> = {};
  if (csrf) {
    headers["X-CSRF-Token"] = csrf;
  }
  const resp = await fetch("/oauth/sessions/revoke-all", {
    method: "POST",
    headers,
    credentials: "same-origin",
  });
  if (!resp.ok) {
    throw new Error(
      await parseJsonError(resp, `Failed to sign out all devices (${resp.status})`),
    );
  }
  const data = (await resp.json()) as RevokeAllSessionsResponse;
  lastCallbackResult = null;
  clearSilentAuthorizeAttempts();
  clearTokens();
  return data;
}

export async function logoutSession(): Promise<void> {
  const csrf = getCsrfToken();
  const headers: Record<string, string> = {};
  if (csrf) {
    headers["X-CSRF-Token"] = csrf;
  }
  try {
    await fetch("/oauth/logout", {
      method: "POST",
      headers,
      credentials: "same-origin",
    });
  } finally {
    lastCallbackResult = null;
    clearSilentAuthorizeAttempts();
    clearTokens();
  }
}
