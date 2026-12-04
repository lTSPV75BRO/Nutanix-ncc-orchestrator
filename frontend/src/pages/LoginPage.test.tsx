import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { LoginPage, setLoginNotice } from "./LoginPage";
import { isEncryptedBackupName } from "../features/backup/RestoreBackupDialog";

vi.mock("../notify", () => ({
  notify: { success: vi.fn(), error: vi.fn(), warning: vi.fn(), info: vi.fn() },
  notifyError: vi.fn(),
  NotifyBridge: () => null,
}));

type Reply = { status: number; body: unknown; headers?: Record<string, string> };

function mockFetch(route: (url: string, init?: RequestInit) => Reply | undefined) {
  globalThis.fetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    const r = route(url, init) ?? { status: 200, body: { success: true, data: { status: "ok", version: "2.2.1" } } };
    return {
      ok: r.status >= 200 && r.status < 300,
      status: r.status,
      statusText: "",
      headers: new Headers({ "content-type": "application/json", ...(r.headers ?? {}) }),
      json: async () => r.body,
      text: async () => JSON.stringify(r.body),
    } as Response;
  }) as unknown as typeof fetch;
}

function renderLogin(props: Partial<Parameters<typeof LoginPage>[0]> = {}) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <LoginPage localEnabled samlEnabled={false} bootstrapPending={false} onSuccess={vi.fn()} {...props} />
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  mockFetch(() => undefined);
  window.sessionStorage.clear();
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("LoginPage", () => {
  // Regression: the form was rendered only with local accounts, so a
  // directory-only (AD/LDAP) install offered no way to sign in.
  it("shows the password form for directory-only installs", () => {
    renderLogin({ localEnabled: false, ldapEnabled: true });
    expect(screen.getByLabelText("Username")).toBeInTheDocument();
    expect(screen.getByText(/Directory users/)).toBeInTheDocument();
  });

  it("offers OpenID Connect sign-in with the provider's name", () => {
    renderLogin({ localEnabled: false, oidcEnabled: true, oidcLabel: "Microsoft" });
    expect(screen.getByRole("button", { name: /Sign in with Microsoft/ })).toBeInTheDocument();
    expect(screen.queryByText("No sign-in method is configured")).not.toBeInTheDocument();
  });

  it("names the SAML provider on its button when set", () => {
    renderLogin({ localEnabled: false, oidcEnabled: true, oidcLabel: "Microsoft", samlEnabled: true, samlLabel: "Okta" });
    expect(screen.getByRole("button", { name: /Sign in with Okta/ })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Sign in with Microsoft/ })).toBeInTheDocument();
  });

  it("keeps the plain SAML wording without a name", () => {
    renderLogin({ localEnabled: false, oidcEnabled: true, samlEnabled: true });
    expect(screen.getByRole("button", { name: /Sign in with SAML/ })).toBeInTheDocument();
  });

  it("explains a failed single sign-on and clears it from the address bar", () => {
    window.history.replaceState(null, "", "/?sso_error=no_role");
    renderLogin({ oidcEnabled: true });
    expect(screen.getByText(/not in a group that has access/)).toBeInTheDocument();
    expect(window.location.search).toBe("");
  });

  it("warns when Caps Lock is on", () => {
    renderLogin();
    const pw = screen.getByLabelText("Password");
    fireEvent.keyUp(pw, { key: "A", modifierCapsLock: true });
    expect(screen.getByText("Caps Lock is on")).toBeInTheDocument();
  });

  it("shows a lockout as a warning with the server's message", async () => {
    mockFetch((url) =>
      url.includes("/auth/login")
        ? { status: 429, body: { success: false, error: "too many failed sign-in attempts; try again in about 60s." } }
        : undefined,
    );
    renderLogin();
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "admin" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "nope" } });
    fireEvent.click(screen.getByRole("button", { name: /Sign in/ }));
    expect(await screen.findByText("Too many attempts")).toBeInTheDocument();
    expect(screen.getByText(/try again in about 60s/)).toBeInTheDocument();
  });

  describe("with a retry time from the server", () => {
    // Fake only the clock and intervals; promises and waitFor use real timeouts.
    beforeEach(() => {
      vi.useFakeTimers({ toFake: ["Date", "setInterval", "clearInterval"] });
    });
    afterEach(() => {
      vi.useRealTimers();
    });
    const tick = (ms: number) =>
      act(() => {
        vi.advanceTimersByTime(ms);
      });

    it("counts down a lockout, keeps Sign in disabled, then re-enables it", async () => {
      mockFetch((url) =>
        url.includes("/auth/login")
          ? {
              status: 429,
              body: {
                success: false,
                error: "too many failed sign-in attempts; try again in about 42s.",
                retry_after_seconds: 42,
              },
            }
          : undefined,
      );
      renderLogin();
      fireEvent.change(screen.getByLabelText("Username"), { target: { value: "someone" } });
      fireEvent.change(screen.getByLabelText("Password"), { target: { value: "nope" } });
      fireEvent.click(screen.getByRole("button", { name: /Sign in/ }));
      expect(await screen.findByText("Too many attempts")).toBeInTheDocument();
      expect(screen.getByRole("timer")).toHaveTextContent("0:42");
      const signIn = screen.getByRole("button", { name: /Sign in/ });
      await waitFor(() => expect(signIn).toBeDisabled());
      // No account details: the page shows its own generic text, not counts.
      expect(screen.queryByText(/about 42s/)).not.toBeInTheDocument();

      tick(12_000);
      expect(screen.getByRole("timer")).toHaveTextContent("0:30");
      // Enter does not send another attempt while paused.
      fireEvent.keyDown(screen.getByLabelText("Password"), { key: "Enter", code: "Enter", keyCode: 13 });
      const logins = () => vi.mocked(globalThis.fetch).mock.calls.filter(([u]) => String(u).includes("/auth/login"));
      expect(logins()).toHaveLength(1);

      tick(30_000);
      await waitFor(() => expect(screen.getByRole("button", { name: /Sign in/ })).toBeEnabled());
      expect(screen.queryByText("Too many attempts")).not.toBeInTheDocument();
    });

    it("uses the Retry-After header when the body has no retry time (per-client rate limit)", async () => {
      mockFetch((url) =>
        url.includes("/auth/login")
          ? { status: 429, body: { success: false, error: "rate limit exceeded" }, headers: { "Retry-After": "75" } }
          : undefined,
      );
      renderLogin();
      fireEvent.change(screen.getByLabelText("Username"), { target: { value: "someone" } });
      fireEvent.change(screen.getByLabelText("Password"), { target: { value: "nope" } });
      fireEvent.click(screen.getByRole("button", { name: /Sign in/ }));
      expect(await screen.findByRole("timer")).toHaveTextContent("1:15");
      expect(screen.queryByText(/rate limit exceeded/)).not.toBeInTheDocument();
    });

    it("counts down a rate-limited password reset request", async () => {
      mockFetch((url) =>
        url.includes("/auth/forgot-password")
          ? { status: 429, body: { success: false, error: "rate limit exceeded", retry_after_seconds: 20 } }
          : undefined,
      );
      renderLogin();
      fireEvent.click(screen.getByRole("button", { name: /Forgot password/ }));
      fireEvent.change(within(await screen.findByRole("dialog")).getByRole("textbox"), { target: { value: "someone" } });
      fireEvent.click(screen.getByRole("button", { name: /Send request/ }));
      expect(await screen.findByText("Too many requests")).toBeInTheDocument();
      expect(screen.getByRole("timer")).toHaveTextContent("0:20");
      await waitFor(() => expect(screen.getByRole("button", { name: /Send request/ })).toBeDisabled());
      tick(20_000);
      await waitFor(() => expect(screen.getByRole("button", { name: /Send request/ })).toBeEnabled());
      expect(screen.queryByText("Too many requests")).not.toBeInTheDocument();
    });
  });

  it("shows a one-shot notice left by the app (e.g. session ended)", () => {
    setLoginNotice({ type: "warning", text: "Your session ended." });
    renderLogin();
    expect(screen.getByText("Your session ended.")).toBeInTheDocument();
    cleanup();
    renderLogin();
    expect(screen.queryByText("Your session ended.")).not.toBeInTheDocument();
  });

  it("offers restore on a new install and accepts encrypted backups with a passphrase", async () => {
    renderLogin({ bootstrapPending: true });
    fireEvent.click(screen.getByRole("button", { name: /Restore from a backup/ }));
    expect(await screen.findByLabelText("Backup passphrase")).toBeInTheDocument();
    const input = document.querySelector('input[type="file"]') as HTMLInputElement;
    expect(input.accept).toContain(".enc");
  });
});

describe("isEncryptedBackupName", () => {
  it("recognises sealed archives", () => {
    expect(isEncryptedBackupName("manual-20261026T000000Z.tar.gz.enc")).toBe(true);
    expect(isEncryptedBackupName("ncc-backup.tar.gz")).toBe(false);
  });
});

describe("LoginPage sign-in", () => {
  it("calls onSuccess after a successful login", async () => {
    mockFetch((url) => (url.includes("/auth/login") ? { status: 200, body: { success: true, data: { username: "admin" } } } : undefined));
    const onSuccess = vi.fn();
    renderLogin({ onSuccess });
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "admin" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "right-password" } });
    fireEvent.click(screen.getByRole("button", { name: /Sign in/ }));
    await waitFor(() => expect(onSuccess).toHaveBeenCalled());
  });

  it("signs in once when Enter is pressed with SAML and OIDC buttons on the page", async () => {
    mockFetch((url) => (url.includes("/auth/login") ? { status: 200, body: { success: true, data: { username: "admin" } } } : undefined));
    const onSuccess = vi.fn();
    renderLogin({ onSuccess, samlEnabled: true, oidcEnabled: true });
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "admin" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "right-password" } });
    fireEvent.keyDown(screen.getByLabelText("Password"), { key: "Enter", code: "Enter", keyCode: 13 });
    await waitFor(() => expect(onSuccess).toHaveBeenCalledTimes(1));
    const logins = vi.mocked(globalThis.fetch).mock.calls.filter(([u]) => String(u).includes("/auth/login"));
    expect(logins).toHaveLength(1);
  });
});
