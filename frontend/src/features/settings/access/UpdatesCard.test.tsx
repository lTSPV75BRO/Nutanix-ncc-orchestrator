import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router";
import { afterEach, describe, expect, it, vi } from "vitest";
import { api } from "../../../api/client";
import type { ComponentsData, UpdateStatus, UpgradeJob } from "../../../api/types";
import { UpdatesCard } from "./UpdatesCard";

function wrap() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <MemoryRouter>
        <UpdatesCard />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

const COMPONENTS: ComponentsData = {
  components: {
    orchestrator: { status: "ok", version: "2.4.0" },
    "api-server": { status: "ok", version: "2.4.0" },
    "ui-server": { status: "ok", version: "2.4.0" },
    consistent: true,
  },
};

const BASE: UpdateStatus = {
  current_version: "2.4.0",
  latest_version: "2.4.1",
  update_available: true,
  supported: true,
  supervised_upgrades: true,
  checked_at: "2026-12-01T08:00:00Z",
  job: { in_progress: false, phase: "idle" },
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe("UpdatesCard", () => {
  it("offers the newer release found by the daily lookup", async () => {
    vi.spyOn(api, "updateStatus").mockResolvedValue(BASE);
    vi.spyOn(api, "components").mockResolvedValue(COMPONENTS);
    wrap();
    expect(await screen.findByText("Update available: v2.4.1")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Back up and update/ })).toBeInTheDocument();
    expect(await screen.findByText("Orchestrator, API server and UI server on v2.4.0")).toBeInTheDocument();
  });

  it("shows one update while the helper runs: no offer, the steps instead", async () => {
    const job: UpgradeJob = {
      id: "20261201T100000Z",
      phase: "swapping",
      runner: "helper",
      action: "upgrade",
      from_version: "2.4.0",
      to_version: "2.4.1",
      message: "Installing v2.4.1",
      started_at: "2026-12-01T10:00:10Z",
      updated_at: "2026-12-01T10:00:10Z",
    };
    vi.spyOn(api, "updateStatus").mockResolvedValue({
      ...BASE,
      job: { in_progress: false, phase: "supervised", request_id: job.id, started_at: "2026-12-01T10:00:00Z" },
      upgrade: job,
    });
    vi.spyOn(api, "components").mockResolvedValue(COMPONENTS);
    wrap();
    expect(await screen.findByText("Update in progress")).toBeInTheDocument();
    expect(screen.getByText("Installing v2.4.1")).toBeInTheDocument();
    expect(screen.queryByText("Update available: v2.4.1")).toBeNull();
    expect(screen.getByRole("button", { name: /Check for updates/ })).toBeDisabled();
  });

  it("follows the hand-over before the helper reports", async () => {
    vi.spyOn(api, "updateStatus").mockResolvedValue({
      ...BASE,
      job: { in_progress: false, phase: "supervised", request_id: "x", message: "Backup saved. Handing the update over…", started_at: new Date().toISOString() },
    });
    vi.spyOn(api, "components").mockResolvedValue(COMPONENTS);
    wrap();
    expect(await screen.findByText("Backup saved. Handing the update over…")).toBeInTheDocument();
    expect(screen.queryByText(/Update available/)).toBeNull();
  });

  it("lists the programs when their versions differ", async () => {
    vi.spyOn(api, "updateStatus").mockResolvedValue({ ...BASE, update_available: false, latest_version: "2.4.0" });
    vi.spyOn(api, "components").mockResolvedValue({
      components: { ...COMPONENTS.components, "ui-server": { status: "ok", version: "2.3.0" }, consistent: false, message: "ui-server is on 2.3.0" },
    });
    wrap();
    expect(await screen.findByText("Installed components are out of sync")).toBeInTheDocument();
    expect(screen.getByText("ui-server v2.3.0")).toBeInTheDocument();
    await waitFor(() => expect(screen.getByText("You're on the latest release")).toBeInTheDocument());
  });

  it("says when the update finished on the new version, then reloads", async () => {
    const job: UpgradeJob = { id: "u1", phase: "checking", runner: "helper", action: "upgrade", from_version: "2.4.0", to_version: "2.4.1", started_at: "2026-12-01T10:00:00Z", updated_at: "2026-12-01T10:00:00Z" };
    vi.spyOn(api, "updateStatus")
      .mockResolvedValueOnce({ ...BASE, job: { in_progress: false, phase: "supervised", request_id: "u1" }, upgrade: job })
      .mockResolvedValue({ ...BASE, current_version: "2.4.1", update_available: false, upgrade: { ...job, phase: "done", message: "Upgraded to v2.4.1" } });
    vi.spyOn(api, "components").mockResolvedValue(COMPONENTS);
    wrap();
    expect(await screen.findByText("Update in progress")).toBeInTheDocument();
    expect(await screen.findByText("Updated to v2.4.1", {}, { timeout: 5000 })).toBeInTheDocument();
  }, 10_000);
});
