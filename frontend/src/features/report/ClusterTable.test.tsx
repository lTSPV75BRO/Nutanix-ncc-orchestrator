import type { ReactNode } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render as rtlRender, screen, within } from "@testing-library/react";
import { MemoryRouter } from "react-router";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { ClusterTable } from "./ClusterTable";

// The alert drawer loads lifecycle history through React Query, and cluster
// names link to the cluster page.
function render(ui: ReactNode) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return rtlRender(
    <MemoryRouter>
      <QueryClientProvider client={client}>{ui}</QueryClientProvider>
    </MemoryRouter>,
  );
}

// antd picks the phone layout from matchMedia breakpoints. The shared jsdom
// stub matches nothing (every breakpoint off, i.e. a phone), so these tests
// answer min-width/max-width queries against a chosen viewport width.
let viewportWidth = 1280;
const realMatchMedia = window.matchMedia;
function widthMatchMedia(query: string): MediaQueryList {
  const min = /min-width:\s*(\d+)px/.exec(query);
  const max = /max-width:\s*(\d+(?:\.\d+)?)px/.exec(query);
  const matches = (!min || viewportWidth >= Number(min[1])) && (!max || viewportWidth <= Number(max[1]));
  return {
    media: query,
    matches,
    onchange: null,
    addListener: () => {},
    removeListener: () => {},
    addEventListener: () => {},
    removeEventListener: () => {},
    dispatchEvent: () => false,
  };
}
beforeEach(() => {
  viewportWidth = 1280;
  window.matchMedia = widthMatchMedia;
});
afterEach(() => {
  window.matchMedia = realMatchMedia;
});

const baseProps = {
  checksSnapshot: [],
  filterText: "",
  selectedClusters: [],
  clusterNameMap: {},
  severityFilters: [] as Array<"FAIL" | "WARN" | "ERR" | "INFO">,
  pcResolvedFilter: "No" as const,
  compareMode: "all" as const,
};

describe("ClusterTable alert sources", () => {
  afterEach(() => {
    cleanup();
    try {
      window.localStorage?.clear();
    } catch {
      // jsdom in this environment does not always provide localStorage
    }
    document.documentElement.classList.remove("alerts-expanded");
  });

  it("renders the restored NCC table layout", () => {
    render(
      <ClusterTable
        {...baseProps}
        aggRows={[{ cluster: "ncc-a", check: "NCC finding", severity: "INFO" }]}
        pcAlerts={[{ cluster: "pc-a", title: "PC finding", severity: "FAIL", resolved: false }]}
        alertSource="NCC"
      />,
    );

    expect(screen.getByText("NCC finding")).toBeInTheDocument();
    expect(screen.queryByText("PC finding")).not.toBeInTheDocument();
    expect(screen.getByText("Finding")).toBeInTheDocument();
    expect(screen.queryByText("Source")).not.toBeInTheDocument();
  });

  it("says Prism Central has nothing open instead of blaming filters", () => {
    render(<ClusterTable {...baseProps} alertSource="PC" pcAlerts={[]} />);
    expect(screen.getByText("Prism Central reports no alerts")).toBeInTheDocument();
    expect(screen.queryByText("No findings match the current filters")).not.toBeInTheDocument();
  });

  it("filters rows by the selected source", () => {
    render(
      <ClusterTable
        {...baseProps}
        aggRows={[{ cluster: "ncc-a", check: "NCC finding", severity: "INFO" }]}
        pcAlerts={[{ cluster: "pc-a", title: "PC finding", severity: "FAIL", resolved: false }]}
        alertSource="PC"
      />,
    );

    expect(screen.queryByText("NCC finding")).not.toBeInTheDocument();
    expect(screen.getByText("PC finding")).toBeInTheDocument();
    expect(screen.getByText("Title")).toBeInTheDocument();
    expect(screen.getByText("Entity name")).toBeInTheDocument();
    expect(screen.getByText("Last occurred")).toBeInTheDocument();
    expect(screen.getByText("Status")).toBeInTheDocument();
    // Below 1600px these two live only in the details drawer, so the table
    // fits a 14" laptop without scrolling sideways.
    expect(screen.queryByText("Entity type")).not.toBeInTheDocument();
    expect(screen.queryByText("Impact type")).not.toBeInTheDocument();
  });

  it("sizes the virtual alerts table from the host instead of a fixed 620px pane", () => {
    render(
      <ClusterTable
        {...baseProps}
        aggRows={[{ cluster: "ncc-a", check: "NCC finding", severity: "INFO" }]}
        alertSource="NCC"
      />,
    );

    const host = document.querySelector(".alerts-table-host");
    expect(host).toBeTruthy();
    const y = Number(host?.getAttribute("data-scroll-y"));
    expect(Number.isFinite(y)).toBe(true);
    expect(y).toBeGreaterThanOrEqual(240);
  });

  it("renders alert pagination outside the clipping table host", () => {
    render(
      <ClusterTable
        {...baseProps}
        aggRows={Array.from({ length: 120 }, (_, i) => ({
          cluster: `ncc-${i}`,
          check: `NCC finding ${i}`,
          severity: "INFO",
        }))}
        alertSource="NCC"
      />,
    );

    const pager = document.querySelector(".alerts-pagination");
    expect(pager).toBeTruthy();
    expect(pager?.closest(".alerts-table-host")).toBeNull();
    expect(screen.getByText(/1–100 of 120/)).toBeInTheDocument();
  });

  it("shows the next slice of alerts when the page changes", () => {
    render(
      <ClusterTable
        {...baseProps}
        aggRows={Array.from({ length: 120 }, (_, i) => ({
          cluster: `ncc-${i}`,
          check: `NCC finding ${i}`,
          severity: "INFO",
        }))}
        alertSource="NCC"
      />,
    );

    expect(screen.getByText("NCC finding 0")).toBeInTheDocument();
    expect(screen.queryByText("NCC finding 100")).not.toBeInTheDocument();

    // The page link handles the click (rc-pagination 1.7+), not its <li title>.
    fireEvent.click(screen.getByRole("button", { name: "Page 2" }));

    expect(screen.queryByText("NCC finding 0")).not.toBeInTheDocument();
    expect(screen.getByText("NCC finding 100")).toBeInTheDocument();
    expect(screen.getByText(/101–120 of 120/)).toBeInTheDocument();
  });

  it("shows a richer inspector when a PC alert is expanded", () => {
    render(
      <ClusterTable
        {...baseProps}
        alertSource="PC"
        clusterNameMap={{ "10.1.2.3": "lab-a" }}
        pcAlerts={[
          {
            cluster: "lab-a",
            cluster_ip: "10.1.2.3",
            cluster_uuid: "aaaa-bbbb",
            title: "Disk almost full",
            severity: "FAIL",
            detail: "Capacity is high",
            root_cause: "CVM disk /home is 92% full",
            entity_name: "node-1",
            entity_type: "HOST",
            impact_type: "STORAGE",
            alert_type: "DiskUsageHigh",
            service_name: "Stargate",
            ext_id: "abc-123",
            created_at: "2026-09-01T10:00:00Z",
            last_occurred: "2026-09-01T11:00:00Z",
            resolved: false,
            acknowledged: false,
            kb_articles: ["https://portal.nutanix.com/kb/1234"],
          },
        ]}
      />,
    );

    fireEvent.click(screen.getByText("Disk almost full"));
    expect(screen.getByText("What Prism Central reports")).toBeInTheDocument();
    expect(screen.getByText("Capacity is high")).toBeInTheDocument();
    expect(screen.getByText("Root cause")).toBeInTheDocument();
    expect(screen.getByText("CVM disk /home is 92% full")).toBeInTheDocument();
    expect(within(document.querySelector(".finding-inspector") as HTMLElement).getByText("Last occurred")).toBeInTheDocument();
    expect(screen.getByText("Stargate")).toBeInTheDocument();
    const drawer = within(document.querySelector(".finding-inspector") as HTMLElement);
    expect(drawer.getByRole("link", { name: /KB 1234/ })).toHaveAttribute("href", "https://portal.nutanix.com/kb/1234");
    expect(drawer.getByRole("link", { name: /Open in Prism/ })).toHaveAttribute("href", "https://10.1.2.3:9440");
    expect(drawer.getByRole("link", { name: /Cluster page/ }).getAttribute("href")).toMatch(/^\/clusters\//);
  });

  it("puts the KB article and cluster actions in an NCC finding's details", () => {
    render(
      <ClusterTable
        {...baseProps}
        alertSource="NCC"
        aggRows={[
          { cluster: "10.1.2.3", check: "disk_usage_check", severity: "FAIL", detail: "Disk full. See https://portal.nutanix.com/kb/5678" },
          { cluster: "10.1.2.4", check: "ntp_check", severity: "WARN", detail: "Clock drift" },
        ]}
      />,
    );

    fireEvent.click(screen.getByText("disk_usage_check"));
    const drawer = within(document.querySelector(".finding-inspector") as HTMLElement);
    expect(drawer.getByRole("link", { name: /KB 5678/ })).toHaveAttribute("href", "https://portal.nutanix.com/kb/5678");
    expect(drawer.getByRole("link", { name: /Open in Prism/ })).toBeInTheDocument();
    expect(drawer.getByRole("link", { name: /This check on all clusters/ })).toHaveAttribute("href", "/findings?q=disk_usage_check");

    fireEvent.click(screen.getByText("ntp_check"));
    expect(within(document.querySelector(".finding-inspector") as HTMLElement).getByText("No KB article")).toBeInTheDocument();
  });

  it("fills the page under the header and keeps the alerts toolbar", () => {
    render(
      <ClusterTable
        {...baseProps}
        aggRows={[{ cluster: "ncc-a", check: "NCC finding", severity: "FAIL" }]}
        alertSource="NCC"
      />,
    );

    fireEvent.click(screen.getByRole("button", { name: /Full page/ }));
    expect(document.documentElement.classList.contains("alerts-expanded")).toBe(true);
    expect(screen.getByText("Findings")).toBeInTheDocument();
    expect(screen.getByText("Needs attention")).toBeInTheDocument();
    expect(screen.getByText("NCC finding")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Exit full page" }));
    expect(document.documentElement.classList.contains("alerts-expanded")).toBe(false);
  });

  it("keeps the pager in full page", () => {
    render(
      <ClusterTable
        {...baseProps}
        aggRows={Array.from({ length: 120 }, (_, i) => ({
          cluster: `ncc-${i}`,
          check: `NCC finding ${i}`,
          severity: "INFO",
        }))}
        alertSource="NCC"
      />,
    );

    expect(screen.queryByText("NCC finding 100")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /Full page/ }));
    expect(document.querySelector(".alerts-pagination")).not.toBeNull();
    expect(screen.getByText("1–100 of 120")).toBeInTheDocument();
  });

  it("filters NCC rows by handling and opens a tidy details panel", () => {
    render(
      <ClusterTable
        {...baseProps}
        alertSource="NCC"
        dispositions={[
          { cluster: "ncc-a", check: "Handled check", status: "resolved", by: "alice", at: "2026-10-05T10:00:00Z" },
        ]}
        aggRows={[
          { cluster: "ncc-a", check: "Handled check", severity: "FAIL", detail: "disk detail" },
          { cluster: "ncc-b", check: "Open check", severity: "ERR" },
        ]}
        onDisposition={() => undefined}
      />,
    );

    fireEvent.click(screen.getByRole("radio", { name: /Resolved/ }));
    expect(screen.getByText("Handled check")).toBeInTheDocument();
    expect(screen.queryByText("Open check")).not.toBeInTheDocument();

    fireEvent.click(screen.getByText("Handled check"));
    expect(screen.getByPlaceholderText("Optional note")).toBeInTheDocument();
    expect(screen.getAllByText("disk detail").length).toBeGreaterThan(1);
    expect(screen.getByRole("button", { name: "Resolve" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Resolved" })).not.toBeInTheDocument();
  });

  it("is read-only when alert handling is turned off", () => {
    render(
      <ClusterTable
        {...baseProps}
        alertSource="NCC"
        dispositions={[
          { cluster: "ncc-a", check: "Handled check", status: "resolved", by: "alice", at: "2026-10-05T10:00:00Z" },
        ]}
        aggRows={[{ cluster: "ncc-a", check: "Handled check", severity: "FAIL", detail: "disk detail" }]}
      />,
    );

    // No row checkboxes, so no bulk Acknowledge/Resolve either.
    expect(screen.queryAllByRole("checkbox")).toHaveLength(0);

    fireEvent.click(screen.getByText("Handled check"));
    expect(screen.getByText(/alice/)).toBeInTheDocument();
    expect(screen.getByText(/marks are read-only/)).toBeInTheDocument();
    expect(screen.queryByPlaceholderText("Optional note")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Resolve" })).not.toBeInTheDocument();
  });

  it("explains why a viewer cannot change handling", () => {
    render(
      <ClusterTable
        {...baseProps}
        alertSource="NCC"
        readOnlyReason="Your role can view handling but not change it."
        aggRows={[{ cluster: "ncc-a", check: "Open check", severity: "FAIL", detail: "disk detail" }]}
      />,
    );
    expect(screen.queryAllByRole("checkbox")).toHaveLength(0);
    fireEvent.click(screen.getByText("Open check"));
    expect(screen.getByText("Your role can view handling but not change it.")).toBeInTheDocument();
    expect(screen.queryByText(/Settings → Features/)).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Acknowledge" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Resolve" })).not.toBeInTheDocument();
  });
});

describe("ClusterTable views and columns", () => {
  const rows = [
    { cluster: "10.0.0.5", check: "ntp_check", severity: "FAIL", detail: "NTP server not reachable" },
    { cluster: "10.0.0.6", check: "ntp_check", severity: "FAIL", detail: "NTP server not reachable" },
    { cluster: "10.0.0.6", check: "disk_check", severity: "WARN", detail: "Disk 82% used" },
  ];
  const names = { "10.0.0.5": "pe-east", "10.0.0.6": "pe-west" };

  afterEach(() => {
    cleanup();
    try {
      window.localStorage?.clear();
    } catch {
      // ignore
    }
  });

  it("opens details from the finding name instead of an icon column", () => {
    render(<ClusterTable {...baseProps} alertSource="NCC" aggRows={rows} clusterNameMap={names} />);
    expect(screen.queryByRole("columnheader", { name: "" })).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Open details for disk_check on pe-west" }));
    const drawer = document.querySelector(".ant-drawer-open") as HTMLElement;
    expect(within(drawer).getByText("disk_check")).toBeInTheDocument();
  });

  it("resizes a column from the keyboard and remembers it", () => {
    render(<ClusterTable {...baseProps} alertSource="NCC" aggRows={rows} clusterNameMap={names} />);
    const handle = screen.getByRole("separator", { name: "Resize the Cluster column" });
    fireEvent.keyDown(handle, { key: "ArrowRight" });
    const stored = JSON.parse(window.localStorage.getItem("dashboard.alerts.columnWidths") || "{}");
    expect(stored["NCC.table.clusterName"]).toBeGreaterThanOrEqual(64);
    fireEvent.click(screen.getByRole("button", { name: /Reset columns/ }));
    expect(JSON.parse(window.localStorage.getItem("dashboard.alerts.columnWidths") || "{}")).toEqual({});
  });

  it("groups findings by check", () => {
    render(<ClusterTable {...baseProps} alertSource="NCC" aggRows={rows} clusterNameMap={names} />);
    fireEvent.click(screen.getByText("By check"));
    expect(window.localStorage.getItem("dashboard.alerts.view")).toBe(JSON.stringify("grouped"));
    const group = screen.getByText("ntp_check").closest("section") as HTMLElement;
    expect(within(group).getByText(/of 2 open/)).toBeInTheDocument();
    expect(within(group).getByRole("link", { name: "pe-east" })).toBeInTheDocument();
    fireEvent.click(within(group).getByRole("button", { name: "Show the clusters for ntp_check" }));
    expect(within(group).getByRole("button", { name: "Open details for ntp_check on pe-west" })).toBeInTheDocument();
    expect(screen.getByText(/of 2 checks/)).toBeInTheDocument();
  });

  it("lists findings as sentences, worst first", () => {
    window.localStorage.setItem("dashboard.alerts.view", JSON.stringify("list"));
    render(<ClusterTable {...baseProps} alertSource="NCC" aggRows={rows} clusterNameMap={names} />);
    const items = screen.getAllByRole("listitem").filter((li) => li.classList.contains("findings-list-item"));
    expect(items).toHaveLength(3);
    expect(items[0]).toHaveClass("sev-fail");
    expect(items[2]).toHaveClass("sev-warn");
    expect(within(items[2]).getByText("on")).toBeInTheDocument();
    expect(within(items[2]).getByText("Disk 82% used")).toBeInTheDocument();
  });

  it("shows the finding with its detail in the focused view", () => {
    window.localStorage.setItem("dashboard.alerts.view", JSON.stringify("focused"));
    render(<ClusterTable {...baseProps} alertSource="NCC" aggRows={rows} clusterNameMap={names} />);
    expect(screen.queryByText("Versions")).not.toBeInTheDocument();
    expect(screen.getByText("Status")).toBeInTheDocument();
    expect(screen.getAllByText("NTP server not reachable").length).toBe(2);
  });

  it("keeps Prism Central alerts in the table", () => {
    window.localStorage.setItem("dashboard.alerts.view", JSON.stringify("list"));
    render(
      <ClusterTable {...baseProps} alertSource="PC" pcAlerts={[{ cluster: "pc-a", title: "PC finding", severity: "FAIL", resolved: false }]} />,
    );
    expect(screen.queryByRole("radiogroup", { name: "Findings view" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Open details for PC finding/ })).toBeInTheDocument();
  });
});

describe("ClusterTable on a phone", () => {
  beforeEach(() => {
    viewportWidth = 375;
  });
  afterEach(() => {
    cleanup();
    try {
      window.localStorage?.clear();
    } catch {
      // jsdom in this environment does not always provide localStorage
    }
  });

  it("lists findings as cards instead of the wide table", () => {
    const { container } = render(
      <ClusterTable
        {...baseProps}
        aggRows={[
          { cluster: "ncc-a", check: "disk_usage_check", severity: "FAIL", detail: "Disk 91% full" },
          { cluster: "ncc-b", check: "ntp_check", severity: "WARN", detail: "Clock drift 3s" },
        ]}
        alertSource="NCC"
      />,
    );
    const cards = container.querySelectorAll(".findings-card");
    expect(cards).toHaveLength(2);
    expect(container.querySelector(".ant-table")).toBeNull();
    expect(within(cards[0] as HTMLElement).getByText("disk_usage_check")).toBeInTheDocument();
    expect(within(cards[0] as HTMLElement).getByText("Disk 91% full")).toBeInTheDocument();
    // Phones get two views: the cards and the by-check grouping.
    expect(screen.getByText("By check")).toBeInTheDocument();
    expect(screen.queryByText("Table")).not.toBeInTheDocument();
  });
});
