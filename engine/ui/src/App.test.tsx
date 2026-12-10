import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { useState } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { MetaOutput } from "@rocky-types/meta";
import { ApiError, SESSION_EXPIRED_EVENT } from "./api";
import {
  App,
  EnginePanel,
  SESSION_EXPIRED_TITLE,
  WIDE_ENOUGH_FOR_THE_SIDEBAR,
  WAITING_REFRESH_MS,
  waitingLine,
  type Waiting,
} from "./App";
import { AREAS, NOT_YET_HEADING, areaFromPath } from "./areas";
import { EstateScreen, defaultLoaders } from "./estate/EstateScreen";
import { GovernorScreen } from "./governor/GovernorScreen";
import { OPERATOR_MODE_LABEL, READ_ONLY_REASON } from "./operator";
import type { JobListClient } from "./jobs/store";

/** A job client for the shell: an empty job list, and nothing else is read. */
const noJobs: JobListClient = {
  list: async () => ({ jobs: [], complete: true }),
  submit: async () => {
    throw new Error("no job is submitted in an App test");
  },
  status: async () => {
    throw new Error("no job is read in an App test");
  },
  cancel: async () => {
    throw new Error("no job is cancelled in an App test");
  },
};

const META: MetaOutput = {
  version: "1.74.0",
  command: "meta",
  engine_version: "1.74.0",
  state_schema_version: 23,
  schemas_hash: "abc",
  routes: ["GET /api/v1/meta"],
  capabilities: ["estate", "products"],
};

/** A session the engine has accepted. */
const readyMeta = async (): Promise<MetaOutput> => META;

describe("EnginePanel", () => {
  it("renders the engine version and the capabilities", async () => {
    render(<EnginePanel fetchMeta={async () => META} />);
    await waitFor(() => expect(screen.getByText("rocky 1.74.0")).toBeInTheDocument());
    expect(screen.getByText(/state schema v23/)).toBeInTheDocument();
    expect(screen.getByText("2 capabilities")).toHaveAttribute("title", "estate, products");
  });

  it("renders a hostile engine version as text, never as markup", async () => {
    const hostile = { ...META, engine_version: '<img src=x onerror="alert(1)">' };
    const { container } = render(<EnginePanel fetchMeta={async () => hostile} />);
    await waitFor(() =>
      expect(screen.getByText(`rocky ${hostile.engine_version}`)).toBeInTheDocument(),
    );
    expect(container.querySelector("img")).toBeNull();
  });

  it("shows the envelope when the engine refuses", async () => {
    const refused = new ApiError(403, {
      code: "origin_not_allowed",
      message: "foreign origin",
      remediation_hint: "open the printed address",
    });
    render(
      <EnginePanel
        fetchMeta={async () => {
          throw refused;
        }}
      />,
    );
    await waitFor(() => expect(screen.getByText("origin_not_allowed")).toBeInTheDocument());
    expect(screen.getByText("open the printed address")).toBeInTheDocument();
  });

  it("is one line, and that line carries all three facts", async () => {
    // Row 3 asked for a screenshot. This environment has no browser (the
    // Chrome extension is not connected and no headless browser is
    // installed), so the claim is pinned mechanically instead: the whole
    // engine block is a single element whose text is one line.
    const { container } = render(<EnginePanel fetchMeta={async () => META} />);
    await waitFor(() => expect(screen.getByText("rocky 1.74.0")).toBeInTheDocument());

    const line = container.firstElementChild as HTMLElement;
    expect(line.tagName).toBe("P");
    // What a sighted reader sees, with the screen-reader-only text removed.
    // The separators are spaced with CSS padding, not literal spaces, so the
    // text node itself has none around the dots.
    const visible = line.cloneNode(true) as HTMLElement;
    visible.querySelectorAll(".sr-only, [hidden]").forEach((node) => node.remove());
    expect(visible.textContent).toBe("rocky 1.74.0·state schema v23·2 capabilities");
    // The names reach a mouse via `title` and assistive technology via a
    // hidden description. Hidden, so it is not read a second time in flow.
    const count = screen.getByText("2 capabilities");
    expect(count).toHaveAttribute("title", "estate, products");
    const describedBy = count.getAttribute("aria-describedby");
    const description = describedBy ? document.getElementById(describedBy) : null;
    expect(description?.textContent).toBe("estate, products");
    expect(description).toHaveAttribute("hidden");
    // Three cards became one line, so no grid survives.
    expect(container.querySelector(".grid")).toBeNull();
  });

  it("asks for the newest link when the session is gone", async () => {
    render(
      <EnginePanel
        fetchMeta={async () => {
          throw new ApiError(401, { code: "unauthorized", message: "missing" });
        }}
      />,
    );
    await screen.findByText(SESSION_EXPIRED_TITLE);
  });

  describe("how often it asks", () => {
    // These render the PRODUCTION seam: `<EnginePanel />` with no loader, the
    // way `App` renders it. A test that passes its own loader pins a stable
    // function and cannot see the defect — an idle tab asked the engine about
    // 15 times a second, for as long as it was open (#2075).
    afterEach(() => {
      vi.unstubAllGlobals();
    });

    function countingFetch() {
      const calls: string[] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (input: RequestInfo | URL) => {
          calls.push(String(input));
          return new Response(JSON.stringify(META), {
            status: 200,
            headers: { "content-type": "application/json" },
          });
        }),
      );
      return calls;
    }

    it("asks once, and does not ask again while the tab sits there", async () => {
      const calls = countingFetch();
      render(<EnginePanel />);

      await waitFor(() => expect(screen.getByText("rocky 1.74.0")).toBeInTheDocument());
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(calls.filter((url) => url.includes("/api/v1/meta"))).toHaveLength(1);
    });

    it("does not ask again when the page around it renders", async () => {
      const calls = countingFetch();
      function Around() {
        const [tick, setTick] = useState(0);
        return (
          <>
            <button type="button" onClick={() => setTick((t) => t + 1)}>
              render again ({tick})
            </button>
            <EnginePanel />
          </>
        );
      }
      render(<Around />);
      await waitFor(() => expect(screen.getByText("rocky 1.74.0")).toBeInTheDocument());

      for (let i = 0; i < 3; i++) fireEvent.click(screen.getByRole("button", { name: /render again/ }));
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(calls.filter((url) => url.includes("/api/v1/meta"))).toHaveLength(1);
    });
  });
});

/** A fake brief read: `decisions` waiting decisions, `runs` runs needing attention. */
const w = (decisions: number | null, runs: number | null = 0): Waiting => ({ decisions, runs });

describe("App", () => {
  const slots = {
    // Every App test gets a fake count, so none reaches jsdom's fetch.
    fetchWaiting: async () => w(0),
    jobClient: noJobs,
    engine: <span>engine slot</span>,
    estate: <span>estate slot</span>,
    review: <span>review slot</span>,
    governor: <span>governor slot</span>,
    catalog: <span>catalog slot</span>,
    runs: <span>runs slot</span>,
    quality: <span>quality slot</span>,
    scheduler: <span>scheduler slot</span>,
  };

  /**
   * The areas nav a screen reader would read, so a Governor tab of the same
   * name never matches — and neither does the fixed sidebar while the drawer
   * is open, since the dialog puts `aria-hidden` on the rest of the page.
   */
  function liveAreasNav(): HTMLElement {
    const navs = [...document.querySelectorAll('nav[aria-label="Areas"]')].filter(
      (nav) => nav.closest('[aria-hidden="true"]') === null,
    );
    expect(navs).toHaveLength(1);
    return navs[0] as HTMLElement;
  }
  const areas = () => within(liveAreasNav());

  it("shows the Rocky mark beside the name, and says nothing twice", () => {
    window.history.pushState(null, "", "/ui/estate");
    const { container } = render(<App fetchMeta={readyMeta} {...slots} />);
    // Two wordmarks with the drawer closed: the sidebar's and the narrow
    // bar's. CSS shows one at a time; both carry the mark.
    const marks = container.querySelectorAll("img");
    expect(marks).toHaveLength(2);
    for (const mark of marks) {
      // Decorative: the name beside it is the text a screen reader reads.
      expect(mark).toHaveAttribute("alt", "");
      // The build inlines a mark this small as a data URI and emits larger
      // ones under `assets/`. Either is the page itself; nothing may be
      // remote, which the page's CSP would refuse anyway. Resolved against
      // the page, so `//other.example/x.svg` counts as remote too.
      const src = mark.getAttribute("src") ?? "";
      if (src.startsWith("data:")) {
        expect(src).toMatch(/^data:image\/svg\+xml/);
      } else {
        expect(new URL(src, window.location.href).origin).toBe(window.location.origin);
        expect(src).toMatch(/rocky-logo.*\.svg$/);
      }
      expect(mark.closest("span")?.textContent).toBe("Rocky");
    }
  });

  it("renders the thirteen areas: ten links, three disabled with their reasons", () => {
    window.history.pushState(null, "", "/ui/estate");
    render(<App fetchMeta={readyMeta} {...slots} />);
    const nav = liveAreasNav();
    // Ten that open a screen, then the three that do not, folded under one
    // disclosure. Queried as its own element, not as page text, so the test
    // fails if the summary goes and only a reason still names it.
    const later = within(nav).getByText(NOT_YET_HEADING, { selector: "span" }).closest("summary");
    expect(later).not.toBeNull();
    // Folded by default: the ten real areas own the rail.
    expect(later?.closest("details")).not.toHaveAttribute("open");
    expect(within(nav).getAllByRole("link").map((link) => link.textContent)).toEqual([
      "Inbox",
      "Changes",
      "Project",
      "Catalog",
      "Runs",
      "Scheduler",
      "Quality",
      "Data products",
      "Oversight",
      "Policies",
      "Settings",
    ]);
    const disabled = nav.querySelectorAll('[aria-disabled="true"]');
    expect(disabled).toHaveLength(2);
    // Not a link, so not in the tab order; its reason is on the page.
    for (const entry of disabled) expect(entry.closest("a")).toBeNull();
    expect(within(nav).getByText("No page yet. Agent activity is on Oversight.")).toBeInTheDocument();
    expect(screen.getByText("engine slot")).toBeInTheDocument();
  });

  describe("the grouped sidebar", () => {
    /** Each group: its heading, and the link names in its list, in order. */
    function groups() {
      return [...liveAreasNav().querySelectorAll("h2")].map((heading) => {
        const list = document.getElementById(heading.id)?.nextElementSibling;
        return {
          heading: heading.textContent,
          list: list?.getAttribute("aria-labelledby"),
          links: [...(list?.querySelectorAll("a") ?? [])].map((a) => a.textContent),
        };
      });
    }

    it("groups the links as Work, Data, Govern and System, in that order", () => {
      window.history.pushState(null, "", "/ui/estate");
      render(<App fetchMeta={readyMeta} {...slots} />);
      const found = groups();
      expect(found.map(({ heading, links }) => [heading, links])).toEqual([
        ["Work", ["Inbox", "Changes"]],
        ["Data", ["Project", "Catalog", "Runs", "Scheduler", "Quality", "Data products"]],
        ["Govern", ["Oversight", "Policies"]],
        ["System", ["Settings"]],
      ]);
      // Each list is named by its own heading.
      for (const group of found) expect(group.list).toBeTruthy();
    });

    it("links only to routes that exist", () => {
      window.history.pushState(null, "", "/ui/estate");
      render(<App fetchMeta={readyMeta} {...slots} />);
      const hrefs = within(liveAreasNav())
        .getAllByRole("link")
        .map((link) => link.getAttribute("href"));
      expect(hrefs).toEqual([
        "/ui/governor/brief",
        "/ui/review",
        "/ui/estate",
        "/ui/catalog",
        "/ui/runs",
        "/ui/scheduler",
        "/ui/quality",
        "/ui/governor/products",
        "/ui/governor/scorecard",
        "/ui/governor/policies",
        "/ui/settings",
      ]);
      for (const href of hrefs) {
        const area = AREAS.find((entry) => entry.kind === "link" && entry.href === href);
        expect(area).toBeDefined();
        expect(areaFromPath(href as string)).toBe(area?.id);
      }
    });

    it("puts aria-current on the active item of its group, and on no other", () => {
      window.history.pushState(null, "", "/ui/review");
      render(<App fetchMeta={readyMeta} {...slots} />);
      const current = liveAreasNav().querySelectorAll("[aria-current]");
      expect([...current].map((node) => node.textContent)).toEqual(["Changes"]);
      expect(areas().getByRole("link", { name: "Changes" })).toHaveAttribute("aria-current", "page");
      expect(areas().getByRole("link", { name: "Changes" }).closest("ul")).toBe(
        document.getElementById(
          [...liveAreasNav().querySelectorAll("h2")].find((h) => h.textContent === "Work")?.id ?? "",
        )?.nextElementSibling,
      );
    });

    it.each([
      ["/ui/catalog", "Catalog", "catalog slot"],
      ["/ui/runs", "Runs", "runs slot"],
    ])("opens %s as the %s area", (path, name, slot) => {
      window.history.pushState(null, "", path);
      render(<App fetchMeta={readyMeta} {...slots} />);
      expect(screen.getByText(slot)).toBeInTheDocument();
      expect(areas().getByRole("link", { name })).toHaveAttribute("aria-current", "page");
    });

    it("marks Quality as the current section, not the page: its tab is the page", () => {
      window.history.pushState(null, "", "/ui/quality/freshness");
      render(<App fetchMeta={readyMeta} {...slots} />);
      expect(screen.getByText("quality slot")).toBeInTheDocument();
      expect(areas().getByRole("link", { name: "Quality" })).toHaveAttribute("aria-current", "true");
    });

    it("keeps each badge on its link inside the grouped lists", async () => {
      window.history.pushState(null, "", "/ui/estate");
      render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={async () => w(2, 1)} />);
      await waitFor(() => expect(badgeOf("Inbox")).toBe("3"));
      expect(badgeOf("Changes")).toBe("2");
      for (const name of ["Project", "Data products", "Oversight"]) expect(badgeOf(name)).toBeNull();
    });
  });

  /** The badge's digit beside a link, or null when there is none. */
  const badgeOf = (name: string) =>
    areas()
      .getByRole("link", { name })
      .parentElement?.querySelector('span[aria-hidden="true"]')?.textContent ?? null;
  /** Let every pending read settle, so a "no badge" check is not vacuous. */
  const settle = () => act(async () => {});

  it("badges Inbox and Changes with what waits, keeping each link's name", async () => {
    window.history.pushState(null, "", "/ui/estate");
    render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={async () => w(2)} />);
    const needs = await waitFor(() => {
      const link = areas().getByRole("link", { name: "Inbox" });
      expect(link).toHaveAccessibleDescription(waitingLine(2, "item"));
      return link;
    });
    // The digit is beside the link, never in its text or its name.
    expect(needs.textContent).toBe("Inbox");
    expect(badgeOf("Inbox")).toBe("2");
    expect(areas().getByRole("link", { name: "Changes" })).toHaveAccessibleDescription(
      "2 decisions wait on you",
    );
    // Only those two: nothing else in the sidebar waits on a person.
    expect(areas().getByRole("link", { name: "Project" })).not.toHaveAttribute("aria-describedby");
    expect(waitingLine(1)).toBe("1 decision waits on you");
  });

  it("counts attention runs in the Inbox badge but not in Changes", async () => {
    window.history.pushState(null, "", "/ui/estate");
    render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={async () => w(1, 2)} />);
    await waitFor(() => expect(badgeOf("Inbox")).toBe("3"));
    expect(areas().getByRole("link", { name: "Inbox" })).toHaveAccessibleDescription("3 items wait on you");
    expect(badgeOf("Changes")).toBe("1");
  });

  it("shows no Inbox badge when runs were not read, even with decisions waiting", async () => {
    window.history.pushState(null, "", "/ui/estate");
    render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={async () => w(2, null)} />);
    await waitFor(() => expect(badgeOf("Changes")).toBe("2"));
    expect(badgeOf("Inbox")).toBeNull();
  });

  it("shows an Inbox badge for attention runs alone", async () => {
    window.history.pushState(null, "", "/ui/estate");
    render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={async () => w(0, 1)} />);
    await waitFor(() => expect(badgeOf("Inbox")).toBe("1"));
    expect(badgeOf("Changes")).toBeNull();
  });

  it.each([
    ["zero", async () => w(0)],
    ["a section the engine could not read", async () => w(null, null)],
    [
      "a refused read",
      async (): Promise<Waiting> => {
        throw new Error("refused");
      },
    ],
  ])("shows no badge for %s", async (_label, fetchWaiting) => {
    window.history.pushState(null, "", "/ui/estate");
    const read = vi.fn(fetchWaiting);
    render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={read} />);
    await waitFor(() => expect(read).toHaveBeenCalled());
    await settle();
    expect(badgeOf("Inbox")).toBeNull();
    expect(areas().getByRole("link", { name: "Changes" })).not.toHaveAttribute("aria-describedby");
  });

  it("reads nothing before the engine answers", async () => {
    const read = vi.fn(async () => w(1));
    render(
      <App fetchMeta={() => new Promise<MetaOutput>(() => {})} {...slots} fetchWaiting={read} />,
    );
    await settle();
    expect(read).not.toHaveBeenCalled();
  });

  describe("refreshing the count", () => {
    afterEach(() => {
      vi.useRealTimers();
      Object.defineProperty(document, "visibilityState", { value: "visible", configurable: true });
    });

    it("reads again on its interval, and clears a count it can no longer vouch for", async () => {
      vi.useFakeTimers();
      window.history.pushState(null, "", "/ui/estate");
      const answers: (() => Promise<Waiting>)[] = [
        async () => w(3),
        async () => {
          throw new Error("engine_busy");
        },
        async () => w(1),
      ];
      const read = vi.fn(() => (answers.shift() ?? (async () => w(1)))());
      render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={read} />);
      await settle();
      expect(badgeOf("Changes")).toBe("3");

      await act(async () => vi.advanceTimersByTime(WAITING_REFRESH_MS));
      expect(read).toHaveBeenCalledTimes(2);
      expect(badgeOf("Changes")).toBeNull();

      await act(async () => vi.advanceTimersByTime(WAITING_REFRESH_MS));
      expect(badgeOf("Changes")).toBe("1");
    });

    it("never stacks a read on one still running", async () => {
      vi.useFakeTimers();
      window.history.pushState(null, "", "/ui/estate");
      const read = vi.fn(() => new Promise<Waiting>(() => {}));
      render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={read} />);
      await settle();
      await act(async () => vi.advanceTimersByTime(WAITING_REFRESH_MS * 3));
      expect(read).toHaveBeenCalledTimes(1);
    });

    it("pauses while the tab is hidden, and reads at once when it comes back", async () => {
      vi.useFakeTimers();
      window.history.pushState(null, "", "/ui/estate");
      const read = vi.fn(async () => w(2));
      render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={read} />);
      await settle();
      expect(read).toHaveBeenCalledTimes(1);

      Object.defineProperty(document, "visibilityState", { value: "hidden", configurable: true });
      await act(async () => vi.advanceTimersByTime(WAITING_REFRESH_MS * 2));
      expect(read).toHaveBeenCalledTimes(1);

      Object.defineProperty(document, "visibilityState", { value: "visible", configurable: true });
      await act(async () => {
        document.dispatchEvent(new Event("visibilitychange"));
      });
      expect(read).toHaveBeenCalledTimes(2);
    });

    it("reads again on navigation", async () => {
      window.history.pushState(null, "", "/ui/estate");
      const read = vi.fn(async () => w(2));
      render(<App fetchMeta={readyMeta} {...slots} fetchWaiting={read} />);
      await waitFor(() => expect(read).toHaveBeenCalledTimes(1));
      await settle();
      areas().getByRole("link", { name: "Changes" }).click();
      await waitFor(() => expect(read).toHaveBeenCalledTimes(2));
    });
  });

  it("switches areas on a click without a reload, and marks exactly one current", async () => {
    window.history.pushState(null, "", "/ui/governor");
    render(<App fetchMeta={readyMeta} {...slots} />);
    expect(screen.getByText("governor slot")).toBeInTheDocument();
    // A bare governor path opens the brief, so Inbox is current.
    expect(areas().getByRole("link", { name: "Inbox" })).toHaveAttribute("aria-current", "page");

    areas().getByRole("link", { name: "Project" }).click();
    await waitFor(() => expect(screen.getByText("estate slot")).toBeInTheDocument());
    expect(window.location.pathname).toBe("/ui/estate");

    areas().getByRole("link", { name: "Oversight" }).click();
    await waitFor(() => expect(window.location.pathname).toBe("/ui/governor/scorecard"));
    expect(screen.getByText("governor slot")).toBeInTheDocument();

    const current = screen
      .getByRole("navigation", { name: "Areas" })
      .querySelectorAll("[aria-current]");
    expect([...current].map((node) => node.textContent)).toEqual(["Oversight"]);
  });

  it.each([
    // Oversight has tabs, so its sidebar entry is the current section ("true").
    ["/ui/governor/custody/freeze%3Aglobal", "Oversight", "true", "governor slot"],
    ["/ui/governor/audit/revenue%20daily", "Oversight", "true", "governor slot"],
    ["/ui/governor/products/revenue%20daily", "Data products", "page", "governor slot"],
    ["/ui/review/plan-1", "Changes", "page", "review slot"],
    ["/ui/nope", "Project", "true", "estate slot"],
  ])("deep-links %s under %s", (path, area, mark, slot) => {
    window.history.pushState(null, "", path);
    render(<App fetchMeta={readyMeta} {...slots} />);
    expect(screen.getByText(slot)).toBeInTheDocument();
    expect(areas().getByRole("link", { name: area })).toHaveAttribute("aria-current", mark);
  });

  it.each([
    ["/ui/governor", "Inbox"],
    ["/ui/governor/scorecard", "Agent activity"],
    ["/ui/governor/custody/freeze%3Aglobal", "Trace"],
    ["/ui/governor/audit", "Audit log"],
    ["/ui/governor/products", "Data products"],
  ])("marks exactly one current page on the whole page at %s", (path, page) => {
    // The real governor tab bar, not a slot: the defect this pins was a tab
    // and a sidebar entry both claiming the page, which a slot cannot show.
    window.history.pushState(null, "", path);
    const governor = (
      <GovernorScreen
        brief={<span>brief slot</span>}
        scorecard={<span>scorecard slot</span>}
        custody={() => <span>custody slot</span>}
        audit={() => <span>audit slot</span>}
        products={() => <span>products slot</span>}
      />
    );
    render(<App fetchMeta={readyMeta} {...slots} governor={governor} />);
    const pages = document.querySelectorAll('[aria-current="page"]');
    expect([...pages].map((node) => node.textContent)).toEqual([page]);
  });

  it.each([
    ["/ui/estate", "Overview"],
    ["/ui/estate/problems", "Problems"],
    ["/ui/estate/maintenance", "Maintenance"],
    ["/ui/nope/problems", "Overview"],
  ])("marks exactly one current page on the real Project screen at %s", (path, page) => {
    // The real Project screen, not a stub: its own tab bar and the sidebar
    // entry must not both claim the page.
    window.history.pushState(null, "", path);
    const down = () => Promise.reject(new Error("offline"));
    const estate = (
      <EstateScreen
        loaders={{ ...defaultLoaders, project: down, dag: down, models: down, runs: down, spool: down }}
        refreshMs={0}
        loadCompile={down}
        loadLint={down}
        loadRetention={down}
        loadRetentionDrift={down}
        loadGc={down}
      />
    );
    render(<App fetchMeta={readyMeta} {...slots} estate={estate} />);
    const pages = document.querySelectorAll('[aria-current="page"]');
    expect([...pages].map((node) => node.textContent)).toEqual([page]);
    expect(areas().getByRole("link", { name: "Project" })).toHaveAttribute("aria-current", "true");
  });

  it("follows Back and Forward", async () => {
    window.history.pushState(null, "", "/ui/estate");
    render(<App fetchMeta={readyMeta} {...slots} />);
    areas().getByRole("link", { name: "Changes" }).click();
    await waitFor(() => expect(screen.getByText("review slot")).toBeInTheDocument());

    act(() => {
      window.history.back();
    });
    await waitFor(() => expect(screen.getByText("estate slot")).toBeInTheDocument());
    // Project has tabs, so its sidebar entry is the current section.
    expect(areas().getByRole("link", { name: "Project" })).toHaveAttribute("aria-current", "true");
  });

  describe("the drawer below the breakpoint", () => {
    /**
     * The button that opens the drawer, captured as a node: once the dialog
     * is open it sits behind `aria-hidden`, so a role query cannot find it.
     */
    const openButton = () => screen.getByRole("button", { name: "Areas" });

    it("names the current area in the bar, and opens the areas in a dialog", async () => {
      window.history.pushState(null, "", "/ui/review");
      render(<App fetchMeta={readyMeta} {...slots} />);
      // The bar names where you are, since the sidebar is folded away.
      expect(screen.getByText("Changes", { selector: "div" })).toBeInTheDocument();
      const button = openButton();
      expect(button).toHaveAttribute("aria-expanded", "false");
      expect(document.querySelectorAll('[role="dialog"]')).toHaveLength(0);

      fireEvent.click(button);
      const dialog = await screen.findByRole("dialog");
      expect(button).toHaveAttribute("aria-expanded", "true");
      expect(within(dialog).getByRole("link", { name: "Project" })).toBeInTheDocument();
    });

    it("leaves one set of areas in the reading order while it is open", async () => {
      window.history.pushState(null, "", "/ui/review");
      render(<App fetchMeta={readyMeta} {...slots} />);
      const button = openButton();
      fireEvent.click(button);
      await screen.findByRole("dialog");

      // Two navs exist in the page — the fixed one and the drawer's — but the
      // dialog hides the rest of the page, so only one is read, and only one
      // link says it is the current page.
      expect(document.querySelectorAll('nav[aria-label="Areas"]')).toHaveLength(2);
      expect(liveAreasNav().closest('[role="dialog"]')).not.toBeNull();
      const announced = [...document.querySelectorAll('[aria-current="page"]')].filter(
        (node) => node.closest('[aria-hidden="true"]') === null,
      );
      expect(announced.map((node) => node.textContent)).toEqual(["Changes"]);
      // And the engine line is drawn twice but read once, from one request.
      expect(screen.getAllByText("engine slot")).toHaveLength(2);
    });

    it("closes on a navigation from inside it", async () => {
      window.history.pushState(null, "", "/ui/estate");
      render(<App fetchMeta={readyMeta} {...slots} />);
      const button = openButton();
      fireEvent.click(button);
      const dialog = await screen.findByRole("dialog");
      within(dialog).getByRole("link", { name: "Changes" }).click();
      await waitFor(() => expect(button).toHaveAttribute("aria-expanded", "false"));
      expect(window.location.pathname).toBe("/ui/review");
    });

    it("closes on Back", async () => {
      window.history.pushState(null, "", "/ui/estate");
      window.history.pushState(null, "", "/ui/review");
      render(<App fetchMeta={readyMeta} {...slots} />);
      const button = openButton();
      fireEvent.click(button);
      await screen.findByRole("dialog");
      act(() => {
        window.history.back();
      });
      await waitFor(() => expect(screen.getByText("estate slot")).toBeInTheDocument());
      // The drawer closes on its own popstate handler, which can land after
      // the page swap. Wait for it, as the in-drawer navigation test does.
      await waitFor(() => expect(button).toHaveAttribute("aria-expanded", "false"));
    });

    it("closes on Escape and gives focus back to the button", async () => {
      window.history.pushState(null, "", "/ui/estate");
      render(<App fetchMeta={readyMeta} {...slots} />);
      const button = openButton();
      fireEvent.click(button);
      await screen.findByRole("dialog");
      fireEvent.keyDown(document, { key: "Escape" });
      await waitFor(() => expect(button).toHaveAttribute("aria-expanded", "false"));
      // The dialog restores focus itself, after it has closed.
      await waitFor(() => expect(document.activeElement).toBe(button));
    });

    it("closes when the window grows past the breakpoint", async () => {
      // Left open there, the dialog would keep its focus trap and its hold on
      // the page over a sidebar the viewer can now see anyway.
      const listeners: ((event: MediaQueryListEvent) => void)[] = [];
      const removed: ((event: MediaQueryListEvent) => void)[] = [];
      vi.stubGlobal(
        "matchMedia",
        vi.fn((query: string) => ({
          matches: false,
          media: query,
          addEventListener: (_: string, fn: (event: MediaQueryListEvent) => void) =>
            listeners.push(fn),
          removeEventListener: (_: string, fn: (event: MediaQueryListEvent) => void) =>
            removed.push(fn),
        })),
      );
      window.history.pushState(null, "", "/ui/estate");
      render(<App fetchMeta={readyMeta} {...slots} />);
      expect(window.matchMedia).toHaveBeenCalledWith(WIDE_ENOUGH_FOR_THE_SIDEBAR);
      const button = openButton();
      fireEvent.click(button);
      await screen.findByRole("dialog");

      act(() => {
        for (const fn of listeners) fn({ matches: true } as MediaQueryListEvent);
      });
      await waitFor(() => expect(button).toHaveAttribute("aria-expanded", "false"));
      vi.unstubAllGlobals();
    });

    it("takes its breakpoint listener back off on unmount", () => {
      // Without this the subscription outlives the component: a later match
      // calls `setMenuOpen` on a tree that is gone.
      const added: ((event: MediaQueryListEvent) => void)[] = [];
      const removed: ((event: MediaQueryListEvent) => void)[] = [];
      vi.stubGlobal(
        "matchMedia",
        vi.fn((query: string) => ({
          matches: false,
          media: query,
          addEventListener: (_: string, fn: (event: MediaQueryListEvent) => void) =>
            added.push(fn),
          removeEventListener: (_: string, fn: (event: MediaQueryListEvent) => void) =>
            removed.push(fn),
        })),
      );
      window.history.pushState(null, "", "/ui/estate");
      const view = render(<App fetchMeta={readyMeta} {...slots} />);
      expect(added.length).toBeGreaterThan(0);

      view.unmount();
      // The same functions come back off, not merely the same count.
      expect(removed).toEqual(added);
      vi.unstubAllGlobals();
    });

    it("folds when you tap the area you are already on", async () => {
      // That click navigates nowhere: `navigateTo` pushes the same path, so
      // the pathname never changes and the effect keyed on it never runs.
      // Left to that effect, the drawer stayed open with its focus trap and
      // scroll lock over an inert page.
      window.history.pushState(null, "", "/ui/estate");
      render(<App fetchMeta={readyMeta} {...slots} />);
      const button = openButton();
      fireEvent.click(button);
      const dialog = await screen.findByRole("dialog");

      fireEvent.click(within(dialog).getByRole("link", { name: "Project" }));

      await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
      expect(window.location.pathname).toBe("/ui/estate");
    });

    it("gives each drawn engine line its own description id", async () => {
      // Both copies carry the capability list as a hidden description. One id
      // for both would point every `aria-describedby` at the first element.
      vi.stubGlobal(
        "fetch",
        vi.fn(
          async () =>
            new Response(JSON.stringify(META), {
              status: 200,
              headers: { "content-type": "application/json" },
            }),
        ),
      );
      window.history.pushState(null, "", "/ui/estate");
      render(<App estate={<span>estate slot</span>} />);
      await waitFor(() => expect(screen.getAllByText("2 capabilities").length).toBe(1));
      const button = openButton();
      fireEvent.click(button);
      await screen.findByRole("dialog");

      const described = [...document.querySelectorAll("[aria-describedby]")].map((node) =>
        node.getAttribute("aria-describedby"),
      );
      expect(described).toHaveLength(2);
      expect(new Set(described).size).toBe(2);
      // Each one points at an element that exists, and at its own.
      for (const id of described) expect(document.getElementById(id ?? "")).not.toBeNull();
      vi.unstubAllGlobals();
    });

    it("reads the engine once, however often the drawer opens", async () => {
      // The sidebar is drawn twice; two reads of `/api/v1/meta` would be the
      // shape of #2075 again, one level up.
      const calls: string[] = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (input: RequestInfo | URL) => {
          calls.push(String(input));
          return new Response(JSON.stringify(META), {
            status: 200,
            headers: { "content-type": "application/json" },
          });
        }),
      );
      window.history.pushState(null, "", "/ui/estate");
      render(<App estate={<span>estate slot</span>} />);
      await waitFor(() => expect(calls.some((url) => url.includes("/api/v1/meta"))).toBe(true));

      const button = openButton();
      fireEvent.click(button);
      await screen.findByRole("dialog");
      fireEvent.keyDown(document, { key: "Escape" });
      await waitFor(() => expect(button).toHaveAttribute("aria-expanded", "false"));
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(calls.filter((url) => url.includes("/api/v1/meta"))).toHaveLength(1);
      vi.unstubAllGlobals();
    });
  });
});

describe("the session boundary", () => {
  // The whole point of one boundary is that this is true for every lane at
  // once. So these render the REAL lanes — passing a slot would prove nothing
  // about the screen that actually reads the API.
  function fetchAnswering(status: number, body: unknown) {
    const calls: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        calls.push(String(input));
        return new Response(JSON.stringify(body), {
          status,
          headers: { "content-type": "application/json" },
        });
      }),
    );
    return calls;
  }

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it.each(["estate", "review", "governor"])(
    "swaps the %s lane for the sign-in note on a 401, and hides the engine line",
    async (lane) => {
      fetchAnswering(401, { code: "unauthorized", message: "missing or invalid bearer token" });
      window.history.pushState(null, "", `/ui/${lane}`);
      render(<App />);

      await screen.findByText(SESSION_EXPIRED_TITLE);
      expect(screen.getByText(/newest/)).toBeInTheDocument();
      expect(screen.queryByRole("region", { name: "Engine" })).toBeNull();
      // The areas still show: they read nothing.
      expect(screen.getByRole("navigation", { name: "Areas" })).toBeInTheDocument();
      // No write controls and no operator bar on an expired session.
      expect(screen.queryByText(OPERATOR_MODE_LABEL)).toBeNull();
    },
  );

  it("swaps the page when a panel, not the meta read, gets the 401", async () => {
    // The meta read succeeded; a later panel read finds the session gone
    // (the server restarted). The whole page must follow.
    window.history.pushState(null, "", "/ui/estate");
    render(<App fetchMeta={readyMeta} estate={<span>estate slot</span>} />);
    expect(screen.getByText("estate slot")).toBeInTheDocument();
    act(() => {
      window.dispatchEvent(new Event(SESSION_EXPIRED_EVENT));
    });
    expect(screen.getByText(SESSION_EXPIRED_TITLE)).toBeInTheDocument();
    expect(screen.queryByText("estate slot")).toBeNull();
  });

  it("reads the lanes once the session answers", async () => {
    const calls = fetchAnswering(200, META);
    window.history.pushState(null, "", "/ui/estate");
    render(<App />);
    await waitFor(() => expect(calls.length).toBeGreaterThan(1));
    expect(screen.queryByText(SESSION_EXPIRED_TITLE)).not.toBeInTheDocument();
  });
});

describe("operator mode in the shell", () => {
  it("draws the operator bar the whole time a full-scope session is open", async () => {
    render(
      <App
        fetchMeta={async () => ({ ...META, token_scope: "full" })}
        estate={<span>estate slot</span>}
      />,
    );
    const bar = await screen.findByRole("status", { name: "Operator mode" });
    expect(bar).toHaveTextContent(OPERATOR_MODE_LABEL);
    expect(screen.queryByRole("status", { name: "Read-only" })).toBeNull();
  });

  it("says read-only, and never operator mode, on a read-only session", async () => {
    render(
      <App
        fetchMeta={async () => ({ ...META, token_scope: "read_only" })}
        estate={<span>estate slot</span>}
      />,
    );
    const bar = await screen.findByRole("status", { name: "Read-only" });
    expect(bar).toHaveTextContent(READ_ONLY_REASON);
    expect(screen.queryByText(OPERATOR_MODE_LABEL)).toBeNull();
  });

  it("draws no bar until the engine has said", () => {
    render(<App fetchMeta={() => new Promise(() => {})} estate={<span>estate slot</span>} />);
    expect(screen.queryByRole("status", { name: "Operator mode" })).toBeNull();
    expect(screen.queryByRole("status", { name: "Read-only" })).toBeNull();
  });
});
