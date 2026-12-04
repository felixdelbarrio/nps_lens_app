import { describe, expect, it } from "vitest";
import { beginLoading, loadingMarkup, resetLoading } from "./loading.js";

describe("News Radar loading lifecycle", () => {
  it("renders the same accessible indicator and three skeleton cards", () => {
    const root = document.createElement("section");
    root.innerHTML = loadingMarkup("replace", "<unsafe>");
    expect(root.querySelectorAll(".skeleton-card")).toHaveLength(3);
    expect(root.querySelector(".loading")?.textContent).toBe("<unsafe>");
    expect(root.querySelector(".loading")?.getAttribute("role")).toBe("status");
  });
  it("keeps loading until every concurrent request completes", () => {
    const root = document.createElement("section");
    const first = beginLoading(root, "replace");
    const second = beginLoading(root, "refresh");
    expect(root.dataset.loading).toBe("replace");
    expect(root.querySelectorAll(".loading")).toHaveLength(1);
    first(); first();
    expect(root.dataset.loading).toBe("refresh");
    expect(root.querySelector<HTMLElement>(".loading-skeleton")?.hidden).toBe(true);
    second();
    expect(root.getAttribute("aria-busy")).toBe("false");
    expect(root.querySelector(".loading")).toBeNull();
  });
  it("does not clear a new view on completion of a previous request", () => {
    const root = document.createElement("section");
    const stale = beginLoading(root);
    resetLoading(root);
    const active = beginLoading(root);
    stale();
    expect(root.getAttribute("aria-busy")).toBe("true");
    active();
    expect(root.getAttribute("aria-busy")).toBe("false");
  });
});
