import { afterEach, describe, expect, it, vi } from "vitest";

import {
  downloadExecutiveReport,
  downloadTelemetry,
  downloadTaxonomy,
  downloadWebPublication
} from "./api";

describe("artifact downloads", () => {
  afterEach(() => {
    delete window.pywebview;
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it.each([
    ["presentation", downloadExecutiveReport, "/api/dashboard/report/pptx", "informe.pptx", "canal", "Web"],
    ["WebApp publication (Web)", downloadWebPublication, "/api/dashboard/publication.zip", "edicion.zip", "canal", "Web"],
    ["WebApp publication (Canal · Móvil)", downloadWebPublication, "/api/dashboard/publication.zip", "edicion.zip", "canal", "App"],
    ["WebApp publication (Canal · Todos)", downloadWebPublication, "/api/dashboard/publication.zip", "edicion.zip", "canal", "Todos"],
    ["WebApp publication (Térmico · Web)", downloadWebPublication, "/api/dashboard/publication.zip", "edicion.zip", "termico", "Web"],
    ["WebApp publication (Térmico · Móvil)", downloadWebPublication, "/api/dashboard/publication.zip", "edicion.zip", "termico", "App"],
    ["WebApp publication (Térmico · BBVA)", downloadWebPublication, "/api/dashboard/publication.zip", "edicion.zip", "termico", "BBVA"],
    ["WebApp publication (Térmico · Todos)", downloadWebPublication, "/api/dashboard/publication.zip", "edicion.zip", "termico", "Todos"]
  ] as const)(
    "downloads the %s response in a local browser even when the API persisted a copy",
    async (_, requestArtifact, endpoint, fileName, surveyType, channel) => {
      const fetchMock = vi.fn(async (_input: RequestInfo | URL) =>
        new Response("artifact-content", {
          headers: {
            "Content-Disposition": `attachment; filename="${fileName}"`,
            "X-NPS-LENS-SAVED-PATH": `/tmp/${fileName}`
          }
        })
      );
      const createObjectUrl = vi.fn(() => "blob:artifact");
      const revokeObjectUrl = vi.fn();
      const click = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
      vi.stubGlobal("fetch", fetchMock);
      vi.stubGlobal(
        "URL",
        Object.assign(URL, {
          createObjectURL: createObjectUrl,
          revokeObjectURL: revokeObjectUrl
        })
      );

      const params: Record<string, string | number> = {
        service_origin: "BBVA México",
        service_origin_n1: "Senda",
        service_origin_n2: "",
        pop_year: "2026",
        pop_month: "03",
        nps_group: "Detractores",
        survey_type: surveyType,
        score_channel: channel,
        min_similarity: 0.15,
        max_days_apart: 90,
        touchpoint_source: "executive_journeys",
        report_dimension_analysis: "palanca"
      };
      if (endpoint.includes("publication")) params.min_n = 200;
      const savedPath = await (requestArtifact as (params: Record<string, string | number>) => Promise<string>)(params);
      expect(fetchMock).toHaveBeenCalledOnce();
      const url = new URL(String(fetchMock.mock.calls[0]?.[0]));
      expect(url.pathname).toBe(endpoint);
      expect(url.searchParams.get("service_origin")).toBe(params.service_origin);
      expect(url.searchParams.get("survey_type")).toBe(surveyType);
      expect(url.searchParams.get("score_channel")).toBe(channel);
      expect(url.searchParams.get("pop_year")).toBe(params.pop_year);
      expect(url.searchParams.get("pop_month")).toBe(params.pop_month);
      expect(url.searchParams.get("min_n")).toBe(endpoint.includes("publication") ? "200" : null);
      expect(savedPath).toBe("");
      expect(createObjectUrl).toHaveBeenCalledOnce();
      expect(click).toHaveBeenCalledOnce();
    }
  );

  it.each(["SOURCE", "COMPLETED", "DISCOVERED"] as const)("saves and reveals the %s taxonomy in desktop", async mode => {
    const revealFile = vi.fn(async () => true);
    window.pywebview = {api:{reveal_file:revealFile}};
    const fetcher = vi.fn(async (_input: RequestInfo | URL) => new Response("excel",{headers:{"X-NPS-LENS-SAVED-PATH":`/tmp/taxonomia-${mode}.xlsx`}}));
    vi.stubGlobal("fetch",fetcher);
    expect(await downloadTaxonomy({service_origin:"Bank"},mode)).toBe(`/tmp/taxonomia-${mode}.xlsx`);
    expect(String(fetcher.mock.calls[0][0])).toContain(`mode=${mode}`);
    expect(revealFile).toHaveBeenCalledWith(`/tmp/taxonomia-${mode}.xlsx`);
  });

  it("uses the file persisted by the desktop API without creating a browser download", async () => {
    const revealFile = vi.fn(async () => true);
    window.pywebview = { api: { reveal_file: revealFile } };
    const click = vi.spyOn(HTMLAnchorElement.prototype, "click");
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        new Response("telemetry", {
          headers: {
            "Content-Disposition": 'attachment; filename="diagnostico.json"',
            "X-NPS-LENS-SAVED-PATH": "/tmp/diagnostico.json"
          }
        })
      )
    );

    const savedPath = await downloadTelemetry();

    expect(savedPath).toBe("/tmp/diagnostico.json");
    expect(revealFile).toHaveBeenCalledWith("/tmp/diagnostico.json");
    expect(click).not.toHaveBeenCalled();
  });
});

describe("desktop reveal failures", () => {
  afterEach(() => { delete window.pywebview; vi.unstubAllGlobals(); vi.restoreAllMocks(); });
  it("keeps the saved export available if Finder cannot be opened", async () => {
    window.pywebview = { api: { reveal_file: vi.fn(async () => { throw new Error("Finder unavailable"); }) } };
    vi.stubGlobal("fetch", vi.fn(async () => new Response("pptx", {headers: {"X-NPS-LENS-SAVED-PATH":"/tmp/report.pptx"}})));
    expect(await downloadTelemetry()).toBe("/tmp/report.pptx");
  });
});
