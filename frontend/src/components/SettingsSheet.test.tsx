import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { expect, it, vi } from "vitest";

import { SettingsSheet, SETTINGS_TABS, type SettingsTab } from "./SettingsSheet";
import { updateNpsColumnAliases } from "../api";

vi.mock("../api", () => ({
  DEFAULT_MIN_N_NPS_GAPS: 20,
  fetchEquivalences: vi.fn().mockResolvedValue({
    schema_version: "2.0",
    dimensions: { "nps.Palanca": [], "nps.Subpalanca": [] }
  }),
  updateEquivalences: vi.fn(),
  fetchNpsColumnAliases: vi.fn().mockResolvedValue({
    schema_version: "2.0",
    service_origin: "Bank",
    service_origin_n1: "Web",
    fields: [
      { canonical: "Fecha", required: true, aliases: ["Date"] },
      { canonical: "Comment", required: false, aliases: ["Text"] }
    ]
  }),
  updateNpsColumnAliases: vi.fn().mockImplementation(async (payload) => payload)
}));

function SettingsHarness() {
  const [minN, setMinN] = useState(20);
  const [tab, setTab] = useState<SettingsTab>("appearance");
  return <><label>Catálogo<select value={tab} onChange={event=>setTab(event.target.value as SettingsTab)}>{SETTINGS_TABS.map(item=><option key={item.id} value={item.id}>{item.label}</option>)}</select></label><SettingsSheet
    taxonomyContext={{ service_origin: "Bank", service_origin_n1: "Web" }}
    activeTab={tab}
    downloadsPath="" setDownloadsPath={vi.fn()}
    helixBaseUrl="" setHelixBaseUrl={vi.fn()}
    reportDimensionAnalysis="palanca" setReportDimensionAnalysis={vi.fn()}
    minSimilarity={0.5} setMinSimilarity={vi.fn()}
    maxDaysApart={7} setMaxDaysApart={vi.fn()}
    minN={minN} setMinN={setMinN}
    minNCross={30} setMinNCross={vi.fn()}
    serviceOrigins={[]} serviceOriginN1Map={{}} serviceOriginN2Map={{}}
    hierarchySaving={false} onSaveHierarchy={vi.fn()}
    onReprocess={vi.fn()} reprocessPending={false}
  /></>;
}

it("places downloads and report settings consecutively", () => {
  render(<SettingsHarness />);
  const headings = screen.getAllByRole("heading", { level: 4 }).map(heading => heading.textContent);
  expect(headings.indexOf("Descargas")).toBeGreaterThanOrEqual(0);
  expect(headings.indexOf("Reporte")).toBe(headings.indexOf("Descargas") + 1);
});

it("shows fixed score rules separately from editable equivalences", async () => {
  const user = userEvent.setup();
  render(<SettingsHarness />);
  await user.selectOptions(screen.getByRole("combobox", { name: "Catálogo" }), screen.getByRole("option", { name: "Reglas de ingesta" }));
  expect(screen.getByRole("heading", { name: "Clasificación automática NPS" })).toBeInTheDocument();
  expect(screen.getByText("≤6: detractor")).toBeInTheDocument();
  expect(screen.getByText("7–8: neutro")).toBeInTheDocument();
  expect(screen.getByText("≥9: promotor")).toBeInTheDocument();
  expect(screen.queryByRole("spinbutton")).not.toBeInTheDocument();
  await user.selectOptions(screen.getByRole("combobox", { name: "Catálogo" }), screen.getByRole("option", { name: "Equivalencias" }));
  expect(await screen.findByRole("heading", { name: "nps.Palanca" })).toBeInTheDocument();
  expect(screen.getByRole("option", { name: "Subpalanca" })).toBeInTheDocument();
  expect(screen.queryByText("Clasificación NPS")).not.toBeInTheDocument();
});

it("edits NPS column aliases while keeping required status read-only", async () => {
  const user = userEvent.setup();
  render(<SettingsHarness />);

  await user.selectOptions(screen.getByRole("combobox", { name: "Catálogo" }), screen.getByRole("option", { name: "Alias de columnas NPS" }));
  expect(await screen.findByRole("heading", { name: "Fecha" })).toBeInTheDocument();
  expect(screen.getByText("Obligatorio")).toBeInTheDocument();
  expect(screen.getByText("Opcional")).toBeInTheDocument();
  expect(screen.queryByRole("checkbox")).not.toBeInTheDocument();

  const input = screen.getByRole("textbox", { name: "Añadir alias para Fecha" });
  await user.type(input, "Survey Date{Enter}");
  await user.click(screen.getByRole("button", { name: "Guardar alias de columnas" }));

  expect(updateNpsColumnAliases).toHaveBeenCalledWith(
    expect.objectContaining({
      fields: expect.arrayContaining([
        expect.objectContaining({ canonical: "Fecha", aliases: ["Date", "Survey Date"] })
      ])
    }),
    { service_origin: "Bank", service_origin_n1: "Web" }
  );
  expect(screen.getByText("Configuración para Owner Support Company: Bank")).toBeInTheDocument();
  expect(await screen.findByText("Alias de columnas NPS guardados.")).toBeInTheDocument();
});


it("keeps one business gap threshold and commits a valid integer", async () => {
  const user = userEvent.setup();
  render(<SettingsHarness />);
  const catalog = screen.getByRole("combobox", { name: "Catálogo" });
  await user.selectOptions(catalog, "advanced");
  const input = screen.getByRole("spinbutton", { name: /Mínimo.*brechas/i });
  expect(input).toHaveValue(20);
  await user.clear(input);
  await user.type(input, "35{Enter}");
  await user.selectOptions(catalog, "appearance");
  await user.selectOptions(catalog, "advanced");
  expect(screen.getByRole("spinbutton", { name: /Mínimo.*brechas/i })).toHaveValue(35);
});
