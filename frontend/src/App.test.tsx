import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { SWRConfig } from "swr";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import App from "./App";

const contextPayload = {
  default_service_origin: "BBVA México",
  default_service_origin_n2: "",
  default_service_origin_n1: "ENTERPRISE WEB",
  service_origins: ["BBVA México"],
  service_origin_n1_map: { "BBVA México": ["ENTERPRISE WEB"] },
  service_origin_n2_map: { "BBVA México": { "ENTERPRISE WEB": [] } },
  service_origin_n2_options: [],
  available_years: ["Todos", "2026"],
  available_months_by_year: { Todos: ["Todos", "03"], "2026": ["Todos", "03"] },
  causal_default_year: "2026",
  causal_default_month: "03",
  nps_groups: ["Todos", "Detractores", "Neutros", "Promotores"],
  score_channels: ["Todos", "Web", "App"],
  causal_method_options: [
    {
      value: "palanca_touchpoint",
      label: "Por Palanca",
      summary: "La lectura causal organiza la atribución por palanca.",
      flow: "Incidencias -> Touchpoint afectado -> Palanca -> Comentario -> NPS"
    },
    {
      value: "domain_touchpoint",
      label: "Por Subpalanca",
      summary: "La lectura causal fija el touchpoint desde Subpalanca.",
      flow: "Incidencias -> Touchpoint afectado -> Subpalanca -> Comentario -> NPS"
    },
    {
      value: "executive_journeys",
      label: "Journeys de detracción",
      summary: "La lectura causal se reorganiza en journeys de comité.",
      flow: "Incidencias + comentario + tópico NPS -> Journey ejecutivo -> NPS"
    }
  ],
  preferences: {
    service_origin: "BBVA México",
    service_origin_n1: "ENTERPRISE WEB",
    service_origin_n2: "",
    pop_year: "Todos",
    pop_month: "Todos",
    nps_group_choice: "Todos",
    score_channel: "Todos",
    theme_mode: "light",
    downloads_path: "/Users/test/Downloads",
    helix_base_url: "https://itsmhelixbbva-smartit.onbmc.com/smartit/app/#/incidentPV/",
    report_dimension_analysis: "palanca",
    touchpoint_source: "executive_journeys",
    min_similarity: 0.15,
    max_days_apart: 90,
    min_n_nps_gaps: 200,
    min_n_cross_comparisons: 30
  },
  nps_dataset: {
    available: true,
    rows: 26618,
    columns: 17,
    updated_at: "2026-04-17T12:00:00Z",
    status: "completed"
  },
  helix_dataset: {
    available: false,
    rows: 0,
    columns: 0,
    updated_at: null,
    status: "missing",
    source: null
  }
};

const uploadPayload = {
  upload_id: "u-1",
  filename: "NPS Senda - 03Marzo.xlsx",
  file_hash: "hash",
  uploaded_at: "2026-04-17T12:00:00Z",
  parser_version: "2026.04.17",
  status: "completed",
  service_origin: "BBVA México",
  service_origin_n1: "ENTERPRISE WEB",
  service_origin_n2: "",
  total_rows: 26618,
  normalized_rows: 26618,
  inserted_rows: 26618,
  updated_rows: 0,
  duplicate_in_file_rows: 0,
  duplicate_historical_rows: 0,
  extra_columns: ["Browser", "Operating System"],
  missing_optional_columns: [],
  issues: [
    {
      level: "WARN",
      code: "extra_columns_detected",
      message: "Se detectaron columnas adicionales no críticas."
    }
  ]
};

const dashboardPayload = {
  context_label: "Marzo 2026",
  context_pills: [
    "Service origin: BBVA México",
    "N1: ENTERPRISE WEB",
    "N2: -",
    "Año: Todos",
    "Mes: Todos",
    "Grupo: Todos"
  ],
  kpis: {
    samples: 26618,
    nps_average: 4.2,
    classic_nps: -12.5,
    detractor_rate: 0.345,
    neutral_rate: 0.435,
    promoter_rate: 0.22,
    comments: 21967
  },
  overview: {
    daily_kpis_figure: null,
    period_aggregates_figure: null,
    topics_figure: null,
    topics_table: [],
    daily_volume_figure: null,
    daily_volume_mix_figure: null,
    daily_mix_figure: null,
    daily_explanation_bullets: [
      "El periodo arranca con NPS **-12,50** y termina en **4,00**."
    ],
    insight_bullets: []
  },
  scope: {
    cumulative: {
      label: "Datos acumulados hasta Marzo 2026",
      note: "KPIs agregados para el periodo del 2026-01-01 al 2026-03-31.",
      kpis: {
        samples: 50000,
        nps_average: 4.5,
        classic_nps: null,
        detractor_rate: 0.32,
        neutral_rate: 0.42,
        promoter_rate: 0.26,
        detractor_count: 16000,
        promoter_count: 13000,
        comments: 50000
      }
    },
    historical: {
      label: "Febrero 2026",
      note: "KPIs agregados del período anterior (01/02/2026 a 28/02/2026)",
      kpis: {
        samples: 36872,
        nps_average: 4.7,
        classic_nps: -6.0,
        detractor_rate: 0.32,
        neutral_rate: 0.42,
        promoter_rate: 0.26,
        comments: 12577
      }
    },
    period: {
      label: "Marzo 2026",
      base_label: "Febrero 2026",
      show_deltas: true,
      note: "KPIs agregados del período (01/03/2026 a 31/03/2026)",
      kpis: {
        samples: 26618,
        nps_average: 4.2,
        classic_nps: -12.5,
        detractor_rate: 0.345,
        neutral_rate: 0.435,
        promoter_rate: 0.22,
        comments: 21967
      },
      deltas: {
        nps_average: { value: -0.3, direction: "down", favorable: false },
        classic_nps: { value: -6.5, direction: "down", favorable: false },
        detractor_rate: { value: 0.025, direction: "up", favorable: false },
        neutral_rate: { value: 0.015, direction: "up", favorable: true },
        promoter_rate: { value: -0.04, direction: "down", favorable: false },
        comments: { value: 21967, direction: "up", favorable: null }
      }
    }
  },
  cohorts: {},
  gaps: {
    has_data: true,
    gap_column_label: "Brecha vs Base [Febrero 2026]",
    min_n: 30,
    table: [
      {
        value: "Acceso",
        n: 120,
        detractors: 48,
        sample_share: 0.25,
        promoter_rate: 0.2,
        detractor_rate: 0.4,
        nps: -20,
        gap_vs_base: -14
      }
    ]
  },

  controls: {
    dimensions: ["Palanca", "Subpalanca", "Canal", "UsuarioDecisión"],
    cohort_rows: ["Palanca", "Subpalanca"],
    cohort_columns: ["Canal", "Usuario", "NPSGROUP"],
    min_n: 200,
    min_n_cross: 30
  },
  empty_state: ""
};

const tablePayload = {
  dataset_kind: "nps",
  total_rows: 2,
  offset: 0,
  limit: 200,
  columns: ["ID", "Fecha", "NPS", "Palanca"],
  rows: [
    { ID: "1", Fecha: "2026-03-01T10:00:00", NPS: 2, Palanca: "Acceso" },
    { ID: "2", Fecha: "2026-03-02T10:00:00", NPS: 10, Palanca: "Atención" }
  ],
  has_more: false
};

const linkingPayloadAvailable = {
  available: true,
  context_pills: [
    "Service origin: BBVA México",
    "N1: ENTERPRISE WEB",
    "N2: -",
    "Año: Todos",
    "Mes: Todos",
    "Grupo: Todos"
  ],
  focus_group: "detractor",
  focus_label: "% detractores",
  empty_state: "",
  causal_method: {
    value: "executive_journeys",
    label: "Journeys de detracción",
    summary: "La lectura causal se reorganiza en journeys de comité.",
    flow: "Incidencias + comentario + tópico NPS -> Journey ejecutivo -> NPS"
  },
  navigation: [
    { id: "situation", label: "Situación del periodo" },
    { id: "entity-summary", label: "Journeys de detracción" },
    { id: "scenarios", label: "Evidencia por escenario" }
  ],
  kpis: {
    responses: 26618,
    incidents: 233,
    linked_pairs: 34,
    average_focus_rate: 0.1524
  },
  situation: {
    narrative: {
      kicker: "Evidencia observada",
      title: "2 journeys de detracción con vínculos para detractores",
      summary: "La política Helix↔VoC está fijada en similitud ≥ 0.20.",
      metrics: [
        {
          label: "Método de agrupación",
          value: "Journeys de detracción",
          hint: "Incidencias + comentario + tópico NPS -> Journey ejecutivo -> NPS"
        },
        { label: "Respuestas analizadas", value: "26618" },
        { label: "Comentarios enlazados", value: "22" },
        { label: "Incidencias del periodo", value: "233" },
        { label: "Incidencias con match", value: "20" },
        { label: "Vínculos semánticos", value: "30" },
        { label: "% detractores medio", value: "15.2%" }
      ]
    },
    metadata: [
      {
        label: "Flujo de evidencia",
        value: "Incidencias + comentario + tópico NPS -> Journey ejecutivo -> NPS"
      },
      { label: "Foco analítico", value: "Journeys de detracción" }
    ],
    figure: null,
    note: "El método causal activo transforma la evidencia en journeys ejecutivos con foco de comité.",
    evidence: {
      title: "Evidencias",
      subtitle: "Diez tópicos afectados con mayor evidencia.",
      rows: [{ nps_topic: "Consulta > Estado de cuenta / comprobantes", Respuestas: 132, "Tasa foco": 0.21 }]
    }
  },
  entity_summary: {
    title: "Journeys de detracción",
    subtitle: "Cada escenario resume un journey del catálogo y su evidencia NPS y Helix.",
    kpis: [
      { label: "Journeys de detracción", value: "6" },
      { label: "Touchpoints cubiertos", value: "4" },
      { label: "Vínculos semánticos", value: "34" }
    ],
    figure_title: "Vínculos semánticos por journey",
    figure: null,
    table_title: "Detalle de journeys de detracción",
    empty_state: "No hay journeys de detracción con vínculos semánticos en esta ventana.",
    table: [
      {
        "Journey de detracción": "Uso / Edo de Cuenta",
        "Touchpoint del catálogo": "Consulta",
        "Vínculos semánticos": 18
      }
    ]
  },
  scenarios: {
    title: "Evidencia por escenario",
    subtitle: "Escenarios priorizados bajo la lectura causal journeys de detracción.",
    cards: [
      {
        chain_key: "chain-1",
        rank: 1,
        title: "Operativa crítica fallida",
        statement: "Operativa -> transferencias / pagos / firma -> error funcional o timeout.",
        linked_incidents: 12,
        linked_comments: 12,
        linked_pairs: 16,
        focus_rate_high_incidence: 0.6,
        support_organizations: "VoC + Analitica",
        identity_rows: [
          { label: "Tópico NPS ancla", value: "Pagos > Transferencias" },
          { label: "Organizaciones responsables observadas", value: "VoC + Analitica" }
        ],
        flow_steps: [
          "(12) Incidencias + comentarios",
          "Uso / Edo de Cuenta",
          "Consulta / Operativa / Error funcional",
          "Comentarios VoC"
        ],
        spotlight_metrics: [
          { label: "Journey de detracción", value: "Uso / Edo de Cuenta" },
          {
            label: "Tópico NPS ancla",
            value: "Pagos/ Transferencias > Faltan detalles de movimientos"
          },
          { label: "Touchpoint afectado", value: "Consulta" },
          { label: "Delta NPS", value: "-0.0" },
          { label: "Vínculos semánticos", value: "16" },
        ],
        incident_records: [
          {
            incident_id: "INC000104355468",
            summary: "ACOTAMIENTO IRD El usuario Mario Alberto Santillan Medina...",
            incident_id__href:
              "https://itsmhelixbbva-smartit.onbmc.com/smartit/app/#/incidentPV/IDGH5CDNHIEUEAT3VXLMT3VXLM0OU5"
          }
        ],
        comment_records: [
          {
            comment_id: "1",
            date: "2026-03-26",
            nps: "0",
            group: "DETRACTOR",
            palanca: "Transferencias",
            subpalanca: "Pagos / firma",
            comment: "AL DESCARGAR EL ESTADO DE CUENTA ME DIRECCIONA..."
          }
        ],
      },
      {
        chain_key: "chain-2",
        rank: 2,
        title: "Fricción en consulta de saldos",
        statement: "Consulta -> saldo / disponibilidad -> retraso de actualización.",
        linked_incidents: 8,
        linked_comments: 10,
        linked_pairs: 14,
        focus_rate_high_incidence: 0.52,
        support_organizations: "Canal Digital",
        flow_steps: [
          "(8) Incidencias + comentarios",
          "Consulta de saldos",
          "Consulta / Disponibilidad / Saldos",
          "Comentarios VoC"
        ],
        spotlight_metrics: [
          { label: "Journey de detracción", value: "Consulta de saldos" },
          { label: "Tópico NPS ancla", value: "Consulta > Estado de cuenta / comprobantes" },
          { label: "Touchpoint afectado", value: "Consulta" },
          { label: "Delta NPS", value: "-0.0" },
          { label: "Vínculos semánticos", value: "14" },
        ],
        incident_records: [
          {
            incident_id: "INC000104231684",
            summary: "ACOTAMIENTO IRD...",
            url: "https://itsmhelixbbva-smartit.onbmc.com/smartit/app/#/incidentPV/IDGH5CDNHIEUEAT3VXLMT3VXLM0OU4"
          }
        ],
        comment_records: [
          {
            comment_id: "2",
            date: "2026-03-25",
            nps: "2",
            group: "DETRACTOR",
            palanca: "Consulta",
            subpalanca: "Saldos",
            comment: "Los saldos tardan mucho en reflejarse."
          }
        ],
      }
    ]
  }
};

describe("App", () => {
  const createObjectUrl = vi.fn(() => "blob:report");
  const revokeObjectUrl = vi.fn();
  const anchorClick = vi.fn();
  let currentLinkingPayload: Record<string, unknown>;
  let currentUploads: Array<typeof uploadPayload>;

  beforeEach(() => {
    currentLinkingPayload = {
      available: false,
      context_pills: [],
      focus_group: "Todos",
      focus_label: "Sin foco",
      empty_state: "Sin base cruzada",
      kpis: {},
      ranking_table: [],
      evidence_table: [],
      journey_routes_table: [],
      top_topic: ""
    };
    currentUploads = [uploadPayload];
    vi.stubGlobal(
      "URL",
      Object.assign(URL, {
        createObjectURL: createObjectUrl,
        revokeObjectURL: revokeObjectUrl
      })
    );
    vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(anchorClick);
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        if (url.includes("/api/dashboard/context")) {
          return new Response(JSON.stringify(contextPayload));
        }
        if (new URL(url, "http://localhost").pathname === "/api/uploads/helix") {
          return new Response(JSON.stringify([]));
        }
        if (new URL(url, "http://localhost").pathname === "/api/uploads" && init?.method !== "POST") {
          return new Response(JSON.stringify(currentUploads));
        }
        if (url.includes("/api/uploads/nps/") && url.endsWith("/replace") && init?.method === "POST") {
          const replaced = {
            ...currentUploads[0],
            status: "completed",
            inserted_rows: 10,
            issues: [{ level: "INFO", code: "previous_upload_replaced", message: "Carga sustituida." }]
          };
          currentUploads = [replaced];
          return new Response(JSON.stringify(replaced));
        }
        if (url.includes("/api/dashboard/nps")) {
          return new Response(JSON.stringify(dashboardPayload));
        }
        if (url.includes("/api/dashboard/linking")) {
          return new Response(JSON.stringify(currentLinkingPayload));
        }
        if (url.includes("/api/dashboard/data/")) {
          return new Response(JSON.stringify(tablePayload));
        }
        if (url.includes("/api/preferences") && init?.method === "PUT") {
          return new Response(init.body as BodyInit, {
            headers: { "Content-Type": "application/json" }
          });
        }
        if (url.includes("/api/dashboard/report/pptx")) {
          return new Response("pptx-content", {
            headers: {
              "Content-Disposition": 'attachment; filename="reporte-ejecutivo.pptx"'
            }
          });
        }
        if (url.includes("/api/dashboard/publication.zip")) {
          return new Response("publication-content", {
            headers: {
              "Content-Disposition": 'attachment; filename="nps-lens-publicacion.zip"'
            }
          });
        }
        throw new Error(`Unhandled fetch ${url}`);
      })
    );
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  function filterControl(label: string) {
    return screen.getByTestId("analysis-filters").querySelector<HTMLSelectElement>(`select[aria-label="${label}"]`);
  }

  // A status message may survive the start of another SWR request. Synchronize
  // with the actual enabled dashboard and the hydrated scope, not the message alone.
  async function waitForInitialDashboard(month = "03") {
    await waitFor(() => {
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
      expect(screen.getByRole("tab", { name: "Evolución", selected: true })).toBeEnabled();
      expect(screen.getByTestId("generate-report-button")).toBeEnabled();
      expect(filterControl("Año")).toHaveValue("2026");
      expect(filterControl("Mes")).toHaveValue(month);
      expect(screen.getByText("KPIs agregados para el periodo del 2026-01-01 al 2026-03-31.")).toBeInTheDocument();
    });
  }

  async function clickReady(
    user: ReturnType<typeof userEvent.setup>,
    role: "button" | "tab",
    name: string | RegExp
  ) {
    // Re-query on every retry: the imperative filter/geography hosts replace nodes.
    const control = await waitFor(() => {
      const current = screen.getByRole(role, { name });
      expect(current).toBeEnabled();
      return current;
    });
    await user.click(control);
  }

  async function applyFilter(user: ReturnType<typeof userEvent.setup>, label: string, value: string) {
    const opener = await waitFor(() => {
      const current = screen.getByTestId("analysis-filters")
        .querySelector<HTMLButtonElement>('button[aria-haspopup="dialog"]');
      expect(current).toBeEnabled();
      return current!;
    });
    await user.click(opener);
    fireEvent.change(filterControl(label)!, { target: { value } });
    await clickReady(user, "button", "Aplicar filtros");
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Filtros" })).not.toBeInTheDocument());
  }

  function renderApp() {
    return render(
      <SWRConfig value={{ provider: () => new Map(), dedupingInterval: 0 }}>
        <App />
      </SWRConfig>
    );
  }

  it("keeps empty-period filters and navigation usable even with a legacy empty payload", async () => {
    const user = userEvent.setup();
    const fetchMock = vi.mocked(globalThis.fetch);
    const fallback = fetchMock.getMockImplementation()!;
    const emptyMessage = "No hay datos cargados para el contexto y filtros seleccionados.";
    fetchMock.mockImplementation(async (input, init) => {
      if (String(input).includes("/api/dashboard/nps")) {
        return new Response(JSON.stringify({
          ...dashboardPayload, overview: {}, cohorts: {}, gaps: {}, controls: undefined,
          empty_state: emptyMessage
        }));
      }
      return fallback(input, init);
    });
    renderApp();
    await waitFor(() => expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/));
    await clickReady(user, "tab", "Comparativas cruzadas");
    expect(screen.getByText(emptyMessage)).toBeInTheDocument();
    await clickReady(user, "button", "Comentarios");
    await clickReady(user, "tab", "Brechas NPS");
    expect(screen.getByText(emptyMessage)).toBeInTheDocument();
    expect(screen.getByTestId("analysis-filters")).toBeInTheDocument();
  });

  it("keeps a concrete month when switching to a company without the previous month", async () => {
    const user = userEvent.setup();
    const fetchMock = vi.mocked(globalThis.fetch);
    const fallback = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/dashboard/context") {
        const month = url.searchParams.get("service_origin") === "BBVA Argentina" ? "08" : "09";
        return new Response(JSON.stringify({
          ...contextPayload,
          service_origins: ["BBVA México", "BBVA Argentina"],
          available_months_by_year: { Todos: ["Todos", month], "2026": ["Todos", month] }
        }));
      }
      return fallback(input, init);
    });
    renderApp();
    await waitForInitialDashboard("09");
    await clickReady(user, "button", /^Argentina$/);
    await waitFor(() => {
      expect(screen.getByRole("button", { name: /^Argentina$/, pressed: true })).toBeEnabled();
      expect(filterControl("Mes")).toHaveValue("08");
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
    });
    await clickReady(user, "button", "Informes: Generar reporte en PowerPoint");
    await waitFor(() => expect(fetchMock.mock.calls.some(([input]) => {
      const url = new URL(String(input), "http://localhost");
      return url.pathname === "/api/dashboard/report/pptx" &&
        url.searchParams.get("service_origin") === "BBVA Argentina" && url.searchParams.get("pop_month") === "08";
    })).toBe(true));
    await waitFor(() => {
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
      expect(screen.getByTestId("status-copy")).toHaveTextContent("Informe descargado correctamente.");
    });
    await applyFilter(user, "Mes", "Todos");
    await waitFor(() => {
      expect(filterControl("Mes")).toHaveValue("Todos");
      expect(screen.getByTestId("analysis-filters")).toHaveTextContent("Mes: Todos");
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
    });
  });

  it("keeps Administration transversal and scopes company operations independently of Insights", async () => {
    const user = userEvent.setup();
    const fetchMock = vi.mocked(globalThis.fetch);
    const fallback = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation(async (input, init) => {
      const url = new URL(String(input), "http://localhost");
      if (url.pathname === "/api/dashboard/context") {
        const month = url.searchParams.get("service_origin") === "BBVA Argentina" ? "08" : "03";
        return new Response(JSON.stringify({
          ...contextPayload,
          service_origins: ["BBVA México", "BBVA Argentina"],
          available_months_by_year: { Todos: ["Todos", month], "2026": ["Todos", month] }
        }));
      }
      if (url.pathname === "/api/uploads") {
        return new Response(JSON.stringify(url.searchParams.get("service_origin") === "BBVA Argentina" ? [] : currentUploads));
      }
      return fallback(input, init);
    });
    renderApp();
    await waitForInitialDashboard();
    await clickReady(user, "button", "Administración");
    expect(screen.queryByRole("button", { name: /^México$/ })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Argentina$/ })).not.toBeInTheDocument();
    expect(screen.queryByRole("combobox", { name: /^Compañía$/ })).not.toBeInTheDocument();
    expect(screen.queryByTestId("analysis-filters")).not.toBeInTheDocument();
    expect(screen.getByTestId("generate-report-button")).toBeInTheDocument();
    expect(screen.getByTestId("generate-report-button").nextElementSibling).toBe(screen.getByRole("button", { name: "Administración" }));
    expect(screen.getByTestId("generate-report-button").closest("nav")).toHaveClass("main-nav");
    await clickReady(user, "tab", "Logs");
    expect(screen.queryByRole("group", { name: "Geografías" })).not.toBeInTheDocument();
    expect(screen.queryByTestId("analysis-filters")).not.toBeInTheDocument();
    await user.selectOptions(screen.getByLabelText("Registro"), "history");
    expect(screen.getByRole("button", { name: /^México$/, pressed: true })).toBeEnabled();
    expect(screen.getByRole("button", { name: /^Argentina$/, pressed: false })).toBeEnabled();
    expect(screen.queryByRole("combobox", { name: /^Compañía$/ })).not.toBeInTheDocument();
    expect(filterControl("Tipo de NPS")).toHaveValue("canal");
    expect(filterControl("Año")).toBeNull();
    expect(filterControl("Mes")).toBeNull();
    await clickReady(user, "tab", "Datos");
    await clickReady(user, "button", /^Argentina$/);
    await waitFor(() => {
      expect(screen.getByRole("button", { name: /^Argentina$/, pressed: true })).toBeEnabled();
      expect(filterControl("Mes")).toHaveValue("08");
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
      expect(fetchMock.mock.calls.some(([input]) => {
        const url = new URL(String(input), "http://localhost");
        return url.pathname === "/api/dashboard/data/nps" &&
          url.searchParams.get("service_origin") === "BBVA Argentina" && url.searchParams.get("pop_month") === "08";
      })).toBe(true);
    });
    expect(screen.getByRole("button", { name: /^México$/, pressed: false })).toBeEnabled();
    expect(screen.queryByRole("combobox", { name: /^Compañía$/ })).not.toBeInTheDocument();
    await clickReady(user, "button", "Informes: Generar reporte en PowerPoint");
    await waitFor(() => {
      expect(fetchMock.mock.calls.some(([input]) => {
        const url = new URL(String(input), "http://localhost");
        return url.pathname === "/api/dashboard/report/pptx" &&
          url.searchParams.get("service_origin") === "BBVA México" && url.searchParams.get("pop_month") === "03";
      })).toBe(true);
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
    });
    expect(screen.getByRole("button", { name: "Administración" })).toHaveAttribute("aria-current", "page");
    await clickReady(user, "button", "Evolución NPS");
    await waitForInitialDashboard();
    expect(screen.getByRole("button", { name: /^México$/, pressed: true })).toBeEnabled();
    expect(screen.queryByRole("combobox", { name: /^Compañía$/ })).not.toBeInTheDocument();
    await clickReady(user, "button", "Administración");
    await waitFor(() => {
      expect(screen.getByRole("button", { name: /^Argentina$/, pressed: true })).toBeEnabled();
      expect(filterControl("Mes")).toHaveValue("08");
      expect(screen.getByRole("tab", { name: "Datos", selected: true })).toBeEnabled();
    });
  });

  it("renders restored navigation, filters, traceability and uploads", async () => {
    const user = userEvent.setup();
    const fetchMock = globalThis.fetch as ReturnType<typeof vi.fn>;
    renderApp();

    await waitForInitialDashboard();
    await waitFor(() =>
      expect(screen.getByTestId("status-copy")).toHaveTextContent(/Producto sincronizado con histórico persistente/i)
    );

    expect(screen.getByRole("heading", { name: /NPS Lens/i })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Administración" })).toBeInTheDocument();
    expect(screen.queryByRole("tab", { name: "Media semanal" })).not.toBeInTheDocument();
    expect(screen.getByRole("tab", { name: "Evolución" })).toBeInTheDocument();
    expect(screen.getByRole("tab", { name: "Comparativas cruzadas" })).toBeInTheDocument();
    expect(
      screen.queryByRole("tab", { name: "Evolución promotores vs detractores" })
    ).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Evolución NPS" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Comentarios" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Insights operativos" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: /^México$/ })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByTestId("analysis-filters")).toHaveTextContent("Mes: Marzo");
    expect(screen.queryByRole("dialog", { name: "Filtros" })).not.toBeInTheDocument();
    expect(screen.queryByRole("listbox", { name: "N2" })).not.toBeInTheDocument();
    await waitFor(() => {
      expect(filterControl("Año")!).toHaveValue("2026");
      expect(filterControl("Mes")!).toHaveValue("03");
    });
    // Bootstrap resolves the persisted default; hydration then requests the
    // explicit population. Assert both scopes, not an unrestricted call count.
    const contextRequests = fetchMock.mock.calls
      .map(([input]) => new URL(String(input), "http://localhost"))
      .filter(url => url.pathname === "/api/dashboard/context")
      .map(url => ({
        owner: url.searchParams.get("service_origin"),
        survey: url.searchParams.get("survey_type")
      }));
    expect(contextRequests).toEqual([
      { owner: null, survey: "canal" },
      { owner: "BBVA México", survey: "canal" }
    ]);
    expect(
      filterControl("Mes")!.querySelector('option[value="03"]')
    ).toHaveTextContent("Marzo");
    expect(screen.getAllByText("Score Medio").length).toBeGreaterThan(0);
    expect(screen.getAllByText("NPS").length).toBeGreaterThan(0);
    expect(screen.getAllByText("Comentarios").length).toBeGreaterThan(0);
    expect(screen.queryByRole("heading", { name: "Febrero 2026" })).not.toBeInTheDocument();
    expect(screen.getByText("Variaciones respecto a Febrero 2026.")).toBeInTheDocument();
    expect(screen.getByText("Marzo 2026")).toBeInTheDocument();
    expect(
      screen.getByText("KPIs agregados para el periodo del 2026-01-01 al 2026-03-31.")
    ).toBeInTheDocument();
    await clickReady(user, "button", "Comentarios");
    await waitFor(() => {
      expect(screen.getByRole("tab", { name: "Qué dicen los clientes", selected: true })).toBeEnabled();
      expect(filterControl("Grupo Score")).toHaveValue("Detractores");
    });
    expect(screen.getByTestId("analysis-filters")).toHaveTextContent("Canal: Todos");
    expect(filterControl("Canal")!).toHaveValue("Todos");
    expect(filterControl("Grupo Score")!).toHaveValue("Detractores");
    expect(screen.getByRole("tab", { name: "Brechas NPS" })).toBeInTheDocument();
    expect(screen.queryByRole("tab", { name: "Comparativas cruzadas" })).not.toBeInTheDocument();
    expect(screen.getByRole("tab", { name: "Qué dicen los clientes" })).toBeInTheDocument();
    expect(screen.queryByRole("tab", { name: "Oportunidades priorizadas" })).not.toBeInTheDocument();

    await clickReady(user, "tab", "Brechas NPS");
    await waitFor(() => {
      expect(screen.getByRole("tab", { name: "Brechas NPS", selected: true })).toBeEnabled();
      expect(filterControl("Dimensión")).toHaveValue("Palanca");
    });
    expect(filterControl("Grupo Score")).toBeNull();
    expect(filterControl("Canal")!).toHaveValue("Todos");
    expect(filterControl("Dimensión")!).toHaveValue("Palanca");
    for (const column of [
      "Peso en la muestra",
      "Total opiniones [Marzo 26]",
      "Opiniones detractoras [Marzo 26]",
      "% promotor [Marzo 26]",
      "% detractor [Marzo 26]",
      "NPS [Marzo 26]",
      "Brecha vs Base [Febrero 2026]"
    ]) {
      expect(screen.getByRole("columnheader", { name: column })).toBeInTheDocument();
    }
    expect(screen.getByRole("cell", { name: "48" })).toBeInTheDocument();
    expect(screen.getByText(/Mínimo: 30 respuestas válidas por tópico en cada mes/)).toBeInTheDocument();

    await applyFilter(user, "Canal", "App");
    await waitFor(() => {
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
      expect(screen.getByTestId("analysis-filters")).toHaveTextContent("Canal: Móvil");
      expect(filterControl("Canal")).toHaveValue("App");
      expect(screen.getByRole("tab", { name: "Brechas NPS", selected: true })).toBeEnabled();
    });
    await clickReady(user, "button", "Evolución NPS");
    await waitFor(() => expect(filterControl("Canal")).toHaveValue("App"));
    expect(screen.getByTestId("analysis-filters")).toHaveTextContent("Canal: Móvil");
    await clickReady(user, "button", "Evidencia Helix ↔ VoC");
    await waitFor(() => {
      expect(screen.getByText("Sin base cruzada")).toBeInTheDocument();
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
      expect(filterControl("Método de agrupación")).toHaveValue("executive_journeys");
    });
    expect(filterControl("Canal")!).toHaveValue("App");
    expect(filterControl("Grupo Score")).toBeNull();
    expect(screen.queryByLabelText("Método de vinculación")).not.toBeInTheDocument();
    expect(screen.queryByLabelText("Clasificación de comentarios")).not.toBeInTheDocument();
    expect(screen.queryByLabelText("Importar ZIP de vínculos evaluados")).not.toBeInTheDocument();

    await clickReady(user, "button", "Administración");
    expect(screen.queryByRole("dialog", { name: "Filtros" })).not.toBeInTheDocument();
    await clickReady(user, "tab", "Logs");
    await user.selectOptions(screen.getByLabelText("Registro"), "history");
    expect(screen.getByLabelText("Registro")).toHaveValue("history");
    expect(screen.getByRole("heading", { name: "Histórico de cargas", level: 2 })).toBeInTheDocument();
    await clickReady(user, "button", "Ver issues");
    expect(screen.getByLabelText("Registro")).toHaveValue("traceability");

    await waitFor(() => expect(screen.getByTestId("selected-upload-name")).toHaveTextContent(
      "NPS Senda - 03Marzo.xlsx"
    ));
    expect(screen.getByTestId("selected-issues-list")).toHaveTextContent(
      "extra_columns_detected"
    );
    await clickReady(user, "tab", "Ingesta");
    await clickReady(user, "tab", "Publicación Web");
    expect(filterControl("Tipo de NPS")).toHaveValue("canal");
    expect(filterControl("Canal")).toHaveValue("App");
    expect(screen.getByRole("heading", { name: "Preparar la edición para la WebApp" })).toBeInTheDocument();
    expect(screen.getByText("30 MB")).toBeInTheDocument();
    expect(screen.getByText("Incluida")).toBeInTheDocument();
    await clickReady(user, "button", "Generar y descargar edición");
    await waitFor(() => expect(fetchMock.mock.calls.some(([input]) => {
      const url = new URL(String(input), "http://localhost");
      return url.pathname === "/api/dashboard/publication.zip" &&
        url.searchParams.get("service_origin") === "BBVA México" &&
        url.searchParams.get("survey_type") === "canal" &&
        url.searchParams.get("score_channel") === "App" &&
        url.searchParams.get("pop_year") === "2026" &&
        url.searchParams.get("pop_month") === "03";
    })).toBe(true));
    await waitFor(() => {
      expect(screen.getByTestId("status-copy")).toHaveTextContent("Publicación Web descargada correctamente.");
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
    });

    await clickReady(user, "tab", "Datos");
    await waitFor(() => expect(screen.getByTestId("data-table")).toHaveTextContent("Acceso"));
  });

  it("downloads the restored executive report from the top bar", async () => {
    const user = userEvent.setup();
    const fetchMock = globalThis.fetch as ReturnType<typeof vi.fn>;

    renderApp();

    await waitForInitialDashboard();
    await waitFor(() =>
      expect(screen.getByTestId("status-copy")).toHaveTextContent(/Producto sincronizado con histórico persistente/i)
    );

    await clickReady(user, "button", /Generar reporte en PowerPoint/i);

    await waitFor(() =>
      expect(
        fetchMock.mock.calls.some(([input]) =>
          String(input).includes("/api/dashboard/report/pptx")
        )
      ).toBe(true)
    );
    await waitFor(() => {
      expect(createObjectUrl).toHaveBeenCalled();
      expect(anchorClick).toHaveBeenCalled();
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
      expect(screen.getByTestId("status-copy")).toHaveTextContent("Informe descargado correctamente.");
    });
  });

  it("shows the operational state while loading and unlocks actions when stable", async () => {
    const fetchMock = vi.mocked(globalThis.fetch);
    const fallback = fetchMock.getMockImplementation()!;
    let releaseDashboard!: () => void;
    const dashboardGate = new Promise<void>(resolve => { releaseDashboard = resolve; });
    fetchMock.mockImplementation(async (input, init) => {
      if (String(input).includes("/api/dashboard/nps")) await dashboardGate;
      return fallback(input, init);
    });

    renderApp();
    try {
      expect(screen.getByTestId("operational-state")).toHaveTextContent("SINCRONIZANDO");
      expect(screen.getByTestId("generate-report-button")).toBeDisabled();
      // Hold the real dashboard request until the loading state has been observed.
      await waitFor(() => expect(fetchMock.mock.calls.some(([input]) =>
        String(input).includes("/api/dashboard/nps")
      )).toBe(true));
      expect(screen.getByTestId("operational-state")).toHaveTextContent("SINCRONIZANDO");
      expect(screen.getByRole("button", { name: "Administración" })).toBeDisabled();
      expect(screen.getByTestId("generate-report-button")).toBeDisabled();
      expect(screen.queryByRole("tab", { name: "Evolución" })).not.toBeInTheDocument();
    } finally {
      releaseDashboard();
    }
    await waitForInitialDashboard();
  });

  it("allows an administrator to replace a duplicate upload after confirmation", async () => {
    const user = userEvent.setup();
    currentUploads = [
      {
        ...uploadPayload,
        status: "duplicate_upload",
        inserted_rows: 0,
        issues: [{ level: "WARN", code: "duplicate_upload", message: "Ya cargado." }]
      }
    ];
    vi.stubGlobal("confirm", vi.fn(() => true));
    const fetchMock = globalThis.fetch as ReturnType<typeof vi.fn>;

    renderApp();
    await waitForInitialDashboard();
    await clickReady(user, "button", "Administración");
    await clickReady(user, "tab", "Logs");
    await user.selectOptions(screen.getByLabelText("Registro"), "history");
    await clickReady(user, "button", "Ver issues");
    await clickReady(user, "button", "Reemplazar carga anterior");

    await waitFor(() =>
      expect(
        fetchMock.mock.calls.some(
          ([input, init]) =>
            String(input).endsWith("/api/uploads/nps/u-1/replace") && init?.method === "POST"
        )
      ).toBe(true)
    );
    await waitFor(() =>
      expect(screen.queryByRole("button", { name: "Reemplazar carga anterior" })).not.toBeInTheDocument()
    );
  });

  it("renders the linking workspace with method-driven situation and scenarios", async () => {
    const user = userEvent.setup();
    currentLinkingPayload = linkingPayloadAvailable;

    renderApp();

    await waitForInitialDashboard();
    await waitFor(() =>
      expect(screen.getByTestId("status-copy")).toHaveTextContent(/Producto sincronizado con histórico persistente/i)
    );

    await clickReady(user, "button", "Evidencia Helix ↔ VoC");
    await waitFor(() =>
      expect(screen.getByText("2 journeys de detracción con vínculos para detractores")).toBeInTheDocument()
    );
    expect(filterControl("Método de agrupación")!).toHaveValue("executive_journeys");
    expect(screen.getByText("Respuestas analizadas")).toBeInTheDocument();
    const linkedCommentsMetric = screen.getByText("Comentarios enlazados");
    const incidentsMetric = screen.getByText("Incidencias del periodo");
    const linksMetric = screen.getByText("Vínculos semánticos");
    const focusMetric = screen.getByText("% detractores medio");
    expect(
      Boolean(linkedCommentsMetric.compareDocumentPosition(incidentsMetric) & Node.DOCUMENT_POSITION_FOLLOWING)
    ).toBe(true);
    expect(
      Boolean(linksMetric.compareDocumentPosition(focusMetric) & Node.DOCUMENT_POSITION_FOLLOWING)
    ).toBe(true);
    expect(screen.getByText(/Flujo de evidencia:/i)).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Timeline causal (diario)" })).not.toBeInTheDocument();
    expect(
      screen.queryByText("No hay suficiente base cruzada para construir el timeline causal.")
    ).not.toBeInTheDocument();
    expect(screen.queryByText("Asociaciones temporales observadas")).not.toBeInTheDocument();
    expect(screen.getByText("Evidencias")).toBeInTheDocument();

    await clickReady(user, "tab", "Journeys de detracción");
    expect(screen.getByText("Detalle de journeys de detracción")).toBeInTheDocument();
    expect(screen.getByText("Uso / Edo de Cuenta")).toBeInTheDocument();

    expect(screen.queryByRole("tab", { name: "Análisis de Tópicos de NPS afectados" })).not.toBeInTheDocument();

    await clickReady(user, "tab", "Evidencia por escenario");
    expect(
      screen.queryByText("2 journeys de detracción con vínculos para detractores")
    ).not.toBeInTheDocument();
    expect(screen.getAllByText("Operativa crítica fallida").length).toBeGreaterThan(0);
    expect(screen.getByText(/VoC \+ Analitica/i)).toBeInTheDocument();
    expect(screen.queryByText("Escenario activo")).not.toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "12 incidencias enlazadas" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "12 comentarios enlazados" })).toBeInTheDocument();
    expect(screen.queryByText(/Los IDs abren la incidencia original en Helix/i)).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Tabla" })).toHaveClass("is-active");
    expect(screen.getAllByRole("link", { name: "INC000104355468" })).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          href: "https://itsmhelixbbva-smartit.onbmc.com/smartit/app/#/incidentPV/IDGH5CDNHIEUEAT3VXLMT3VXLM0OU5"
        })
      ])
    );
  });
  it("keeps an export failure visible when generation finishes", async () => {
    const fetchMock = globalThis.fetch as ReturnType<typeof vi.fn>;
    const fetcher = fetchMock.getMockImplementation() as (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
    fetchMock.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) =>
      String(input).includes("/api/dashboard/report/pptx")
        ? Response.json({detail: "No se pudo guardar la presentación"}, {status: 500})
        : fetcher(input, init));
    renderApp();
    await waitForInitialDashboard();
    await clickReady(userEvent.setup(), "button", /Generar reporte en PowerPoint/i);
    await waitFor(() => {
      expect(screen.getByTestId("error-banner")).toHaveTextContent("No se pudo guardar la presentación");
      expect(screen.getByTestId("operational-state")).toHaveTextContent(/^OPERATIVO$/);
    });
  });

  it.each([false, true])("keeps Evidence free of preparation controls and respects linking readiness=%s", async (ready) => {
    const fetchMock = globalThis.fetch as ReturnType<typeof vi.fn>;
    const fetcher = fetchMock.getMockImplementation() as (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
    let engine = "rules";
    fetchMock.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.includes("/api/taxonomy/helix/engine")) {
        if (init?.method === "PUT") engine = new URL(url, "http://localhost").searchParams.get("engine")!;
        return Response.json({active:"SOURCE",selected_engine:engine,ready,linking_ready:ready,total:2,received:ready ? 2 : 1,reason:ready ? "" : "Clasificación pendiente"});
      }
      return fetcher(input, init);
    });
    renderApp();
    const user = userEvent.setup();
    await waitForInitialDashboard();
    expect(screen.queryByRole("switch", {name:"Vinculación con LLM"})).not.toBeInTheDocument();
    await clickReady(user, "button", "Evidencia Helix ↔ VoC");
    const toggle = await screen.findByRole("switch", {name:"Vinculación con LLM"});
    await screen.findByText(/Marco:/);
    if (ready) await waitFor(() => expect(toggle).toBeEnabled());
    else expect(toggle).toBeDisabled();
    expect(screen.queryByRole("button", {name:"Preparar vínculos de este ámbito"})).not.toBeInTheDocument();
    expect(screen.queryByRole("button", {name:"Cerrar preparación"})).not.toBeInTheDocument();
    expect(screen.queryByRole("heading", {name:"Clasifica incidencias"})).not.toBeInTheDocument();
    expect(screen.queryByLabelText("Importar ZIP de incidencias clasificadas")).not.toBeInTheDocument();
    expect(toggle.closest(".classification-engine")).toBeInTheDocument();
    expect(toggle.closest('[data-testid="analysis-filters"]')).toBeNull();
    if (!ready) return;
    await user.click(toggle);
    await waitFor(() => expect(toggle).toBeChecked());
    expect(fetchMock).toHaveBeenCalledWith(expect.stringMatching(/helix\/engine\?.*engine=llm/), expect.objectContaining({method:"PUT"}));
  });

});
