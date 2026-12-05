import { BRAND } from "./brand";
import { icons } from "./design/icons.js";
import biaLogo from "./assets/brand/bia.svg";
import { ClassificationEngineControl } from "./components/ClassificationEngineControl";
import { startTransition, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import useSWR, { useSWRConfig } from "swr";

import {
  DEFAULT_MIN_N_NPS_GAPS,
  downloadExecutiveReport,
  downloadWebPublication,
  deleteHelixUpload,
  deleteNpsScope,
  fetchNpsDeletionInventory,
  fetchConfig,
  fetchDashboard,
  fetchDatasetTable,
  fetchLinkingDashboard,
  fetchHelixUploads,
  fetchUploads,
  persistPreferences,
  replaceNpsUpload,
  reprocessSummary,
  updateServiceOrigins,
  uploadHelixFile,
  uploadNpsFile
} from "./api";
import type {
  DashboardPayload,
  DashboardConfig,
  DatasetStatus,
  HelixUploadHistoryItem,
  HelixUploadResult,
  KpiDelta,
  LinkingPayload,
  PreferencesPayload,
  ServiceOriginHierarchyPayload,
  ScopeKpiBlock,
  UploadSelectionPayload,
  UploadResult,
  SurveyType
} from "./api";
import { TaxonomyIngestNotice, TaxonomyStudio } from "./components/TaxonomyStudio";
import { DatasetUploadCard } from "./components/DatasetUploadCard";
import { IssueList } from "./components/IssueList";
import { LinkingWorkspace } from "./components/LinkingWorkspace";
import { NavigationTabs } from "./components/NavigationTabs";
import { PlotFigure } from "./components/PlotFigure";
import { LoadingState } from "./components/LoadingState";
import { PrimaryNav } from "./components/PrimaryNav";
import { GeographyTabs } from "./components/GeographyTabs";
import { FilterPanel, filterOptions, type FilterField, type FilterValues } from "./components/FilterPanel";
import { RecordTable } from "./components/RecordTable";
import { SettingsSheet, SETTINGS_TABS } from "./components/SettingsSheet";
import type { SettingsTab } from "./components/SettingsSheet";
import { UploadsTable } from "./components/UploadsTable";
import { HelixUploadsTable } from "./components/HelixUploadsTable";
import {
  formatDelta,
  formatMetric,
  formatNumber,
  formatPercentage,
  formatVolume
} from "./utils/numberFormat";
import { toBusinessCopy } from "./utils/businessCopy";

const PUBLIC_VIEWS = [
  { id: "summary", label: "Evolución NPS" },
  { id: "nps-analysis", label: "Comentarios" },
  { id: "linking", label: "Evidencia Helix ↔ VoC" }
];
const ADMIN_TABS = [
  { id: "taxonomy", label: "Taxonomy Studio" },
  { id: "ingest", label: "Ingesta" },
  { id: "business", label: "Configuración de negocio" },
  { id: "logs", label: "Logs" },
  { id: "data", label: "Datos" }
];
const BUSINESS_CATALOGS = SETTINGS_TABS.filter(tab => tab.id !== "telemetry");
const SURVEY_OPTIONS = [{value:"canal",label:"Canal"},{value:"termico",label:"Térmico"}];
const ANALYSIS_CHANNELS = {
  canal: [{value:"Todos",label:"Todos"},{value:"Web",label:"Web"},{value:"App",label:"Móvil"}],
  termico: [{value:"Todos",label:"Todos"},{value:"Web",label:"Web"},{value:"App",label:"Móvil"},{value:"BBVA",label:"BBVA"}]
};
// Canal is ingested in separate files; Térmico is a complete multi-channel file.
const UPLOAD_CHANNELS = {
  canal: ANALYSIS_CHANNELS.canal.filter(option=>option.value!=="Todos"),
  termico: [{value:"Todos",label:"Todos (fichero completo)"}]
};
const DELETION_CHANNELS = {canal: ANALYSIS_CHANNELS.canal, termico: UPLOAD_CHANNELS.termico};
const validChannel = (kind: SurveyType, channel: string, fallback = "Todos") =>
  ANALYSIS_CHANNELS[kind].some(option=>option.value===channel) ? channel : fallback;
const PRIMARY_VIEWS = [...PUBLIC_VIEWS, {id:"admin",label:"Administración"}];
const VIEW_COPY: Record<string,string> = {
  summary: "Sigue la evolución del NPS y la composición de las opiniones de tus clientes.",
  "nps-analysis": "Entiende qué dicen los clientes y dónde se concentran las brechas de experiencia.",
  linking: "Explora la evidencia que conecta los comentarios de los clientes con las incidencias de Helix.",
  admin: "Gestiona las fuentes, la clasificación y los datos de EDC NPS Lens."
};

const INGEST_TABS = [
  { id: "new", label: "Nueva carga" },
  { id: "delete", label: "Borrado de datos" },
  { id: "publication", label: "Publicación Web" }
];

const LOG_RECORDS = [{id:"telemetry",label:"Telemetría"},{id:"history",label:"Histórico de cargas"},{id:"traceability",label:"Detalle de ejecución"}] as const;

const SUMMARY_TABS = [
  { id: "period-aggregates", label: "Evolución" },
  { id: "daily", label: "NPS vs detractores" },
  { id: "volume-mix", label: "Cómo y cuándo lo dicen" },
  { id: "cohorts", label: "Comparativas cruzadas" }
];

const NPS_TABS = [
  { id: "topics", label: "Qué dicen los clientes" },
  { id: "gaps", label: "Brechas NPS" }
];

const DATA_TABS = [
  { id: "nps", label: "NPS" },
  { id: "helix", label: "Helix" }
];

const SAMPLE_SIZES = [50, 100, 200, 500, 1000];
const LINKING_NPS_GROUP = "Todos";
type OperationalState = "operativo" | "sincronizando" | "generando";
type OperationScope = {
  serviceOrigin: string;
  popYear: string;
  popMonth: string;
  scoreChannel: string;
  npsGroup: string;
};
const INITIAL_SCOPE: OperationScope = {
  serviceOrigin: "", popYear: "Todos", popMonth: "Todos", scoreChannel: "Todos", npsGroup: "Detractores"
};

function renderStrongMarkdown(text: string): ReactNode[] {
  const parts: ReactNode[] = [];
  const pattern = /\*\*(.+?)\*\*/g;
  let cursor = 0;
  let match: RegExpExecArray | null;
  while ((match = pattern.exec(text)) !== null) {
    if (match.index > cursor) {
      parts.push(text.slice(cursor, match.index));
    }
    parts.push(<strong key={`${match.index}-${match[1]}`}>{match[1]}</strong>);
    cursor = match.index + match[0].length;
  }
  if (cursor < text.length) {
    parts.push(text.slice(cursor));
  }
  return parts.length ? parts : [text];
}

const MONTH_LABELS_ES: Record<string, string> = {
  "01": "Enero",
  "02": "Febrero",
  "03": "Marzo",
  "04": "Abril",
  "05": "Mayo",
  "06": "Junio",
  "07": "Julio",
  "08": "Agosto",
  "09": "Septiembre",
  "10": "Octubre",
  "11": "Noviembre",
  "12": "Diciembre"
};

function formatDateLabel(value: string | null | undefined, locale = "es-ES") {
  if (!value) {
    return "—";
  }
  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) {
    return "—";
  }
  return parsed.toLocaleDateString(locale);
}

function getLatestAvailableYear(years: string[]) {
  const concreteYears = years.filter((year) => year !== "Todos");
  return concreteYears[concreteYears.length - 1] || "Todos";
}

function getLatestAvailableMonth(months: string[]) {
  const concreteMonths = months.filter((month) => month !== "Todos");
  return concreteMonths[concreteMonths.length - 1] || "Todos";
}

function chooseDefaultOption(options: string[], preferred: string, persisted?: string) {
  const available = options.length ? options : ["Todos"];
  const persistedValue = (persisted || "").trim();
  if (persistedValue && persistedValue !== "Todos") {
    const matchedPersisted = available.find(
      (option) => option.toLocaleLowerCase() === persistedValue.toLocaleLowerCase()
    );
    if (matchedPersisted) {
      return matchedPersisted;
    }
  }
  const matchedPreferred = available.find(
    (option) => option.toLocaleLowerCase() === preferred.toLocaleLowerCase()
  );
  return matchedPreferred || (available.includes("Todos") ? "Todos" : available[0] || "Todos");
}

function formatMonthOptionLabel(month: string) {
  return MONTH_LABELS_ES[month] || month;
}

function compactPeriodLabel(label: string) {
  return label.replace(/\b\d{2}(\d{2})\b/g, "$1");
}

type KpiPayload = DashboardPayload["kpis"];
type KpiKind = "metric" | "percentage" | "volume";

function formatKpiValue(
  kpis: KpiPayload | undefined,
  display: Record<string, string> | undefined,
  key: keyof KpiPayload,
  kind: KpiKind
) {
  const displayValue = display?.[String(key)];
  if (displayValue) {
    return displayValue;
  }
  const rawValue = kpis?.[key];
  if (kind === "percentage") {
    return formatPercentage(rawValue);
  }
  if (kind === "volume") {
    return formatVolume(rawValue);
  }
  return formatMetric(rawValue);
}

export function App() {
  const [surveyType, setSurveyType] = useState<SurveyType>("canal");
  const [ingestChannel, setIngestChannel] = useState("Web");
  const [deleteChannel, setDeleteChannel] = useState("Todos");
  const [deletionOffset, setDeletionOffset] = useState(0);
  const [deletionFeedback, setDeletionFeedback] = useState("");
  const effectiveIngestChannel = surveyType === "termico" ? "Todos" : ingestChannel === "App" ? "App" : "Web";
  const effectiveDeletionChannel = surveyType === "termico" ? "Todos" : validChannel("canal", deleteChannel);
  const [insightScope, setInsightScope] = useState<OperationScope>(INITIAL_SCOPE);
  const [adminScope, setAdminScope] = useState<OperationScope | null>(null);
  const [geographicOwners, setGeographicOwners] = useState<string[]>([]);
  const serviceOriginN1 = "";
  const serviceOriginN2 = "";
  const themeMode = "light" as const; // Market Pulse presentation; API keeps its explicit report theme contract.
  const [downloadsPath, setDownloadsPath] = useState("");
  const [helixBaseUrl, setHelixBaseUrl] = useState("");
  const [reportDimensionAnalysis, setReportDimensionAnalysis] = useState<"palanca" | "subpalanca">("palanca");
  const [touchpointSource, setTouchpointSource] = useState("broken_journeys");
  const [gapDimension, setGapDimension] = useState("Palanca");
  const [cohortRow, setCohortRow] = useState("Palanca");
  const [cohortCol, setCohortCol] = useState("Canal");
  const [minN, setMinN] = useState(DEFAULT_MIN_N_NPS_GAPS);
  const [minNCross, setMinNCross] = useState(30);
  const [minSimilarity, setMinSimilarity] = useState(0.15);
  const [maxDaysApart, setMaxDaysApart] = useState(90);
  const [mainArea, setMainArea] = useState("insights");
  const inInsights = mainArea === "insights";
  // Administrative operations use an explicit company, not the Insights navigation.
  // Until the first administrative selection, inherit the current analysis scope.
  const activeScope = inInsights ? insightScope : adminScope ?? insightScope;
  const { serviceOrigin, popYear, popMonth, scoreChannel, npsGroup } = activeScope;
  function updateScope(changes: Partial<OperationScope>) {
    if (inInsights) setInsightScope(current => ({ ...current, ...changes }));
    else setAdminScope(current => ({ ...(current ?? insightScope), ...changes }));
  }
  const setPopYear = (value: string) => updateScope({ popYear: value });
  const setPopMonth = (value: string) => updateScope({ popMonth: value });
  const setNpsGroup = (value: string) => updateScope({ npsGroup: value });
  const [mobile, setMobile] = useState(() => typeof window.matchMedia === "function" && window.matchMedia("(max-width:780px)").matches);
  useEffect(() => {
    if (typeof window.matchMedia !== "function") return;
    const viewport = window.matchMedia("(max-width:780px)");
    const update = () => setMobile(viewport.matches);
    viewport.addEventListener?.("change", update);
    update();
    return () => viewport.removeEventListener?.("change", update);
  }, []);
  useEffect(() => {
    if (mobile && mainArea === "ingest") setMainArea("business");
  }, [mobile, mainArea]);
  const lastAdminArea = useRef("business");
  const initialFilters = useRef<FilterValues | null>(null);
  const initialAdminFilters = useRef<FilterValues | null>(null);
  const [insightTab, setInsightTab] = useState("summary");
  const [summaryTab, setSummaryTab] = useState("period-aggregates");
  const [npsTab, setNpsTab] = useState("topics");
  const [linkingTab, setLinkingTab] = useState("situation");
  const [ingestTab, setIngestTab] = useState("new");
  const effectiveChannel = validChannel(surveyType, scoreChannel);
  const [dataTab, setDataTab] = useState<"nps" | "helix">("nps");
  const [settingsTab, setSettingsTab] = useState<SettingsTab>("appearance");
  const [logRecord, setLogRecord] = useState<"telemetry" | "history" | "traceability">("telemetry");
  const [historyFilter, setHistoryFilter] = useState("");
  const [activeUploadId, setActiveUploadId] = useState<string | null>(null);
  const [tableLimit, setTableLimit] = useState(200);
  const [tableOffset, setTableOffset] = useState(0);
  const [statusCopy, setStatusCopy] = useState("Cargando contexto del producto...");
  const [error, setError] = useState<string | null>(null);
  const [isMutating, setIsMutating] = useState(false);
  const [isGeneratingReport, setIsGeneratingReport] = useState(false);
  const [isSavingHierarchy, setIsSavingHierarchy] = useState(false);
  const [latestNpsUpload, setLatestNpsUpload] = useState<UploadResult | null>(null);
  const [latestHelixUpload, setLatestHelixUpload] = useState<HelixUploadResult | null>(null);
  const didHydrate = useRef(false);
  const configKey = ["dashboard-context", serviceOrigin || "default", surveyType];

  const {
    data: config,
    error: configError,
    isLoading: configLoading,
    isValidating: configValidating,
    mutate: mutateConfig
  } = useSWR(
    configKey,
    () =>
      fetchConfig({
        service_origin: serviceOrigin || undefined,
        survey_type: surveyType,
        service_origin_n1: serviceOriginN1 || undefined,
        service_origin_n2: serviceOriginN2 || undefined
      }),
    { keepPreviousData: false, revalidateOnFocus: false }
  );

  useEffect(() => {
    if(config) setGeographicOwners(config.service_origins);
  }, [config]);

  useEffect(() => {
    if (!config || didHydrate.current) {
      return;
    }
    didHydrate.current = true;
    setMainArea(mobile || config.nps_dataset.rows || config.helix_dataset.rows || config.access?.local === false && !config.access.is_admin ? "insights" : "ingest");
    const latestYear = getLatestAvailableYear(config.available_years || []);
    const latestMonth = getLatestAvailableMonth(
      config.available_months_by_year[latestYear] || config.available_months_by_year.Todos || []
    );
    setInsightScope({
      serviceOrigin: config.default_service_origin,
      popYear: latestYear,
      popMonth: latestMonth,
      scoreChannel: validChannel(surveyType, config.preferences.score_channel || "Todos"),
      npsGroup: chooseDefaultOption(config.nps_groups || ["Todos"], "Detractores", config.preferences.nps_group_choice)
    });
    setDownloadsPath(config.preferences.downloads_path || "");
    setHelixBaseUrl(config.preferences.helix_base_url || "");
    setReportDimensionAnalysis(config.preferences.report_dimension_analysis || "palanca");
    setTouchpointSource(config.preferences.touchpoint_source || "broken_journeys");
    setMinSimilarity(config.preferences.min_similarity ?? 0.15);
    setMaxDaysApart(config.preferences.max_days_apart ?? 90);
    setMinN(config.preferences.min_n_nps_gaps ?? DEFAULT_MIN_N_NPS_GAPS);
    setMinNCross(config.preferences.min_n_cross_comparisons ?? 30);
  }, [config, mobile]);

  const monthOptions = useMemo(() => {
    if (!config) {
      return ["Todos"];
    }
    return config.available_months_by_year[popYear] || config.available_months_by_year.Todos || ["Todos"];
  }, [config, popYear]);

  useEffect(() => {
    if (config && !monthOptions.includes(popMonth)) {
      setPopMonth(getLatestAvailableMonth(monthOptions));
    }
  }, [config, monthOptions, popMonth]);

  useEffect(() => {
    if (!config) {
      return;
    }
    const options = config.nps_groups || ["Todos"];
    if (!options.some((option) => option === npsGroup)) {
      setNpsGroup(chooseDefaultOption(options, "Detractores", config.preferences.nps_group_choice));
    }
  }, [config, npsGroup]);

  const dashboardQuery = useMemo(
    () => ({
      service_origin: serviceOrigin,
      survey_type: surveyType,
      service_origin_n1: serviceOriginN1,
      service_origin_n2: serviceOriginN2,
      pop_year: popYear,
      pop_month: popMonth,
      nps_group: npsGroup,
      score_channel: effectiveChannel,
      gap_dimension: gapDimension,
      cohort_row: cohortRow,
      cohort_col: cohortCol,
      min_n: minN,
      min_n_cross: minNCross,
      theme_mode: themeMode
    }),
    [
      cohortCol,
      cohortRow,
      gapDimension,
      minN,
      minNCross,
      npsGroup,
      popMonth,
      popYear,
      effectiveChannel,
      surveyType,
      serviceOrigin,
      serviceOriginN1,
      serviceOriginN2,
      themeMode
    ]
  );

  // Taxonomy Studio has its own progress queries; do not rebuild hidden Insights
  // after each numbered classification ZIP.
  const { mutate: mutateCache } = useSWRConfig();
  const dashboardKey =
    serviceOrigin && mainArea !== "taxonomy" ? ["dashboard", ...Object.values(dashboardQuery)] : null;
  const {
    data: dashboard,
    error: dashboardError,
    isLoading: dashboardLoading,
    isValidating: dashboardValidating,
    mutate: mutateDashboard
  } = useSWR<DashboardPayload>(dashboardKey, () => fetchDashboard(dashboardQuery), {
    keepPreviousData: true,
    revalidateOnFocus: false
  });

  const linkingKey =
    mainArea === "insights" && insightTab === "linking" && serviceOrigin
      ? [
          "linking",
          serviceOrigin,
          surveyType,
              serviceOriginN1,
          serviceOriginN2,
          popYear,
          popMonth,
          effectiveChannel,
          LINKING_NPS_GROUP,
          minSimilarity,
          maxDaysApart,
          touchpointSource,
          themeMode
        ]
      : null;
  const {
    data: linking,
    error: linkingError,
    isLoading: linkingLoading,
    isValidating: linkingValidating,
    mutate: mutateLinking
  } = useSWR<LinkingPayload>(linkingKey, () =>
    fetchLinkingDashboard({
      service_origin: serviceOrigin,
      survey_type: surveyType,
      service_origin_n1: serviceOriginN1,
      service_origin_n2: serviceOriginN2,
      pop_year: popYear,
      pop_month: popMonth,
      nps_group: LINKING_NPS_GROUP,
      score_channel: effectiveChannel,
      min_similarity: minSimilarity,
      max_days_apart: maxDaysApart,
      touchpoint_source: touchpointSource,
      theme_mode: themeMode
    }),
    { keepPreviousData: false, revalidateOnFocus: false }
  );

  const uploadsKey =
    serviceOrigin ? ["uploads", serviceOrigin, surveyType] : null;
  const {
    data: uploads = [],
    error: uploadsError,
    isLoading: uploadsLoading,
    isValidating: uploadsValidating,
    mutate: mutateUploads
  } = useSWR<UploadResult[]>(uploadsKey, () =>
    fetchUploads({
      service_origin: serviceOrigin,
      survey_type: surveyType,
      service_origin_n1: serviceOriginN1,
      service_origin_n2: serviceOriginN2
    }),
    { keepPreviousData: false, revalidateOnFocus: false }
  );

  const { data: deletionInventory, error: deletionError, isLoading: deletionLoading,
    isValidating: deletionValidating, mutate: mutateDeletion } = useSWR(
    mainArea === "ingest" && ingestTab === "delete" && serviceOrigin
      ? ["nps-deletion", serviceOrigin, surveyType, effectiveDeletionChannel, deletionOffset] : null,
    () => fetchNpsDeletionInventory(serviceOrigin, surveyType, effectiveDeletionChannel, deletionOffset),
    { keepPreviousData: false, revalidateOnFocus: false }
  );

  const { data: helixUploads = [], isLoading: helixUploadsLoading, isValidating: helixUploadsValidating, error: helixUploadsError, mutate: mutateHelixUploads } = useSWR<HelixUploadHistoryItem[]>(
    serviceOrigin ? ["helix-uploads", serviceOrigin] : null,
    () => fetchHelixUploads(serviceOrigin),
    { keepPreviousData: false, revalidateOnFocus: false }
  );

  const datasetKey =
    mainArea === "data" && serviceOrigin
      ? [
          "dataset",
          dataTab,
          serviceOrigin,
          surveyType,
              serviceOriginN1,
          serviceOriginN2,
          popYear,
          popMonth,
          effectiveChannel,
          npsGroup,
          tableOffset,
          tableLimit
        ]
      : null;
  const {
    data: datasetTable,
    error: datasetError,
    isLoading: datasetLoading,
    isValidating: datasetValidating,
    mutate: mutateDataset
  } = useSWR(datasetKey, () =>
    fetchDatasetTable(dataTab, {
      service_origin: serviceOrigin,
      survey_type: surveyType,
      service_origin_n1: serviceOriginN1,
      service_origin_n2: serviceOriginN2,
      pop_year: popYear,
      pop_month: popMonth,
      nps_group: npsGroup,
      score_channel: effectiveChannel,
      offset: tableOffset,
      limit: tableLimit
    }),
    { keepPreviousData: false, revalidateOnFocus: false }
  );

  const isSynchronizing =
    isMutating ||
    isSavingHierarchy ||
    configLoading ||
    dashboardLoading ||
    uploadsLoading ||
    linkingLoading ||
    datasetLoading ||
    configValidating ||
    dashboardValidating ||
    uploadsValidating ||
    linkingValidating ||
    datasetValidating ||
    deletionLoading || deletionValidating || helixUploadsLoading || helixUploadsValidating;
  const operationalState: OperationalState = isGeneratingReport
    ? "generando"
    : isSynchronizing
      ? "sincronizando"
      : "operativo";
  const actionsDisabled = operationalState !== "operativo";
  const stableError =
    (configError && !configLoading && !configValidating) ||
    (dashboardError && !dashboardLoading && !dashboardValidating) ||
    (uploadsError && !uploadsLoading && !uploadsValidating) ||
    (datasetError && !datasetLoading && !datasetValidating) ||
    (linkingError && !linkingLoading && !linkingValidating) ||
    (helixUploadsError && !helixUploadsLoading && !helixUploadsValidating) ||
    null;

  useEffect(() => {
    if (!uploads.length) {
      setActiveUploadId(null);
      return;
    }
    setActiveUploadId(current => uploads.some(upload => upload.upload_id === current) ? current : uploads[0]?.upload_id || null);
  }, [uploads]);

  useEffect(() => {
    if (stableError) {
      setStatusCopy("La interfaz no pudo sincronizar el contexto operativo.");
      return;
    }
    if (operationalState === "generando") return;
    if (isSavingHierarchy) {
      setStatusCopy("Persistiendo la configuración de canales...");
      return;
    }
    if (isMutating) {
      setStatusCopy("Importando y rehidratando el histórico persistente...");
      return;
    }
    if (operationalState === "sincronizando") {
      setStatusCopy("Cargando contexto, histórico e insights...");
      return;
    }
    setStatusCopy(current => current.startsWith("Informe ") || current.startsWith("Publicación Web ")
      ? current : "Producto sincronizado con histórico persistente y reglas de negocio desacopladas.");
  }, [
    isGeneratingReport,
    isMutating,
    isSavingHierarchy,
    operationalState,
    stableError
  ]);

  const access = useRef<DashboardConfig["access"]>(undefined);
  if(config?.access) access.current=config.access;
  const isAdmin = access.current?.is_admin ?? true;
  const canAdmin = access.current?.local !== false || isAdmin;
  const causalMethodOptions = config?.causal_method_options || [];

  useEffect(() => {
    if (!config) {
      return;
    }
    if (!config.available_years.includes(popYear)) {
      setPopYear(getLatestAvailableYear(config.available_years));
    }
  }, [config, popYear]);

  useEffect(() => {
    if (!causalMethodOptions.length) {
      return;
    }
    if (!causalMethodOptions.some((option) => option.value === touchpointSource)) {
      setTouchpointSource(
        causalMethodOptions.find((option) => option.value === config?.preferences.touchpoint_source)?.value ||
        causalMethodOptions.find((option) => option.value === "broken_journeys")?.value ||
          causalMethodOptions[0]?.value ||
          "broken_journeys"
      );
    }
  }, [causalMethodOptions, touchpointSource, config?.preferences.touchpoint_source]);


  const preferencesPayload = useMemo<PreferencesPayload>(
    () => ({
      service_origin: insightScope.serviceOrigin,
      service_origin_n1: serviceOriginN1,
      service_origin_n2: serviceOriginN2,
      pop_year: insightScope.popYear,
      pop_month: insightScope.popMonth,
      nps_group_choice: insightScope.npsGroup,
      score_channel: validChannel(surveyType, insightScope.scoreChannel),
      theme_mode: themeMode,
      downloads_path: downloadsPath,
      helix_base_url: helixBaseUrl,
      report_dimension_analysis: reportDimensionAnalysis,
      touchpoint_source: touchpointSource,
      min_similarity: minSimilarity,
      max_days_apart: maxDaysApart,
      min_n_nps_gaps: minN,
      min_n_cross_comparisons: minNCross
    }),
    [
      maxDaysApart,
      minN,
      minNCross,
      minSimilarity,
      downloadsPath,
      helixBaseUrl,
      reportDimensionAnalysis,
      insightScope.npsGroup,
      insightScope.popMonth,
      insightScope.popYear,
      insightScope.scoreChannel,
      insightScope.serviceOrigin,
      serviceOriginN1,
      serviceOriginN2,
      themeMode,
      touchpointSource
    ]
  );

  useEffect(() => {
    if (!didHydrate.current || !insightScope.serviceOrigin) {
      return undefined;
    }
    const timeoutId = window.setTimeout(() => {
      void persistPreferences(preferencesPayload).catch((caughtError) => {
        setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
      });
    }, 300);
    return () => window.clearTimeout(timeoutId);
  }, [preferencesPayload, insightScope.serviceOrigin, serviceOriginN1]);

  async function handleNpsUpload(payload: UploadSelectionPayload) {
    setIsMutating(true);
    setError(null);
    try {
      const result = await uploadNpsFile({
        ...payload,
        serviceOrigin,
        surveyType,
        surveyChannel: effectiveIngestChannel,
        serviceOriginN1,
        serviceOriginN2
      });
      setLatestNpsUpload(result);
      await Promise.all([mutateConfig(), mutateUploads(), mutateDashboard(), mutateDataset(), mutateLinking()]);
      startTransition(() => {
        setMainArea("logs");
        setLogRecord("traceability");
        setActiveUploadId(result.upload_id);
      });
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsMutating(false);
    }
  }

  async function handleReplaceNpsUpload(upload: UploadResult) {
    const confirmed = globalThis.confirm(
      `Se eliminarán los registros exclusivos de la carga anterior de “${toBusinessCopy(upload.filename)}” y se reingestará el fichero conservado con las reglas actuales. ¿Quieres continuar?`
    );
    if (!confirmed) {
      return;
    }
    setIsMutating(true);
    setError(null);
    try {
      const result = await replaceNpsUpload(upload.upload_id);
      setLatestNpsUpload(result);
      await Promise.all([mutateConfig(), mutateUploads(), mutateDashboard(), mutateDataset(), mutateLinking()]);
      setActiveUploadId(result.upload_id);
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsMutating(false);
    }
  }

  async function handleHelixUpload(payload: UploadSelectionPayload) {
    setIsMutating(true);
    setError(null);
    try {
      const result = await uploadHelixFile({
        ...payload,
        serviceOrigin,
        serviceOriginN1,
        serviceOriginN2
      });
      setLatestHelixUpload(result);
      await Promise.all([mutateConfig(), mutateDataset(), mutateLinking(), mutateHelixUploads()]);
      startTransition(() => {
        setMainArea("ingest");
        setIngestTab("new");
        setDataTab("helix");
      });
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsMutating(false);
    }
  }

  async function handleDeleteNpsUpload(upload?: UploadResult) {
    if (actionsDisabled) return;
    const fromDeletion = mainArea === "ingest" && ingestTab === "delete";
    if (!upload && (!fromDeletion || !deletionInventory || deletionLoading || deletionValidating || deletionError)) return;
    const channel = fromDeletion ? effectiveDeletionChannel : surveyType === "canal" && (upload?.load_channel === "Web" || upload?.load_channel === "App") ? upload.load_channel : "Todos";
    const label = DELETION_CHANNELS[surveyType].find(item=>item.value===channel)?.label || channel;
    const scope = `${serviceOrigin} · ${surveyType === "canal" ? "Canal" : "Térmico"} · ${label}`;
    const detail = upload ? `la ingesta “${toBusinessCopy(upload.filename)}” (${new Date(upload.uploaded_at).toLocaleString("es-ES")})` : `las ${deletionInventory?.total_uploads ?? 0} cargas del ámbito seleccionado${channel === "Todos" ? ` y sus ${deletionInventory?.total_records ?? 0} respuestas actuales` : ""}`;
    if (!globalThis.confirm(`¿Borrar ${detail} de ${scope}? Las respuestas respaldadas por otras cargas se conservarán. No se borrarán las incidencias Helix ni el trabajo LLM reutilizable.`)) return;
    setIsMutating(true);
    setError(null);
    setDeletionFeedback("");
    try {
      const result = await deleteNpsScope(serviceOrigin, surveyType, channel, upload?.upload_id, upload ? undefined : deletionInventory?.total_uploads);
      setLatestNpsUpload(null);
      setActiveUploadId(null);
      setDeletionOffset(0);
      setDeletionFeedback(`${result.removed_uploads} cargas eliminadas · ${result.removed_records} respuestas eliminadas · ${result.retained_records} conservadas (${result.restored_records} versiones restauradas).${result.unscoped_uploads ? ` ${result.unscoped_uploads} cargas históricas sin canal único quedan fuera del borrado.` : ""}${result.files_pending_cleanup ? ` Quedan ${result.files_pending_cleanup} ficheros locales pendientes de limpieza.` : ""}`);
      await Promise.all([mutateConfig(), mutateUploads(), mutateDashboard(), mutateDataset(), mutateLinking(), mutateDeletion()]);
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsMutating(false);
    }
  }

  async function handleDeleteHelixUpload(upload: HelixUploadHistoryItem) {
    if (!globalThis.confirm(`¿Borrar definitivamente la ingesta de incidencias “${toBusinessCopy(upload.filename)}”?`)) {
      return;
    }
    setIsMutating(true);
    try {
      await deleteHelixUpload(upload.upload_id, serviceOrigin);
      await Promise.all([mutateConfig(), mutateHelixUploads(), mutateDataset(), mutateLinking()]);
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsMutating(false);
    }
  }

  const taxonomyContext = { service_origin: serviceOrigin, service_origin_n1: serviceOriginN1, service_origin_n2: serviceOriginN2, survey_type:surveyType };
  const classificationContext = {...taxonomyContext,pop_year:mainArea === "taxonomy" ? "Todos" : popYear,pop_month:mainArea === "taxonomy" ? "Todos" : popMonth,score_channel:effectiveChannel,nps_group:npsGroup,max_days_apart:String(maxDaysApart)};
  async function refreshTaxonomy() {
    if (mainArea === "taxonomy") {
      // Invalidate cached analytical scopes without fetching a hidden dashboard.
      // Returning to Insights mounts its query again with fresh data.
      await Promise.all([
        mutateConfig(),
        mutateCache(key => Array.isArray(key) && ["dashboard", "linking", "dataset"].includes(key[0]), undefined, { revalidate: false }),
      ]);
      return;
    }
    await Promise.all([mutateConfig(), mutateDashboard(), mutateDataset(), mutateLinking()]);
  }

  async function handleReprocess() {
    setIsMutating(true);
    setError(null);
    try {
      await reprocessSummary({
        service_origin: serviceOrigin,
      survey_type: surveyType,
        service_origin_n1: serviceOriginN1,
        service_origin_n2: serviceOriginN2
      });
      await Promise.all([mutateConfig(), mutateUploads(), mutateDashboard(), mutateDataset(), mutateLinking()]);
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsMutating(false);
    }
  }

  async function handleSaveHierarchy(payload: ServiceOriginHierarchyPayload) {
    setIsSavingHierarchy(true);
    setError(null);
    try {
      const nextConfig = await updateServiceOrigins(payload);
      const fallbackOwner = nextConfig.service_origins.includes(nextConfig.default_service_origin)
        ? nextConfig.default_service_origin : nextConfig.service_origins[0];
      if (fallbackOwner) {
        setInsightScope(current => nextConfig.service_origins.includes(current.serviceOrigin)
          ? current : { ...current, serviceOrigin: fallbackOwner });
        setAdminScope(current => !current || nextConfig.service_origins.includes(current.serviceOrigin)
          ? current : { ...current, serviceOrigin: fallbackOwner });
      }
      setGeographicOwners(nextConfig.service_origins);
      if (!nextConfig.service_origins.includes(serviceOrigin)) {
        // The new scope will fetch its own data. Never populate the old owner's cache.
        clearCompanyFeedback();
      } else {
        // The hierarchy response describes the default company, not necessarily this one.
        await mutateConfig();
        await Promise.all([mutateDashboard(), mutateLinking(), mutateDataset()]);
      }
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsSavingHierarchy(false);
    }
  }

  async function handleDownloadReport() {
    setStatusCopy("Generando la presentación ejecutiva en PowerPoint…");
    setIsGeneratingReport(true);
    setError(null);
    try {
      const savedPath = await downloadExecutiveReport({
        service_origin: insightScope.serviceOrigin,
        survey_type: surveyType,
        service_origin_n1: serviceOriginN1,
        service_origin_n2: serviceOriginN2,
        pop_year: insightScope.popYear,
        pop_month: insightScope.popMonth,
        nps_group: LINKING_NPS_GROUP,
        score_channel: validChannel(surveyType, insightScope.scoreChannel),
        min_similarity: minSimilarity,
        max_days_apart: maxDaysApart,
        touchpoint_source: touchpointSource,
        report_dimension_analysis: reportDimensionAnalysis,
        min_n: minN
      });
      setStatusCopy(savedPath ? `Informe guardado en ${savedPath}` : "Informe descargado correctamente.");
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsGeneratingReport(false);
    }
  }

  function exportQuery() {
    return {
      service_origin: serviceOrigin,
      survey_type: surveyType,
      score_channel: effectiveChannel,
      service_origin_n1: serviceOriginN1,
      service_origin_n2: serviceOriginN2,
      pop_year: popYear,
      pop_month: popMonth,
      nps_group: npsGroup,
      min_n: minN,
      min_n_cross: minNCross,
      min_similarity: minSimilarity,
      max_days_apart: maxDaysApart,
      touchpoint_source: touchpointSource,
      report_dimension_analysis: reportDimensionAnalysis
    };
  }

  async function handleDownloadPublication() {
    setStatusCopy("Preparando la edición Web…");
    setIsGeneratingReport(true);
    setError(null);
    try {
      const savedPath = await downloadWebPublication(exportQuery());
      setStatusCopy(savedPath ? `Publicación Web guardada en ${savedPath}` : "Publicación Web descargada correctamente.");
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Error desconocido");
    } finally {
      setIsGeneratingReport(false);
    }
  }

  const npsDatasetStatus: DatasetStatus =
    config?.nps_dataset || {
      available: false,
      rows: 0,
      columns: 0,
      updated_at: null,
      status: "missing"
    };
  const helixDatasetStatus: DatasetStatus =
    config?.helix_dataset || {
      available: false,
      rows: 0,
      columns: 0,
      updated_at: null,
      status: "missing"
    };
  const selectedUpload = uploads.find((upload) => upload.upload_id === activeUploadId)
    || (latestNpsUpload?.service_origin === serviceOrigin ? latestNpsUpload : null);

  const publicationAdmin = mainArea === "ingest" && ingestTab === "publication";
  const classificationAdmin = mainArea === "taxonomy" || (mainArea === "business" && settingsTab === "advanced");
  const adminNeedsCompany = mainArea === "data" || mainArea === "taxonomy" || mainArea === "ingest"
    || (mainArea === "logs" && logRecord !== "telemetry")
    || (mainArea === "business" && ["column-aliases", "advanced", "equivalences", "snapshots"].includes(settingsTab));
  const adminNeedsPeriod = mainArea === "data" || publicationAdmin;
  const adminNeedsFilters = adminNeedsCompany;

  function clearCompanyFeedback() {
    setError(null);
    setTableOffset(0);
    setDeletionOffset(0);
    setDeletionFeedback("");
    setHistoryFilter("");
    setActiveUploadId(null);
    setLatestNpsUpload(null);
    setLatestHelixUpload(null);
  }

  function selectCompany(owner: string) {
    if (owner === serviceOrigin) return;
    clearCompanyFeedback();
    updateScope({ serviceOrigin: owner });
  }

  function renderFilters() {
    const linkingView = mainArea === "insights" && insightTab === "linking";
    const commentsView = mainArea === "insights" && insightTab === "nps-analysis";
    const cohortsView = mainArea === "insights" && insightTab === "summary" && summaryTab === "cohorts";
    const gapsView = commentsView && npsTab === "gaps";
    const analysisView = commentsView || linkingView || mainArea === "data";
    const showPeriod = inInsights || adminNeedsPeriod;
    const showChannel = inInsights || analysisView || classificationAdmin || publicationAdmin;
    const showUploadChannel = mainArea === "ingest" && ingestTab === "new";
    const showDeletionChannel = mainArea === "ingest" && ingestTab === "delete";
    const groupView = (analysisView && !linkingView && !gapsView && !classificationAdmin) || publicationAdmin;
    const years = config?.available_years || ["Todos"];
    const byYear = Object.fromEntries(Object.entries(config?.available_months_by_year || {}).map(([year, months])=>[year,filterOptions(months,formatMonthOptionLabel)]));
    const fields: FilterField[] = [{key:"surveyType",label:"Tipo de NPS",options:SURVEY_OPTIONS,clear:"canal",always:true,testId:"survey-type-select"}];
    if (showUploadChannel) fields.push({key:"ingestChannel",label:"Canal de ingesta NPS",options:UPLOAD_CHANNELS[surveyType],optionsBy:UPLOAD_CHANNELS,dependsOn:"surveyType",clear:"Web",always:true,testId:"ingest-channel-select"});
    if (showDeletionChannel) fields.push({key:"deleteChannel",label:"Canal de las cargas",options:DELETION_CHANNELS[surveyType],optionsBy:DELETION_CHANNELS,dependsOn:"surveyType",clear:"Todos",always:true,testId:"deletion-channel-select"});
    if (showPeriod) fields.push(
      {key:"year",label:"Año",options:filterOptions(years),clear:years.includes("Todos")?"Todos":undefined,always:true,testId:"period-year-select"},
      {key:"month",label:"Mes",options:filterOptions(monthOptions,formatMonthOptionLabel),optionsBy:byYear,dependsOn:"year",clear:"Todos",fallback:"latest",always:true,testId:"period-month-select"}
    );
    const values: FilterValues = {surveyType,ingestChannel:effectiveIngestChannel,deleteChannel:effectiveDeletionChannel,year:popYear,month:popMonth,channel:effectiveChannel,group:npsGroup,method:touchpointSource,dimension:gapDimension,row:cohortRow,column:cohortCol};
    if (showChannel) fields.push({key:"channel",label:mainArea==="taxonomy"?"Canal de clasificación y vinculación":"Canal",options:ANALYSIS_CHANNELS[surveyType],optionsBy:ANALYSIS_CHANNELS,dependsOn:"surveyType",clear:"Todos",always:true,testId:"score-channel-select"});
    if (groupView) fields.push({key:"group",label:"Grupo Score",options:filterOptions(config?.nps_groups || ["Todos"]),clear:"Todos",always:true,testId:"score-group-select"});
    if (linkingView) fields.push({key:"method",label:"Método de agrupación",options:causalMethodOptions,always:true});
    if (gapsView) fields.push({key:"dimension",label:"Dimensión",options:filterOptions(dashboard?.controls?.dimensions || [gapDimension]),always:true});
    if (cohortsView) fields.push({key:"row",label:"Filas",options:filterOptions(dashboard?.controls?.cohort_rows || [cohortRow]),always:true},{key:"column",label:"Columnas",options:filterOptions(dashboard?.controls?.cohort_columns || [cohortCol]),always:true});
    const initial = inInsights ? initialFilters : initialAdminFilters;
    if (config && serviceOrigin && !initial.current) initial.current = {...values,surveyType:"canal",ingestChannel:"Web",deleteChannel:"Todos",channel:"Todos"};
    return <FilterPanel testId="analysis-filters" fields={fields} values={values} initial={initial.current || values} disabled={actionsDisabled || !serviceOrigin} commit={next=>{
      if (next.surveyType && next.surveyType !== surveyType) { clearCompanyFeedback(); setSurveyType(next.surveyType as SurveyType); }
      if (showUploadChannel && next.surveyType === "canal" && next.ingestChannel !== ingestChannel) { clearCompanyFeedback(); setIngestChannel(next.ingestChannel === "App" ? "App" : "Web"); }
      if (showDeletionChannel && next.surveyType === "canal" && next.deleteChannel !== deleteChannel) { clearCompanyFeedback(); setDeleteChannel(validChannel("canal", next.deleteChannel)); }
      updateScope({ ...(showPeriod ? {popYear: next.year, popMonth: next.month} : {}),
        ...(showChannel ? {scoreChannel: next.channel} : {}),
        ...(groupView ? {npsGroup: next.group} : {}) });
      if (linkingView) setTouchpointSource(next.method);
      if (gapsView) setGapDimension(next.dimension);
      if (cohortsView) {setCohortRow(next.row);setCohortCol(next.column);}
      setTableOffset(0);
    }} />;
  }

  function renderTopicsPanel() {
    if (dashboard?.empty_state) {
      return <p className="empty-state">{dashboard.empty_state}</p>;
    }

    const topicRows = (dashboard?.overview.topics_table || []).map((row) => ({
      [dashboard?.overview.topic_scope?.count_label || "Comentarios (grupo seleccionado)"]: row.n ?? "",
      "Tópico > problema": Array.isArray(row.top_terms) ? row.top_terms.join(", ") : row.top_terms ?? "",
      Ejemplos: Array.isArray(row.examples) ? row.examples.join(" · ") : row.examples ?? ""
    }));

    return (
      <section className="panel stack-panel">
        <div className="panel-head">
          <h2>{dashboard?.overview.topic_scope?.title}</h2>
          <p>{dashboard?.overview.topic_scope?.subtitle}</p>
        </div>
        <PlotFigure
          emptyMessage="No hay texto suficiente para extraer temas."
          figure={dashboard?.overview.topics_figure}
          testId="topics-figure"
        />
        <RecordTable emptyMessage="No hay temas disponibles." rows={topicRows} />
      </section>
    );
  }

  function renderCohortsPanel() {
    return (
      <section className="panel stack-panel">
            <div className="panel-head panel-head-inline">
              <div>
                <p className="eyebrow">Cohortes</p>
                <h2>Bolsas de fricción</h2>
              </div>
            </div>
            <PlotFigure
              emptyMessage="No hay suficiente información para construir la matriz de cohortes."
              figure={dashboard?.cohorts.figure}
              testId="cohort-figure"
            />
      </section>
    );
  }

  function renderGapsPanel() {
    if (dashboard?.empty_state) {
      return <p className="empty-state">{dashboard.empty_state}</p>;
    }
    const gapColumnLabel = dashboard?.gaps.gap_column_label || "Brecha vs Base";
    const periodLabel = compactPeriodLabel(dashboard?.context_label || "Periodo");
    const gapRows = (dashboard?.gaps.table || []).map((row) => ({
      Valor: row.value ?? "",
      "Peso en la muestra": row.sample_share == null ? "" : formatPercentage(Number(row.sample_share)),
      [`Total opiniones [${periodLabel}]`]: row.n ?? "",
      [`Opiniones detractoras [${periodLabel}]`]: row.detractors ?? "",
      [`% promotor [${periodLabel}]`]: row.promoter_rate == null ? "" : formatPercentage(Number(row.promoter_rate)),
      [`% detractor [${periodLabel}]`]: row.detractor_rate == null ? "" : formatPercentage(Number(row.detractor_rate)),
      [`NPS [${periodLabel}]`]: row.nps ?? "",
      "N válido actual": row.valid_n ?? "",
      "NPS mismo tópico mes anterior": row.base_nps ?? "—",
      "N válido anterior": row.base_n ?? "",
      [gapColumnLabel]: row.gap_vs_base ?? "—",
      "Comparación": row.comparison_status === "comparable" ? "Comparable" : row.comparison_status === "missing_baseline" ? "Sin base" : "Muestra insuficiente"
    }));
    const gapTitle = dashboard?.gaps.title || "Brechas NPS";
    const gapSubtitle =
      dashboard?.gaps.subtitle ||
      "Las barras comparan el NPS del mismo tópico entre meses: positivo, mejora; negativo, deterioro. " +
      "Solo se muestran tópicos con el mínimo de respuestas válidas en ambos meses.";
    const gapMinN = dashboard?.gaps.min_n ?? minN;

    return (
      <section className="panel stack-panel">
            <div className="panel-head panel-head-inline">
              <div>
                <p className="eyebrow">Brechas</p>
                <h2>{gapTitle}</h2>
                <p>{gapSubtitle}</p>
                <p className="metric-note">
                  Mes de comparación: {dashboard?.gaps.base_label || "Sin base"}. Mínimo: {gapMinN} respuestas válidas por tópico en cada mes.
                  {dashboard?.gaps.base_range?.start && dashboard?.gaps.base_range?.end
                    ? ` (${formatDateLabel(dashboard.gaps.base_range.start)} - ${formatDateLabel(dashboard.gaps.base_range.end)})`
                    : ""}
                </p>
              </div>
            </div>
            <PlotFigure
              emptyMessage={dashboard?.gaps.empty_state || `No hay tópicos comparables: se necesitan al menos ${gapMinN} respuestas válidas del mismo tópico en cada mes. Consulta los volúmenes y el estado de comparación en la tabla.`}
              figure={dashboard?.gaps.figure}
              testId="gaps-figure"
            />
            <RecordTable emptyMessage="No hay brechas disponibles." rows={gapRows} />
      </section>
    );
  }

  function renderScopeMetricCard(
    label: string,
    value: string,
    delta?: KpiDelta,
    deltaKind: KpiKind = "metric"
  ) {
    const deltaText = delta?.display || (delta ? formatDelta(delta.value, deltaKind) : "");
    const deltaClass =
      delta?.favorable === true ? "is-positive" : delta?.favorable === false ? "is-negative" : "";
    return (
      <article className="metric-card metric-card-with-delta">
        <span>{label}</span>
        <strong>{value}</strong>
        {delta ? (
          <small className={`metric-delta ${deltaClass}`.trim()}>
            {deltaText || "sin mes anterior"}
          </small>
        ) : null}
      </article>
    );
  }

  function renderKpiGrid(
    block: ScopeKpiBlock | undefined,
    fallbackKpis: KpiPayload | undefined,
    withDeltas?: boolean,
    analysisScope = false
  ) {
    const kpis = block?.kpis || fallbackKpis;
    const display = block?.display;
    const shouldShowDeltas = withDeltas ?? Boolean(block?.show_deltas);
    const deltas = shouldShowDeltas ? block?.deltas : undefined;
    return (
      <div className={`metric-grid ${analysisScope ? "metric-grid-4" : "metric-grid-5 monthly-evolution-kpis"}`}>
        {!analysisScope ? renderScopeMetricCard(
          "NPS",
          formatKpiValue(kpis, display, "classic_nps", "metric"),
          deltas?.classic_nps,
          "metric"
        ) : null}
        {renderScopeMetricCard(
          "Comentarios",
          formatKpiValue(kpis, display, "comments", "volume"),
          deltas?.comments,
          "volume"
        )}
        {renderScopeMetricCard(
          "Score Medio",
          formatKpiValue(kpis, display, "nps_average", "metric"),
          deltas?.nps_average,
          "metric"
        )}
        {renderScopeMetricCard(
          "Detractores",
          formatKpiValue(kpis, display, analysisScope ? "detractor_count" : "detractor_rate", analysisScope ? "volume" : "percentage"),
          deltas?.detractor_rate,
          "percentage"
        )}
        {renderScopeMetricCard(
          "Promotores",
          formatKpiValue(kpis, display, analysisScope ? "promoter_count" : "promoter_rate", analysisScope ? "volume" : "percentage"),
          deltas?.promoter_rate,
          "percentage"
        )}
      </div>
    );
  }

  function renderSummaryTabContent() {
    if (dashboard?.empty_state) {
      return <p className="empty-state">{dashboard.empty_state}</p>;
    }

    if (summaryTab === "daily") {
      return (
        <section className="panel stack-panel">
          <div className="panel-head"><div><h3>NPS acumulado del mes</h3><p className="muted">Cada día incorpora las respuestas desde el inicio del mes.</p></div></div>
          <PlotFigure
            emptyMessage="No hay suficientes datos para construir la vista diaria."
            figure={dashboard?.overview.daily_kpis_figure}
            testId="daily-kpis-figure"
          />
          <PlotFigure
            emptyMessage="No hay suficientes datos para construir la distribución diaria por grupo."
            figure={dashboard?.overview.daily_mix_figure}
            testId="daily-mix-figure"
          />
          <article className="note-card">
            <ul className="plain-list">
              {(dashboard?.overview.daily_explanation_bullets || []).map((bullet) => (
                <li key={bullet}>{renderStrongMarkdown(bullet)}</li>
              ))}
            </ul>
          </article>
        </section>
      );
    }

    if (summaryTab === "period-aggregates") {
      return (
        <section className="panel stack-panel">
          <div className="panel-head panel-head-inline scope-period-heading">
            <div>
              <h3>{dashboard?.scope?.period?.label || dashboard?.context_label || "Periodo seleccionado"}</h3>
              {dashboard?.scope?.period?.note ? (
                <p className="muted">{dashboard.scope.period.note}</p>
              ) : null}
            </div>
          </div>
          {dashboard?.scope?.period?.base_label ? (
            <p className="muted monthly-comparison-note">Variaciones respecto a {dashboard.scope.period.base_label}.</p>
          ) : null}
          {renderKpiGrid(dashboard?.scope?.period, dashboard?.kpis)}
          <div className="panel-head monthly-trend-heading">
            <div><h3>NPS mensual</h3><p className="muted">Cada punto corresponde al NPS de su propio mes.</p></div>
          </div>
          <PlotFigure
            emptyMessage="No hay suficientes respuestas para mostrar la evolución mensual."
            figure={dashboard?.overview.period_aggregates_figure}
            testId="period-aggregates-figure"
          />
        </section>
      );
    }

    if (summaryTab === "volume-mix") {
      return (
        <section className="panel">
          <PlotFigure
            emptyMessage="No hay suficientes datos para construir la vista diaria."
            figure={dashboard?.overview.daily_volume_mix_figure}
            testId="daily-volume-mix-figure"
          />
        </section>
      );
    }

    return renderCohortsPanel();
  }

  function renderSummarySection() {
    return (
      <>
        <section className="panel stack-panel">
          <div className="panel-head panel-head-inline">
            <div>
              <p className="eyebrow">ÁMBITO DE ANÁLISIS</p>
              <h2>{dashboard?.scope?.cumulative?.label || `Datos acumulados hasta ${dashboard?.context_label || "periodo seleccionado"}`}</h2>
              <p className="muted">
                {dashboard?.scope?.cumulative?.note || "KPIs agregados para el periodo disponible."}
              </p>
            </div>
          </div>

          {renderKpiGrid(dashboard?.scope?.cumulative, undefined, false, true)}
        </section>

        <NavigationTabs
          disabled={actionsDisabled}
          items={SUMMARY_TABS}
          onChange={setSummaryTab}
          value={summaryTab}
        />
        {renderSummaryTabContent()}
      </>
    );
  }

  function renderNpsSection() {
    const content =
      npsTab === "topics"
        ? renderTopicsPanel()
        : renderGapsPanel();
    return (
      <>
        <NavigationTabs
          disabled={actionsDisabled}
          items={NPS_TABS}
          onChange={setNpsTab}
          value={npsTab}
        />
        {content}
      </>
    );
  }

  function renderLinkingSection() {
    if (!linking?.available) {
      return (
        <section className="panel stack-panel">
          <div className="panel-head">
            <div>
              <p className="eyebrow">Evidencia Helix ↔ VoC</p>
              <h2>Base cruzada y readiness operativo</h2>
            </div>
          </div>
          <div className="metric-grid">
            <article className="metric-card">
              <span>Dataset NPS</span>
              <strong>{npsDatasetStatus.available ? formatNumber(npsDatasetStatus.rows) : "—"}</strong>
            </article>
            <article className="metric-card">
              <span>Dataset Helix</span>
              <strong>{helixDatasetStatus.available ? formatNumber(helixDatasetStatus.rows) : "—"}</strong>
            </article>
            <article className="metric-card">
              <span>Última actualización NPS</span>
              <strong>{formatDateLabel(npsDatasetStatus.updated_at)}</strong>
            </article>
            <article className="metric-card">
              <span>Última actualización Helix</span>
              <strong>{formatDateLabel(helixDatasetStatus.updated_at)}</strong>
            </article>
          </div>
          <article className="note-card">
            <p className="muted">
              {linking?.empty_state ||
                "El dataset Helix aún no está cargado para este contexto. La vista de vinculación se activará cuando exista base cruzada suficiente."}
            </p>
          </article>
        </section>
      );
    }

    return (
      <LinkingWorkspace linking={linking} onTabChange={setLinkingTab} tab={linkingTab} />
    );
  }

  const insightPending = inInsights && (dashboardLoading || dashboardValidating ||
    (insightTab === "linking" && (linkingLoading || linkingValidating)));
  const insightFailed = inInsights && Boolean(dashboardError || (insightTab === "linking" && linkingError));
  const dataPending = mainArea === "data" && (datasetLoading || datasetValidating);
  const historyPending = (mainArea === "ingest" || (mainArea === "logs" && logRecord !== "telemetry")) &&
    (uploadsLoading || uploadsValidating || helixUploadsLoading || helixUploadsValidating);
  const viewPending = configLoading || configValidating || insightPending || dataPending || historyPending;

  function renderInsightsArea() {
    return (
      <section className="workspace-stack">
        {insightTab === "summary" ? renderSummarySection() : null}
        {insightTab === "nps-analysis" ? (
          <>
            {renderNpsSection()}
          </>
        ) : null}
        {insightTab === "linking" ? (
          <>
            {canAdmin && config?.access?.local !== false ? <ClassificationEngineControl kind="helix" context={{...classificationContext, nps_group: LINKING_NPS_GROUP}} disabled={actionsDisabled} onChange={refreshTaxonomy} /> : null}
            {renderLinkingSection()}
          </>
        ) : null}
      </section>
    );
  }

  function renderIngestArea(record?: "history" | "traceability") {
    const activeTab = record || ingestTab;
    const selectedDuplicateCount = selectedUpload
      ? selectedUpload.duplicate_in_file_rows + selectedUpload.duplicate_historical_rows
      : 0;

    return (
      <section className="workspace-stack">
        <div className="panel-head">
          <div>
            <p className="eyebrow">Dominio</p>
            <h2>{record ? "Histórico y trazabilidad" : "Ingesta"}</h2>
            <p className="muted">
              {record ? "Consulta las cargas y el detalle de ejecución." : "Carga los datos y prepara la edición para publicación web."}
            </p>
          </div>
        </div>

        <div className="metric-grid">
          <article className="metric-card">
            <span>Dataset NPS</span>
            <strong>{npsDatasetStatus.available ? formatNumber(npsDatasetStatus.rows) : "—"}</strong>
          </article>
          <article className="metric-card">
            <span>Dataset Helix</span>
            <strong>{helixDatasetStatus.available ? formatNumber(helixDatasetStatus.rows) : "—"}</strong>
          </article>
          <article className="metric-card">
            <span>Cargas registradas</span>
            <strong>{formatNumber(uploads.length, { fallback: "0" })}</strong>
          </article>
          <article className="metric-card">
            <span>Último detalle seleccionado</span>
            <strong>{selectedUpload ? formatNumber(selectedDuplicateCount) : "—"}</strong>
          </article>
        </div>

        {!record ? <NavigationTabs disabled={actionsDisabled} items={INGEST_TABS} onChange={value=>{setIngestTab(value);setDeletionOffset(0);setDeletionFeedback("");setHistoryFilter("");}} value={ingestTab}/> : null}

        {activeTab === "new" ? (
          <section className="ingest-grid">
            <DatasetUploadCard
              key={`nps:${serviceOrigin}:${surveyType}:${effectiveIngestChannel}`}
              countryAttestation={serviceOrigin}
              ctaLabel="Importar / actualizar NPS"
              datasetStatus={npsDatasetStatus}
              description={`Importa NPS ${surveyType === "canal" ? "de Canal" : "Térmico"} de ${serviceOrigin} · ${UPLOAD_CHANNELS[surveyType].find(option=>option.value===effectiveIngestChannel)?.label || "Web"}. Se validan el país, el tipo y el canal antes de guardar. La carga es acumulativa.`}
              disabled={actionsDisabled && !isMutating}
              eyebrow="Carga NPS"
              feedback={latestNpsUpload}
              onSubmit={handleNpsUpload}
              testId="upload-input"
              title="Dataset NPS"
              uploading={isMutating}
            />
            <DatasetUploadCard
              key={`helix:${serviceOrigin}`}
              ctaLabel="Importar / actualizar Helix"
              datasetStatus={helixDatasetStatus}
              description="Importa las incidencias del país seleccionado. Helix es una fuente operativa común a Canal y Térmico; sus evaluaciones LLM se mantienen separadas."
              disabled={actionsDisabled && !isMutating}
              eyebrow="Carga Helix"
              feedback={latestHelixUpload}
              onSubmit={handleHelixUpload}
              testId="helix-upload-input"
              title="Dataset Helix"
              uploading={isMutating}
            />
          </section>
        ) : null}

        {activeTab === "delete" ? (
          <div className="settings-section-stack">
            <section className="panel stack-panel">
              <div className="panel-heading"><div><p className="eyebrow">Mantenimiento selectivo</p><h2>Borrado de cargas NPS</h2></div></div>
              <p><strong>{serviceOrigin} · {surveyType === "canal" ? "Canal" : "Térmico"} · {DELETION_CHANNELS[surveyType].find(item=>item.value===effectiveDeletionChannel)?.label}</strong></p>
              <p className="panel-copy">Elimina una ingesta concreta o todas las del ámbito, incluidas las páginas no visibles. La búsqueda de texto solo filtra la página. Las respuestas presentes en otras cargas se conservan; no se borran las incidencias Helix ni las clasificaciones LLM reutilizables.</p>
              {deletionInventory?.unscoped_uploads ? <p className="muted">{deletionInventory.unscoped_uploads} cargas históricas mixtas o sin canal acreditado: solo disponibles desde Todos.</p> : null}
              {deletionError ? <p role="alert">{deletionError instanceof Error ? deletionError.message : "No se ha podido consultar el histórico."}</p> : null}
              {deletionFeedback ? <p role="status">{deletionFeedback}</p> : null}
              <div className="inline-actions">
                <button className="button secondary danger" disabled={actionsDisabled || deletionLoading || deletionValidating || !!deletionError || !deletionInventory || (!deletionInventory.total_uploads && !(effectiveDeletionChannel === "Todos" && deletionInventory.total_records))} onClick={()=>void handleDeleteNpsUpload()} type="button">Borrar todas las cargas del ámbito</button>
              </div>
            </section>
            {deletionLoading || deletionValidating ? <LoadingState label="Consultando cargas…" /> : deletionInventory && !deletionError ? <>
              <UploadsTable activeUploadId={null} filter={historyFilter} filterPlaceholder="Filtrar esta página" onFilterChange={setHistoryFilter} disabled={actionsDisabled || deletionValidating} onDeleteUpload={upload=>void handleDeleteNpsUpload(upload)} uploads={deletionInventory.uploads} />
              <div className="inline-actions">
                <button className="button secondary" type="button" disabled={actionsDisabled || deletionValidating || deletionOffset===0} onClick={()=>setDeletionOffset(Math.max(0,deletionOffset-deletionInventory.limit))}>Anterior</button>
                <span>{deletionInventory.total_uploads ? `${deletionOffset+1}–${Math.min(deletionOffset+deletionInventory.limit,deletionInventory.total_uploads)} de ${deletionInventory.total_uploads}` : "Sin cargas"}</span>
                <button className="button secondary" type="button" disabled={actionsDisabled || deletionValidating || deletionOffset+deletionInventory.limit>=deletionInventory.total_uploads} onClick={()=>setDeletionOffset(deletionOffset+deletionInventory.limit)}>Siguiente</button>
              </div>
            </> : null}
          </div>
        ) : null}

        {record && deletionFeedback ? <section className="panel" role="status">{deletionFeedback}</section> : null}

        {activeTab === "history" ? (
          <div className="settings-section-stack">
            <UploadsTable
              activeUploadId={activeUploadId}
              filter={historyFilter}
              onFilterChange={setHistoryFilter}
              onSelectUpload={(uploadId) => {
                setActiveUploadId(uploadId);
                setLogRecord("traceability");
              }}
              disabled={actionsDisabled}
              onDeleteUpload={(upload) => void handleDeleteNpsUpload(upload)}
              uploads={uploads}
            />
            <HelixUploadsTable
              onDeleteUpload={(upload) => void handleDeleteHelixUpload(upload)}
              uploads={helixUploads}
            />
          </div>
        ) : null}

        {activeTab === "traceability" ? (
          <div className="traceability-layout">
            <section className="panel">
              <div className="panel-head">
                <div>
                  <p className="eyebrow">Histórico</p>
                  <h2>Selecciona una ejecución</h2>
                </div>
              </div>
              <UploadsTable
                activeUploadId={activeUploadId}
                filter={historyFilter}
                onFilterChange={setHistoryFilter}
                onSelectUpload={setActiveUploadId}
                disabled={actionsDisabled}
              onDeleteUpload={(upload) => void handleDeleteNpsUpload(upload)}
                uploads={uploads}
              />
            </section>

            <aside className="panel traceability-aside">
              <div className="panel-head">
                <div>
                  <p className="eyebrow">Detalle de ejecución</p>
                  <h2>Trazabilidad e issues</h2>
                </div>
              </div>
              {!selectedUpload ? (
                <p className="empty-state">Selecciona una carga para inspeccionar warnings, errores y schema drift.</p>
              ) : (
                <>
                  <dl className="detail-list">
                    <div>
                      <dt>Fichero</dt>
                      <dd data-testid="selected-upload-name">{toBusinessCopy(selectedUpload.filename)}</dd>
                    </div>
                    <div>
                      <dt>Estado</dt>
                      <dd>{selectedUpload.status}</dd>
                    </div>
                    <div>
                      <dt>Insertados</dt>
                      <dd>{formatNumber(selectedUpload.inserted_rows)}</dd>
                    </div>
                    <div>
                      <dt>Actualizados</dt>
                      <dd>{formatNumber(selectedUpload.updated_rows)}</dd>
                    </div>
                    <div>
                      <dt>Duplicados prevenidos</dt>
                      <dd>{formatNumber(selectedDuplicateCount)}</dd>
                    </div>
                    <div>
                      <dt>Timestamp</dt>
                      <dd>{new Date(selectedUpload.uploaded_at).toLocaleString("es-ES")}</dd>
                    </div>
                  </dl>
                  <IssueList
                    emptyMessage="La carga no generó avisos ni errores."
                    issues={selectedUpload.issues}
                    testId="selected-issues-list"
                  />
                  {selectedUpload.status === "duplicate_upload" ? (
                    <div className="replacement-action">
                      <p>
                        Si el fichero contiene correcciones, puedes sustituir la carga anterior y
                        procesarlo de nuevo con las reglas actuales.
                      </p>
                      <button
                        className="button secondary"
                        data-testid="replace-duplicate-upload"
                        disabled={actionsDisabled || isMutating}
                        onClick={() => void handleReplaceNpsUpload(selectedUpload)}
                        type="button"
                      >
                        Reemplazar carga anterior
                      </button>
                    </div>
                  ) : null}
                </>
              )}
            </aside>
          </div>
        ) : null}

        {activeTab === "publication" ? (
          <section className="panel stack-panel publication-panel">
            <div className="panel-head panel-head-inline">
              <div>
                <p className="eyebrow">Canal Web</p>
                <h2>Preparar la edición para la WebApp</h2>
                <p className="muted">
                  Genera una edición estática del mes seleccionado (el último disponible si eliges Todos), todas las pantallas de análisis
                  y la presentación ejecutiva que utilizará la newsletter.
                </p>
              </div>
              <button
                className="button primary"
                data-testid="publication-download-button"
                disabled={actionsDisabled}
                onClick={() => void handleDownloadPublication()}
                type="button"
              >
                {isGeneratingReport ? "Preparando edición…" : "Generar y descargar edición"}
              </button>
            </div>
            <div className="metric-grid metric-grid-3">
              <article className="metric-card">
                <span>Ámbito publicado</span>
                <strong>{dashboard?.context_label || "Filtros actuales"}</strong>
              </article>
              <article className="metric-card">
                <span>Tamaño máximo</span>
                <strong>30 MB</strong>
              </article>
              <article className="metric-card">
                <span>Presentación newsletter</span>
                <strong>Incluida</strong>
              </article>
            </div>
            <article className="note-card">
              <p className="muted">
                La edición se comprime y valida contra el límite de publicación. No incluye
                bases de datos NPS/Helix, configuración administrativa ni telemetría.
              </p>
            </article>
          </section>
        ) : null}
      </section>
    );
  }

  function renderDataArea() {
    return (
      <section className="workspace-stack">
        <div className="panel-head panel-head-inline">
          <div>
            <p className="eyebrow">Datos</p>
            <h2>Exploración tabular</h2>
            <p className="muted">Vista tabular paginada para inspección directa de datasets persistidos.</p>
          </div>
          <label className="inline-field">
            <span>Muestra</span>
            <select
              disabled={actionsDisabled}
              onChange={(event) => {
                setTableLimit(Number(event.target.value));
                setTableOffset(0);
              }}
              value={tableLimit}
            >
              {SAMPLE_SIZES.map((size) => (
                <option key={size} value={size}>
                  {size}
                </option>
              ))}
            </select>
          </label>
        </div>

        <NavigationTabs
          items={DATA_TABS}
          onChange={(value) => {
            setDataTab(value as "nps" | "helix");
            setTableOffset(0);
          }}
          disabled={actionsDisabled}
          value={dataTab}
        />

        <section className="panel stack-panel">
          <div className="table-meta">
            <span>Filas: {formatNumber(datasetTable?.total_rows, { fallback: "0" })}</span>
            <span>Columnas: {datasetTable?.columns.length || 0}</span>
          </div>

          <RecordTable
            columns={datasetTable?.columns || []}
            emptyMessage="No hay filas disponibles para este dataset."
            rows={datasetTable?.rows || []}
            testId="data-table"
            cards={false}
            label="Dataset de datos"
          />

          <div className="pager">
            <button
              className="button secondary"
              disabled={actionsDisabled || tableOffset === 0}
              onClick={() => setTableOffset((current) => Math.max(0, current - tableLimit))}
              type="button"
            >
              Anterior
            </button>
            <span>
              {datasetTable?.offset || 0}-{(datasetTable?.offset || 0) + (datasetTable?.rows.length || 0)} / {datasetTable?.total_rows || 0}
            </span>
            <button
              className="button secondary"
              disabled={actionsDisabled || !datasetTable?.has_more}
              onClick={() => setTableOffset((current) => current + tableLimit)}
              type="button"
            >
              Siguiente
            </button>
          </div>
        </section>
      </section>
    );
  }

  const screenId=mainArea==="insights"?insightTab:"admin";
  const adminSection = mainArea;
  function selectBusinessCatalog(value: string) {
    setSettingsTab(value as SettingsTab);
    setMainArea("business");
  }
  return (
    <>
      <div className="app-shell">
        <header className="topbar">
          <div className="brand"><img className="bbva-logo" src="/assets/brand/bbva-bei.png" alt={BRAND.name}/><h1 className="brand-product">{BRAND.product}</h1></div>
          <div className="bia-brand"><img src={biaLogo} alt={BRAND.initiative}/><span>{BRAND.initiative_credit}<br/>{BRAND.initiative_name}</span></div>
        </header>
        <PrimaryNav disabled={actionsDisabled} items={canAdmin ? PRIMARY_VIEWS : PUBLIC_VIEWS} value={mainArea === "insights" ? insightTab : "admin"} onReport={()=>void handleDownloadReport()} onChange={value=>startTransition(()=>{
          if(value === "admin") {
            if (inInsights && adminScope && adminScope.serviceOrigin !== insightScope.serviceOrigin) clearCompanyFeedback();
            setMainArea(mobile && lastAdminArea.current === "ingest" ? "business" : lastAdminArea.current);
          } else {
            if (!inInsights) {
              lastAdminArea.current = mainArea;
              if (serviceOrigin !== insightScope.serviceOrigin) clearCompanyFeedback();
            }
            setMainArea("insights");setInsightTab(value);
          }
        })}/>
        <main className="workspace">
          <section className="section-head">
            <div><span className="section-kicker">Banca de Empresas e Instituciones</span><h2><span className="icon" aria-hidden="true" dangerouslySetInnerHTML={{__html:icons[screenId]||""}}/>{PRIMARY_VIEWS.find(item=>item.id===screenId)?.label}</h2><p>{VIEW_COPY[screenId]}</p></div>
            <div className="data-freshness"><span className={`status-chip${operationalState!=="operativo"?" is-busy":""}`} aria-busy={operationalState!=="operativo"} data-testid="operational-state">{operationalState.toUpperCase()}</span><span className="muted" data-testid="status-copy">{statusCopy}</span></div>
            {inInsights ? renderFilters() : null}
          </section>
          {inInsights ? <GeographyTabs owners={geographicOwners} selected={serviceOrigin} disabled={actionsDisabled} onSelect={selectCompany}/> : null}
          <section className="workspace-stack">
          {stableError || error ? (
            <section className="error-banner" role="alert" data-testid="error-banner">
              <strong>Fallo operativo</strong>
              <p>{stableError?.message || error}</p>
            </section>
          ) : null}

          {mainArea !== "insights" && canAdmin ? <NavigationTabs items={ADMIN_TABS.filter(item=>!mobile || item.id!=="ingest")} value={adminSection} disabled={actionsDisabled} onChange={value=>{
            lastAdminArea.current=value;setMainArea(value);
          }}/> : null}
          {mainArea !== "insights" && canAdmin && (adminSection === "business" || adminSection === "logs") ? (
            <section className="panel admin-catalog-selector">
              <div className="panel-head"><h3>{adminSection === "business" ? "Configuración de negocio" : "Logs"}</h3></div>
              {adminSection === "business" ? <label className="field">Catálogo
                <select id="admin-business-section" value={settingsTab} disabled={actionsDisabled} onChange={event=>selectBusinessCatalog(event.target.value)}>
                  {BUSINESS_CATALOGS.map(item=><option key={item.id} value={item.id}>{item.label}</option>)}
                </select></label> : <label className="field">Registro<select id="admin-log-section" value={logRecord} disabled={actionsDisabled} onChange={event=>setLogRecord(event.target.value as typeof logRecord)}>{LOG_RECORDS.map(item=><option key={item.id} value={item.id}>{item.label}</option>)}</select></label>}
            </section>
          ) : null}

          {!inInsights && canAdmin && adminNeedsCompany ? (
            <>
              {adminNeedsFilters ? <section className="panel admin-catalog-selector" aria-label="Ámbito de la operación">{renderFilters()}</section> : null}
              <GeographyTabs owners={geographicOwners} selected={serviceOrigin} disabled={actionsDisabled} onSelect={selectCompany}/>
            </>
          ) : null}

          {config?.unassigned_nps_rows ? <section className="panel" role="status">{formatNumber(config.unassigned_nps_rows)} respuestas históricas sin tipo asignado. No participan en Canal ni Térmico; requieren una asignación explícita de su tipo.</section> : null}
          {inInsights && config && !viewPending && !insightFailed && dashboard ? renderInsightsArea() : null}
          {canAdmin && mainArea === "taxonomy" && config ? <TaxonomyStudio key={JSON.stringify(taxonomyContext)} context={taxonomyContext} classificationContext={classificationContext} onChange={refreshTaxonomy} disabled={isMutating || isSavingHierarchy || isGeneratingReport || configLoading || !serviceOrigin} /> : null}
          {!mobile && canAdmin && mainArea === "ingest" && ingestTab === "new" && config ? <TaxonomyIngestNotice context={taxonomyContext} revision={latestNpsUpload?.upload_id || ""} onOpen={() => setMainArea("taxonomy")} /> : null}
          {!mobile && canAdmin && mainArea === "ingest" && config && !viewPending ? renderIngestArea() : null}
          {canAdmin && mainArea === "data" && config && !viewPending && !datasetError ? renderDataArea() : null}

          {canAdmin && config && mainArea === "logs" && logRecord !== "telemetry" && !viewPending ? renderIngestArea(logRecord) : null}
          {canAdmin && config && (mainArea === "business" || (mainArea === "logs" && logRecord === "telemetry")) ? (
            <SettingsSheet
              taxonomyContext={taxonomyContext}
              classificationContext={classificationContext}
              localTaxonomy={Boolean(config?.access?.local)}
              onTaxonomyChange={refreshTaxonomy}
              actionsDisabled={actionsDisabled}
              activeTab={mainArea === "logs" ? "telemetry" : settingsTab}
              downloadsPath={downloadsPath}
              helixBaseUrl={helixBaseUrl}
              hierarchySaving={isSavingHierarchy}
              reportDimensionAnalysis={reportDimensionAnalysis}
              onReprocess={handleReprocess}
              minN={minN}
              setMinN={setMinN}
              minNCross={minNCross}
              minSimilarity={minSimilarity}
              maxDaysApart={maxDaysApart}
              onSaveHierarchy={handleSaveHierarchy}
              serviceOriginN1Map={config?.service_origin_n1_map || {}}
              serviceOriginN2Map={config?.service_origin_n2_map || {}}
              serviceOrigins={config?.service_origins || []}
              reprocessPending={isMutating}
              setDownloadsPath={setDownloadsPath}
              setHelixBaseUrl={setHelixBaseUrl}
              setReportDimensionAnalysis={setReportDimensionAnalysis}
              setMinNCross={setMinNCross}
              setMinSimilarity={setMinSimilarity}
              setMaxDaysApart={setMaxDaysApart}
            />
          ) : null}

          {viewPending ? <LoadingState label="Cargando contenido…" /> :
            isGeneratingReport ? <LoadingState label="Generando informe o edición publicada…" mode="refresh" /> :
            isMutating || isSavingHierarchy ? <LoadingState label="Procesando operación…" mode="refresh" /> : null}
        </section>
      </main>
      <footer className="footer"><strong>{BRAND.product} · BBVA</strong><span>Digital Client Experience · Banca de Empresas e Instituciones</span><span>{BRAND.initiative_credit} {BRAND.initiative_name}</span></footer>
      </div>


    </>
  );
}

export default App;
