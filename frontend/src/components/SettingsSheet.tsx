import useSWR, { useSWRConfig } from "swr";
import { useEffect, useState } from "react";
import { DEFAULT_MIN_N_NPS_GAPS, taxonomyRequest, taxonomyUrl, type TaxonomyDiscoverySettings } from "../api";
import { TaxonomyProject } from "./TaxonomyProject";
import type { EngineStatus } from "./ClassificationEngineControl";

import type { ServiceOriginHierarchyPayload } from "../api";
import { ServiceOriginMaintenance } from "./ServiceOriginMaintenance";
import { EquivalenceMaintenance } from "./EquivalenceMaintenance";
import { SnapshotSettings } from "./TaxonomyStudio";
import type { TaxonomyContext } from "../api";
import { TelemetryPanel } from "./TelemetryPanel";
import { ColumnAliasMaintenance } from "./ColumnAliasMaintenance";

export type SettingsTab = "appearance" | "ingestion" | "column-aliases" | "advanced" | "maintenance" | "equivalences" | "telemetry" | "snapshots";

type SettingsSheetProps = {
  classificationContext?: TaxonomyContext;
  localTaxonomy?: boolean;
  taxonomyContext?: TaxonomyContext;
  onTaxonomyChange?: () => Promise<void>;
  activeTab: SettingsTab;
  downloadsPath: string;
  setDownloadsPath: (value: string) => void;
  helixBaseUrl: string;
  setHelixBaseUrl: (value: string) => void;
  reportDimensionAnalysis: "palanca" | "subpalanca";
  setReportDimensionAnalysis: (value: "palanca" | "subpalanca") => void;
  minSimilarity: number;
  setMinSimilarity: (value: number) => void;
  maxDaysApart: number;
  setMaxDaysApart: (value: number) => void;
  minN?: number;
  setMinN?: (value: number) => void;
  minNCross: number;
  setMinNCross: (value: number) => void;
  serviceOrigins: string[];
  serviceOriginN1Map: Record<string, string[]>;
  serviceOriginN2Map: Record<string, Record<string, string[]>>;
  hierarchySaving: boolean;
  onSaveHierarchy: (payload: ServiceOriginHierarchyPayload) => Promise<void>;
  onReprocess: () => Promise<void>;
  reprocessPending: boolean;
  actionsDisabled?: boolean;
};

export const SETTINGS_TABS = [
  { id: "appearance", label: "Configuración" },
  { id: "ingestion", label: "Reglas de ingesta" },
  { id: "column-aliases", label: "Alias de columnas NPS" },
  { id: "advanced", label: "Ajustes avanzados" },
  { id: "equivalences", label: "Equivalencias" },
  { id: "snapshots", label: "Snapshots" },
  { id: "telemetry", label: "Telemetría" },
  { id: "maintenance", label: "Mantenimiento del Canal" }
] as const;

export function SettingsSheet({
  taxonomyContext = {},
  onTaxonomyChange = async () => {},
  activeTab,
  classificationContext = {},
  localTaxonomy = false,
  downloadsPath,
  setDownloadsPath,
  helixBaseUrl,
  setHelixBaseUrl,
  reportDimensionAnalysis,
  setReportDimensionAnalysis,
  minSimilarity,
  setMinSimilarity,
  maxDaysApart,
  setMaxDaysApart,
  minN = DEFAULT_MIN_N_NPS_GAPS,
  setMinN = () => {},
  minNCross,
  setMinNCross,
  serviceOrigins,
  serviceOriginN1Map,
  serviceOriginN2Map,
  hierarchySaving,
  onSaveHierarchy,
  onReprocess,
  reprocessPending,
  actionsDisabled = false
}: SettingsSheetProps) {
  const [gapDraft, setGapDraft] = useState(String(minN));
  useEffect(() => setGapDraft(String(minN)), [minN]);
  function commitGapMinimum() {
    const next = Number(gapDraft);
    if (!Number.isSafeInteger(next) || next < 1) { setGapDraft(String(minN)); return; }
    setMinN(next);
  }
  const {mutate: revalidate} = useSWRConfig();
  const {data: discovery} = useSWR(activeTab === "equivalences" && localTaxonomy ? taxonomyUrl("/discovery",taxonomyContext) : null, () => taxonomyRequest<TaxonomyDiscoverySettings>("/discovery",taxonomyContext));
  const {data: causalEngine} = useSWR(activeTab === "advanced" && localTaxonomy ? taxonomyUrl("/helix/engine",classificationContext) : null, () => taxonomyRequest<EngineStatus>("/helix/engine",classificationContext));
  return (
    <div className="admin-tab-panel page-stack">
        {activeTab === "appearance" ? (
          <section className="settings-group">
            <div className="panel-head">
              <div>
                <h3>Configuración</h3>
                <p className="muted">
                  La ruta de descarga y los ajustes de conexión se conservan en la configuración operativa del producto.
                </p>
              </div>
            </div>
            <div className="settings-section-stack">
              <article className="settings-subsection">
                <div className="settings-subsection-copy">
                  <h4>Descargas</h4>
                  <p className="muted">
                    Todas las exportaciones generan una copia server-side en esta ruta validada.
                  </p>
                </div>
                <div className="field-grid">
                  <label className="field-span-2">
                    <span>Ruta de descarga</span>
                    <input
                      onChange={(event) => setDownloadsPath(event.target.value)}
                      placeholder="~/Downloads"
                      value={downloadsPath}
                    />
                    <small className="field-hint">
                      Si introduces una ruta relativa, se resolverá sobre tu directorio de usuario.
                    </small>
                  </label>
                </div>
              </article>


              <article className="settings-subsection">
                <div className="settings-subsection-copy">
                  <h4>Reporte</h4>
                  <p className="muted">
                    Define la dimensión que se mostrará en las slides analíticas del PPTX.
                  </p>
                </div>
                <div className="choice-grid" role="group" aria-label="Dimensión de análisis">
                  {(["palanca", "subpalanca"] as const).map((value) => (
                    <button
                      className={`choice-chip${reportDimensionAnalysis === value ? " is-selected" : ""}`}
                      disabled={actionsDisabled}
                      key={value}
                      onClick={() => setReportDimensionAnalysis(value)}
                      type="button"
                    >
                      {value === "palanca" ? "Palanca" : "Subpalanca"}
                    </button>
                  ))}
                </div>
              </article>

              <article className="settings-subsection">
                <div className="settings-subsection-copy">
                  <h4>Ruta base de Helix</h4>
                  <p className="muted">
                    Se usa para abrir incidencias desde tablas, escenarios de vinculación y evidencia enlazada.
                  </p>
                </div>
                <div className="field-grid">
                  <label className="field-span-2">
                    <span>Ruta base de Helix</span>
                    <input
                      onChange={(event) => setHelixBaseUrl(event.target.value)}
                      placeholder="https://itsmhelixbbva-smartit.onbmc.com/smartit/app/#/incidentPV/"
                      value={helixBaseUrl}
                    />
                    <small className="field-hint">
                      La aplicación añadirá automáticamente el `Record ID` de la incidencia al final de esta ruta.
                    </small>
                  </label>
                </div>
              </article>
            </div>
          </section>
        ) : null}

        {activeTab === "ingestion" ? (
          <section className="settings-group">
            <div className="panel-head"><div>
              <h3>Reglas de ingesta</h3>
              <p className="muted">
                La clasificación se calcula automáticamente desde la puntuación NPS.
                Las etiquetas del archivo importado no intervienen en los resultados.
              </p>
            </div></div>
            <article className="settings-subsection">
              <div className="settings-subsection-copy">
                <h4>Clasificación automática NPS</h4>
                <p className="muted">Regla fija para todas las respuestas con una nota entera de 0 a 10.</p>
              </div>
              <ul>
                <li>≤6: detractor</li>
                <li>7–8: neutro</li>
                <li>≥9: promotor</li>
              </ul>
              <p className="field-hint">
                Las filas sin una puntuación válida se descartan y se detallan en el resultado de la carga.
                La regla también se aplica al histórico y a las nuevas publicaciones.
              </p>
            </article>
          </section>
        ) : null}

        {activeTab === "column-aliases" ? (
          <section className="settings-group">
            <div className="panel-head"><div>
              <h3>Alias de columnas NPS</h3>
              <p className="muted">
                Adapta nombres de cabeceras de nuevos formatos sin alterar sus datos.
              </p>
            </div></div>
            <ColumnAliasMaintenance
              context={taxonomyContext}
              disabled={actionsDisabled}
              key={`${taxonomyContext.service_origin || ""}:${taxonomyContext.service_origin_n1 || ""}`}
            />
          </section>
        ) : null}

        {activeTab === "advanced" ? (
          <section className="settings-group">
            <div className="panel-head">
              <div>
                <h3>Evidencia Helix ↔ VoC</h3>
                <p className="muted">
                  El método de vinculación ya se selecciona en los filtros de Evidencia Helix ↔ VoC; aquí se mantienen únicamente los umbrales operativos.
                </p>
              </div>
            </div>
            <div className="settings-section-stack">
              <article className="settings-subsection">
                <div className="settings-subsection-copy">
                  <h4>Parámetros de vinculación</h4>
                  <p className="muted">
                    Ajusta el matching semántico y la ventana temporal que gobiernan el cruce Helix ↔ VoC.
                  </p>
                </div>
                <div className="field-grid">
                  <label>
                    <span>Similitud textual</span>
                    {causalEngine?.selected_engine === "llm" ? <span className="field-hint">El LLM determina la afinidad contextual; solo se aplica la ventana temporal.</span> : null}
                    <input
                      disabled={causalEngine?.selected_engine === "llm"}
                      max={1}
                      min={0.05}
                      onChange={(event) => setMinSimilarity(Number(event.target.value))}
                      step={0.05}
                      type="number"
                      value={minSimilarity}
                    />
                  </label>
                  <label>
                    <span>Ventana de días</span><span className="field-hint">Incidencias hasta {maxDaysApart} días antes del comentario</span>
                    <input
                      max={365}
                      min={1}
                      onChange={(event) => setMaxDaysApart(Number(event.target.value))}
                      type="number"
                      value={maxDaysApart}
                    />
                  </label>
                </div>
              </article>

              <article className="settings-subsection">
                <div className="settings-subsection-copy">
                  <h4>Umbrales avanzados</h4>
                  <p className="muted">
                    Criterios de volumen para todo el análisis: comparativas cruzadas y brechas mensuales por tópico. La configuración de brechas se utiliza también en los informes y nuevas ediciones de la WebApp.
                  </p>
                </div>
                <div className="field-grid">
                  <label>
                    <span>Mínimo N para comparativas cruzadas</span>
                    <input
                      min={10}
                      onChange={(event) => setMinNCross(Number(event.target.value))}
                      step={10}
                      type="number"
                      value={minNCross}
                    />
                  </label>
                  <label>
                    <span>Mínimo de respuestas válidas por tópico y mes para brechas NPS</span>
                    <input
                      disabled={actionsDisabled}
                      min={1}
                      onChange={(event) => setGapDraft(event.target.value)}
                      onBlur={commitGapMinimum}
                      onKeyDown={(event) => { if (event.key === "Enter") event.currentTarget.blur(); }}
                      step={1}
                      type="number"
                      value={gapDraft}
                    />
                    <small>Por defecto: {DEFAULT_MIN_N_NPS_GAPS}. Se exige en ambos meses. Permite detectar señales de negocio, no garantiza significación estadística.</small>
                  </label>
                </div>
                <div className="settings-subsection-actions">
                  <button
                    className="button secondary"
                    data-testid="reprocess-button"
                    onClick={() => void onReprocess()}
                    disabled={actionsDisabled || reprocessPending}
                    type="button"
                  >
                    {reprocessPending ? "Reprocesando..." : "Reprocesar agregados"}
                  </button>
                </div>
              </article>
            </div>
          </section>
        ) : null}

        {activeTab === "maintenance" ? (
          <section className="settings-group">
            <div className="panel-head">
              <div>
                <h3>Mantenimiento del Canal</h3>
                <p className="muted">
                  Gestiona compañías y la asignación opcional de N1/N2 de Helix a cada Canal.
                </p>
              </div>
            </div>
            <ServiceOriginMaintenance
              onSave={onSaveHierarchy}
              serviceOriginN1Map={serviceOriginN1Map}
              serviceOriginN2Map={serviceOriginN2Map}
              serviceOrigins={serviceOrigins}
              saving={hierarchySaving}
            />
          </section>
        ) : null}

        {activeTab === "equivalences" ? (
          <section className="settings-group">
            <div className="panel-head"><div>
              <h3>Unificar conceptos</h3>
              <p className="muted">
                Decide qué nombre verá el cliente y agrupa debajo todas las formas equivalentes de escribirlo.
              </p>
            </div></div>
            <p className="context-pill">Compañía: {taxonomyContext.service_origin}</p>
            <EquivalenceMaintenance key={taxonomyContext.service_origin} disabled={actionsDisabled} context={taxonomyContext} onChange={onTaxonomyChange} />
            {discovery ? <TaxonomyProject key={`normalizer-${taxonomyContext.service_origin}`} role="normalizer" context={taxonomyContext} url={discovery.normalizer_url} disabled={actionsDisabled} canExport onChange={async () => { await revalidate(["equivalences",new URLSearchParams(taxonomyContext).toString()]); await onTaxonomyChange?.(); }} /> : null}
          </section>
        ) : null}

        {activeTab === "snapshots" ? <SnapshotSettings context={taxonomyContext} onChange={onTaxonomyChange} disabled={actionsDisabled} /> : null}

        {activeTab === "telemetry" ? (
          <section className="settings-group">
            <div className="panel-head"><div>
              <h3>Telemetría</h3>
              <p className="muted">Exporta un diagnóstico reproducible y seguro para mejorar el código.</p>
            </div></div>
            <TelemetryPanel disabled={actionsDisabled} />
          </section>
        ) : null}
    </div>
  );
}
