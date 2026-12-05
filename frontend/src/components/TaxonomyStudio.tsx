import { LoadingState } from "./LoadingState";
import { TableCell, TableFrame, type TableColumn } from "./TableFrame";
import { formatVolume, formatPercentage, formatMetric } from "../utils/numberFormat";
import { useState } from "react";
import useSWR, { useSWRConfig } from "swr";
import { taxonomyRequest, taxonomyUrl, type TaxonomyContext, type TaxonomyDiscoverySettings, type TaxonomyMode, type TaxonomyStatus } from "../api";
import { TAXONOMY_NAMES as NAMES } from "../utils/taxonomy";
import { ManualTaxonomyEditor } from "./ManualTaxonomyEditor";
import { NavigationTabs } from "./NavigationTabs";
import { TaxonomyCoverage } from "./TaxonomyCoverage";
import { HelixWorkflow } from "./HelixWorkflow";
import { TaxonomyProject } from "./TaxonomyProject";
import { TaxonomyDownload } from "./TaxonomyDownload";
const COMPARE_COLUMNS: readonly TableColumn[] = [["Origen", "category"], ["Destino", "category"], ["Volumen", "metric"], ["% del origen", "metric"]];
const EXPLORE_COLUMNS: readonly TableColumn[] = [["Palanca", "category"], ["Subpalanca", "category"], ["Volumen", "metric"], ["% respuestas", "metric"], ["NPS", "metric"], ["P / N / D", "text"], ["Ejemplos", "narrative"]];
const jsonRequest = (method: string, body: unknown) => ({ method, headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
type Props = { classificationContext?: TaxonomyContext; context: TaxonomyContext; onChange: () => Promise<void>; disabled?: boolean };
type Exploration = { rows: Array<Record<string, string | number | string[]>>; total: number; comparable?: number; groups?: number; audit?: { multi_parent_sublevers: string[]; generic_labels: string[]; note: string }; note?: string };

export function TaxonomyStudio({ context, classificationContext = context, onChange, disabled = false }: Props) {
  const { data, error, mutate } = useSWR(taxonomyUrl("", context), () => taxonomyRequest<TaxonomyStatus>("", context));
  const { data: discovery } = useSWR(data?.discovery_local_available ? taxonomyUrl("/discovery", context) : null, () => taxonomyRequest<TaxonomyDiscoverySettings>("/discovery", context));
  const [tab, setTab] = useState("static");
  const [linkMonth,setLinkMonth] = useState(() => /^\d{4}$/.test(classificationContext.pop_year || "") && /^\d{2}$/.test(classificationContext.pop_month || "") ? `${classificationContext.pop_year}-${classificationContext.pop_month}` : "");
  const [incidentMonth,setIncidentMonth] = useState("");
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const [left, setLeft] = useState<TaxonomyMode>("SOURCE");
  const [right, setRight] = useState<TaxonomyMode>("DISCOVERED");
  const { mutate: revalidate } = useSWRConfig();
  async function refresh() {
    await mutate();
    await revalidate(key => {
      const url = Array.isArray(key) ? key[0] : key;
      return typeof url === "string" && /^\/api\/taxonomy\/(manual|comments\/engine|helix(?:\/engine)?|discovery\/progress|coverage|explore|compare)(\?|$)/.test(url);
    });
    await onChange();
  }
  async function action(run: () => Promise<unknown>, reload = true) {
    setBusy(true); setMessage("");
    try { await run(); if (reload) await refresh(); }
    catch (error) { setMessage(error instanceof Error ? error.message : "No se pudo completar la operación."); }
    finally { setBusy(false); }
  }
  if (error) return <p role="alert">{error.message}</p>;
  if (!data) return <LoadingState label="Preparando taxonomías…" />;
  const locked = disabled || busy;
  const available = data.taxonomies.filter(item => item.available && item.selectable !== false);
  const activeMode = data.active;
  const hasFramework = available.some(item => item.mode === activeMode);
  const exchangeKey = `${taxonomyUrl("", classificationContext)}:${activeMode}`;
  return <section className="panel taxonomy-studio">
    <div className="panel-heading"><div><p className="eyebrow">Análisis local · mismo corpus</p><h2>Taxonomy Studio</h2><p>{formatVolume(data.detection.rows)} respuestas</p></div></div>
      <section className="taxonomy-lens"><p className="eyebrow">Marco de clasificación</p><p>Se aplica a Insights, comentarios, incidencias y presentaciones. La taxonomía es común a todos los canales, años y meses del país y tipo de NPS. El filtro de canal limita la clasificación de comentarios y la evaluación de vínculos; no cambia el catálogo ni duplica las categorías Helix.</p><label>Marco de clasificación<select value={hasFramework ? activeMode : ""} disabled={locked || !available.length} onChange={e => void action(() => taxonomyRequest("/settings",context,jsonRequest("PUT",{active:e.target.value})))}><option value="" disabled>No hay una taxonomía seleccionada</option>{available.map(item => <option key={item.mode} value={item.mode}>{NAMES[item.mode]}</option>)}</select></label></section>
    <NavigationTabs items={[{id:"static",label:"Análisis estático"},{id:"llm",label:"Análisis con LLM"},{id:"coverage",label:"Cobertura LLM"}]} value={tab} onChange={setTab} />
    {tab === "coverage" ? (data.discovery_local_available && discovery && !data.restored && hasFramework ? <TaxonomyCoverage key={`${exchangeKey}:${data.active_fingerprint}`} context={context} classificationContext={classificationContext} fingerprint={data.active_fingerprint} disabled={locked} onPrepare={month=>{setLinkMonth(month);setTab("llm");}} /> : <p>Selecciona una taxonomía disponible en el dataset local para consultar la cobertura.</p>) : tab === "static" ? <div className="settings-section-stack">
      {data.taxonomies.filter(item => item.mode !== "DISCOVERED").map(item => <article className="settings-subsection" key={item.mode}>
        <h3>{NAMES[item.mode]}</h3>
        {item.available && item.selectable !== false ? <><p>{item.levers} Palancas · {item.sublevers} Subpalancas · {formatPercentage(item.coverage || 0)} cobertura</p><TaxonomyExplorer key={`${item.mode}-${item.created_at || ""}`} context={context} mode={item.mode} /></> : <p>{item.stale ? "Los datos han cambiado; revisa esta taxonomía." : "Aún no disponible."}</p>}
        {item.mode === "COMPLETED" && data.discovery_local_available && !data.restored ? <ManualTaxonomyEditor context={context} disabled={locked} onChange={refresh} /> : null}
      </article>)}
      {data.discovery_local_available && discovery && !data.restored ? <TaxonomyProject key={`semantic:${taxonomyUrl("", context)}`} role="semantic" context={context} url={discovery.semantic_url} disabled={locked} canExport={data.detection.rows > 0} onChange={refresh} /> : null}
    </div> : <div className="settings-section-stack">
      <article className="settings-subsection">
        <h3>Lente activa</h3>
        <p>{NAMES[activeMode]} · fingerprint <code>{data.active_fingerprint.slice(0, 8)}</code></p>
      </article>
      {data.discovery_local_available && discovery && !data.restored ? <>
        <TaxonomyProject role="designer" proposal={data.proposed_discovered_taxonomy} proposalFingerprint={data.proposed_discovered_fingerprint} review={data.designer_review} context={context} url={discovery.designer_url} disabled={locked} canExport={data.detection.rows > 0} onChange={refresh} />
        <TaxonomyProject key={`classifier:${exchangeKey}`} role="classifier" context={classificationContext} url={discovery.classifier_url} disabled={locked || !hasFramework} canExport={hasFramework} onChange={refresh} />
        <HelixWorkflow key={`helix:${exchangeKey}`} context={classificationContext} fingerprint={data.active_fingerprint} url={discovery.helix_classifier_url} disabled={locked || !hasFramework} linking={false} month={incidentMonth} onMonth={setIncidentMonth} onChange={refresh} />
        <HelixWorkflow key={`links:${exchangeKey}`} context={classificationContext} fingerprint={data.active_fingerprint} url={discovery.helix_classifier_url} disabled={locked || !hasFramework} linking={true} month={linkMonth} onMonth={setLinkMonth} onChange={refresh} />
      </> : <p>Los intercambios LLM están disponibles en el dataset local.</p>}
      {available.some(item => item.mode === "DISCOVERED") ? <TaxonomyExplorer context={context} mode="DISCOVERED" /> : null}
    </div>}
    {tab !== "coverage" ? <details className="settings-subsection taxonomy-comparison"><summary>Comparar taxonomías</summary><div className="field-grid">
      <label>Taxonomía de partida<select value={left} onChange={e => setLeft(e.target.value as TaxonomyMode)}>{available.map(item => <option key={item.mode} value={item.mode}>{NAMES[item.mode]}</option>)}</select></label>
      <label>Comparar con<select value={right} onChange={e => setRight(e.target.value as TaxonomyMode)}>{data.taxonomies.map(item => <option key={item.mode} value={item.mode} disabled={!item.available || item.selectable === false}>{NAMES[item.mode]}</option>)}</select></label>
    </div>{available.some(item => item.mode === right) && available.some(item => item.mode === left) ? <TaxonomyExplorer key={`${left}-${right}`} context={context} left={left} right={right} /> : null}</details> : null}
    {busy ? <LoadingState mode="refresh" label="Procesando…" panel={false} /> : null}{message ? <p role="status">{message}</p> : null}
  </section>;
}

function TaxonomyExplorer({ context, mode, left, right }: { context: TaxonomyContext; mode?: TaxonomyMode; left?: TaxonomyMode; right?: TaxonomyMode }) {
  const [open, setOpen] = useState(false);
  const [offset, setOffset] = useState(0);
  const compare = !mode;
  const path = compare ? "/compare" : "/explore";
  const params = { ...context, ...(mode ? { mode } : { left: left!, right: right! }), offset: String(offset) };
  const { data: exploration, error, isLoading } = useSWR(open ? taxonomyUrl(path, params) : null, () => taxonomyRequest<Exploration>(path, params));
  return <div>
    <details className="taxonomy-details" onToggle={event => setOpen(event.currentTarget.open)}><summary>{mode ? `Explorar ${NAMES[mode]}` : "Ver comparación"}</summary>
    {isLoading ? <LoadingState panel={false} /> : null}
    {error ? <p role="alert">{error.message}</p> : null}
    {exploration ? <div className="taxonomy-exploration">
      <p>{exploration.note || exploration.audit?.note}</p>
      {compare ? <p>Comparables {exploration.comparable}/{exploration.total}</p> : null}
      {exploration.audit ? <p>Subpalancas bajo varias Palancas: {exploration.audit.multi_parent_sublevers.join(", ") || "ninguna"}. Categorías genéricas: {exploration.audit.generic_labels.join(", ") || "ninguna"}.</p> : null}
      <p className="field-hint">{compare ? "Distribución de respuestas entre las categorías de ambas taxonomías." : "P / N / D: promotores, neutros y detractores."}</p>
      {exploration.rows.length ? <><TableFrame columns={compare ? COMPARE_COLUMNS : EXPLORE_COLUMNS} label={compare ? "Comparación de taxonomías" : "Exploración de taxonomía"} cards={!compare} className="taxonomy-table" shellClassName="taxonomy-table-shell">
        <tbody role="rowgroup">{exploration.rows.map((row, i) => <tr role="row" key={i}>{compare ? <>
          <TableCell column={COMPARE_COLUMNS[0]} cards={false}>{row.from_lever} &gt; {row.from_sublever}</TableCell>
          <TableCell column={COMPARE_COLUMNS[1]} cards={false}>{row.to_lever} &gt; {row.to_sublever}</TableCell>
          <TableCell column={COMPARE_COLUMNS[2]} cards={false}>{formatVolume(row.volume)}</TableCell>
          <TableCell column={COMPARE_COLUMNS[3]} cards={false}>{formatPercentage(row.share)}</TableCell>
        </> : <>
          <TableCell column={EXPLORE_COLUMNS[0]}>{row.Palanca}</TableCell>
          <TableCell column={EXPLORE_COLUMNS[1]}>{row.Subpalanca}{row.criterion ? <details className="taxonomy-criterion"><summary>Criterio semántico</summary><p>{row.criterion}</p></details> : null}</TableCell>
          <TableCell column={EXPLORE_COLUMNS[2]}>{formatVolume(row.volume)}</TableCell>
          <TableCell column={EXPLORE_COLUMNS[3]}>{formatPercentage(row.share)}</TableCell>
          <TableCell column={EXPLORE_COLUMNS[4]}>{formatMetric(row.nps)}</TableCell>
          <TableCell column={EXPLORE_COLUMNS[5]} className="numeric">{formatVolume(row.promoters)} / {formatVolume(row.neutrals)} / {formatVolume(row.detractors)}</TableCell>
          <TableCell column={EXPLORE_COLUMNS[6]}>{Array.isArray(row.examples) && row.examples.length ? <details><summary>{row.examples.length} ejemplos</summary>{row.examples.map((text, index) => <p key={index}>{text}</p>)}</details> : "—"}</TableCell>
        </>}</tr>)}</tbody>
      </TableFrame>
      <div className="inline-actions"><button disabled={isLoading || offset === 0} onClick={() => setOffset(Math.max(0, offset - 100))}>Anterior</button><span>{offset + 1}–{offset + exploration.rows.length} de {compare ? exploration.groups : exploration.total}</span><button disabled={isLoading || offset + 100 >= (compare ? exploration.groups! : exploration.total)} onClick={() => setOffset(offset + 100)}>Siguiente</button></div></> : null}
    </div> : null}
  </details>
    {mode ? <div className="inline-actions"><TaxonomyDownload context={context} mode={mode} /></div> : null}
  </div>;
}

export function TaxonomyIngestNotice({ context, revision, onOpen }: { context: TaxonomyContext; revision: string; onOpen: () => void }) {
  const { data } = useSWR([taxonomyUrl("", context), revision], () => taxonomyRequest<TaxonomyStatus>("", context));
  if (!data?.detection.rows) return null;
  const { state, missing } = data.detection;
  return <article className="settings-subsection"><h3>Taxonomía del dataset</h3><p>{state === "MISSING" ? "El fichero contiene comentarios NPS pero no incluye Palanca/Subpalanca. Puedes analizarlo igualmente." : state === "PARTIAL" ? `${formatVolume(missing)} respuestas no tienen clasificación completa.` : state === "NO_TEXT" ? "No hay comentarios utilizables para completar o descubrir temas." : "Taxonomía detectada."}</p><button className="button secondary" onClick={onOpen}>{state === "MISSING" ? "Descubrir taxonomía" : "Abrir Taxonomy Studio"}</button></article>;
}

export function SnapshotSettings({ context, onChange, disabled = false }: Props) {
  const { data, error, mutate } = useSWR(taxonomyUrl("", context), () => taxonomyRequest<TaxonomyStatus>("", context));
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(false);
  async function perform(run: () => Promise<unknown>) {
    setBusy(true); setMessage("");
    try { await run(); await mutate(); await onChange(); }
    catch (error) { setMessage(error instanceof Error ? error.message : "Error al guardar snapshot."); }
    finally { setBusy(false); }
  }
  if (error) return <p role="alert">{error.message}</p>;
  if (!data) return <LoadingState label="Preparando snapshots…" />;
  return <section className="settings-group"><h3>Snapshots</h3><p>Conserva el corpus, las asignaciones, las equivalencias y Helix para abrir el mismo análisis sin recalcular modelos.</p>
    <label>Qué guardar<select value={data.policy} disabled={disabled || busy} onChange={e => void perform(() => taxonomyRequest("/settings", context, jsonRequest("PUT", { policy: e.target.value })))}><option value="ACTIVE_ONLY">Solo activa</option><option value="SOURCE_AND_ACTIVE">Original y activa</option><option value="ALL_AVAILABLE">Todas las disponibles</option></select></label>
    <a className="button secondary" href={taxonomyUrl("/snapshot", context)} download>Guardar snapshot local</a>
    <label>Restaurar snapshot<input type="file" accept=".json" disabled={disabled || busy} onChange={e => { const file = e.target.files?.[0]; if (!file) return; const form = new FormData(); form.append("file", file); void perform(() => taxonomyRequest("/restore", context, { method: "POST", body: form })); e.target.value = ""; }} /></label>
    {data.restored ? <><p>Snapshot histórico activo. Sus datos y asignaciones permanecen congelados.</p><button className="button secondary" disabled={disabled || busy} onClick={() => void perform(() => taxonomyRequest("/resume", context, { method: "POST" }))}>Volver al dataset local</button></> : null}
    {busy ? <LoadingState mode="refresh" label="Procesando snapshot…" panel={false} /> : null}
    {message ? <p role="alert">{message}</p> : null}
  </section>;
}
