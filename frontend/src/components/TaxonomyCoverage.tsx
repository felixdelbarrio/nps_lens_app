import { useState } from "react";
import useSWR from "swr";
import { taxonomyRequest, taxonomyUrl, type TaxonomyContext, type TaxonomyMode } from "../api";
import { formatVolume, formatPercentage } from "../utils/numberFormat";
import { exportClassification, type ClassificationExport } from "../utils/classificationExchange";
import { TableCell, TableFrame, type TableColumn } from "./TableFrame";
import { LoadingState } from "./LoadingState";
import { ExchangeFiles } from "./ExchangeFiles";
import { HelixClassifier } from "./HelixClassifier";
import { ClassificationEngineControl } from "./ClassificationEngineControl";
import { TaxonomyProjectInstructions } from "./TaxonomyProjectInstructions";

type Counts = {total: number; received: number; pending: number};
type Month = {month: string; comments: Counts; incidents: Counts};
type Coverage = {mode: TaxonomyMode; taxonomy_fingerprint: string; months: Month[]; undated: {comments: Counts; incidents: Counts}; unidentified_incidents: number};
type Kind = "comments" | "incidents";
const COLUMNS: readonly TableColumn[] = [["Periodo", "date"], ["Comentarios", "narrative"], ["Incidencias · fecha de creación", "narrative"], ["Vinculación", "action"]];
const PATHS = {comments: "/discovery/classifier", incidents: "/helix"};
const monthLabel = (month: string) => new Intl.DateTimeFormat("es-ES", {month: "long", year: "numeric", timeZone: "UTC"}).format(new Date(`${month}-01T00:00:00Z`));

function CoverageBar({counts}: {counts: Counts}) {
  if (!counts.total) return <p className="field-hint">Sin registros</p>;
  const received = counts.received / counts.total;
  return <div className="taxonomy-coverage-cell">
    <progress className="taxonomy-coverage-progress" max={counts.total} value={counts.received} aria-label={`${formatPercentage(received)} procesados; ${formatPercentage(1 - received)} pendientes`} />
    <span>{formatVolume(counts.received)} procesados · {formatPercentage(received)}</span>
    <span className="taxonomy-coverage-pending">{formatVolume(counts.pending)} pendientes · {formatPercentage(1 - received)}</span>
    <span className="field-hint">{formatVolume(counts.total)} en total</span>
  </div>;
}

export function TaxonomyCoverage({context, classificationContext, fingerprint, helixUrl, disabled, onChange}: {context: TaxonomyContext; classificationContext: TaxonomyContext; fingerprint: string; helixUrl: string; disabled: boolean; onChange: () => Promise<void>}) {
  const scoped = {...context, taxonomy_fingerprint: fingerprint};
  const {data, error, mutate, isValidating} = useSWR(taxonomyUrl("/coverage", scoped), () => taxonomyRequest<Coverage>("/coverage", scoped), {shouldRetryOnError: false});
  const [year, setYear] = useState("");
  const [linkMonth, setLinkMonth] = useState("");
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const [exported, setExported] = useState<ClassificationExport | null>(null);
  const years = [...new Set(data?.months.map(row => row.month.slice(0,4)) || [])];
  const selectedYear = year === "all" || years.includes(year) ? year : years[0] || "all";
  const locked = disabled || busy || !data || isValidating;
  const linkContext: TaxonomyContext = {...classificationContext, pop_year: linkMonth.slice(0,4), pop_month: linkMonth.slice(5), nps_group: "Todos"};
  async function run(action: () => Promise<void>) {
    setBusy(true); setMessage("");
    try { await action(); }
    catch (e) { setMessage(e instanceof Error ? e.message : "No se pudo completar la operación."); }
    finally { setBusy(false); }
  }
  async function download(month: string, kind: Kind) {
    setExported(null);
    setExported(await exportClassification({...scoped, classification_month: month}, `${PATHS[kind]}/export`));
    await mutate();
  }
  async function importZip(file: File, kind: Kind) {
    const body = new FormData(); body.append("file", file);
    await taxonomyRequest(`${PATHS[kind]}/import`, context, {method: "POST", body});
    setMessage("ZIP importado. Se conservan las clasificaciones compatibles ya recibidas.");
    try { await mutate(); await onChange(); }
    catch { setMessage("ZIP importado. No se pudo actualizar la vista; vuelve a consultar la cobertura."); }
  }
  return <div className="settings-section-stack">
    {linkMonth && data ? <article className="settings-subsection"><h3>Vinculación semántica · {monthLabel(linkMonth)}</h3><p>Canal: {linkContext.score_channel || "Todos"} · Ventana retrospectiva: {linkContext.max_days_apart || "configurada"} días. Los recuentos siguientes son los del motor de vinculación, no los del inventario mensual. Incluyen incidencias anteriores al mes si tienen pareja temporal posible.</p><ClassificationEngineControl kind="helix" context={linkContext} disabled={disabled || busy} onChange={onChange} /><HelixClassifier key={`${fingerprint}:${linkMonth}`} context={linkContext} mode={data.mode} url={helixUrl} disabled={disabled || busy} onChange={async () => {await mutate(); await onChange();}} /></article> : null}
    <article className="settings-subsection">
      <h3>Cobertura LLM por periodo</h3>
      <p>Inventario de todos los canales del ámbito de taxonomía; los comentarios incluyen respuestas sin texto, procesadas según las categorías de reserva. Azul: procesados con el catálogo vigente (incluye resultados sin encaje). Rojo: pendientes de clasificación. Los vínculos se evalúan aparte, según el canal y la ventana temporal del análisis.</p>
      <p className="field-hint">Fingerprint <code>{fingerprint.slice(0,8)}</code></p>
      {error ? <p role="alert">{error.message} <button onClick={() => void mutate()}>Actualizar</button></p> : null}
      {!data && !error ? <LoadingState label="Consultando cobertura mensual…" panel={false} /> : null}
      {data ? <>
        <div className="inline-actions"><label>Año<select value={selectedYear} onChange={e => {setYear(e.target.value); setLinkMonth("");}}>{years.map(value => <option key={value}>{value}</option>)}<option value="all">Todos</option></select></label><button disabled={locked} onClick={() => void mutate()}>Actualizar</button></div>
        {data.months.length ? <TableFrame columns={COLUMNS} label="Cobertura mensual LLM" cards={true} className="taxonomy-table taxonomy-coverage-table" shellClassName="taxonomy-table-shell">
          <tbody role="rowgroup">{data.months.filter(row => selectedYear === "all" || row.month.startsWith(`${selectedYear}-`)).map(row => <tr role="row" key={row.month}>
            <TableCell column={COLUMNS[0]}>{monthLabel(row.month)}</TableCell>
            {(["comments", "incidents"] as const).map((kind, index) => <TableCell key={kind} column={COLUMNS[index + 1]}><CoverageBar counts={row[kind]} /><button disabled={locked || !row[kind].pending} onClick={() => void run(() => download(row.month, kind))} aria-label={`Descargar ${kind === "comments" ? "comentarios" : "incidencias"} pendientes de ${monthLabel(row.month)}`}>Descargar pendientes</button></TableCell>)}
            <TableCell column={COLUMNS[3]}><button disabled={locked || !row.comments.total} aria-expanded={linkMonth === row.month} onClick={() => setLinkMonth(linkMonth === row.month ? "" : row.month)}>Preparar vínculos</button></TableCell>
          </tr>)}</tbody>
        </TableFrame> : <p>No hay registros con fecha.</p>}
        {(data.undated.comments.total > 0 || data.undated.incidents.total > 0 || data.unidentified_incidents > 0) ? <p className="field-hint">Fuera de los meses: {formatVolume(data.undated.comments.total)} comentarios sin fecha, {formatVolume(data.undated.incidents.total)} incidencias sin fecha y {formatVolume(data.unidentified_incidents)} incidencias sin identificador. No se incluyen en las descargas mensuales.</p> : null}
        <div className="inline-actions">{(["comments", "incidents"] as const).map(kind => <label key={kind}>Importar ZIP de {kind === "comments" ? "comentarios" : "incidencias"}<input type="file" accept=".zip,application/zip" disabled={locked} onChange={e => {const file = e.currentTarget.files?.[0]; e.currentTarget.value = ""; if (file) void run(() => importZip(file, kind));}} /></label>)}</div>
        <ExchangeFiles result={exported} />
        <details><summary>Instrucciones para los proyectos LLM</summary><TaxonomyProjectInstructions role="classifier" context={context} /><TaxonomyProjectInstructions role="helix" context={context} /></details>
      </> : null}
      {busy ? <LoadingState label="Procesando intercambio…" panel={false} mode="refresh" /> : null}
      {message ? <p role="status">{message}</p> : null}
    </article>

  </div>;
}
