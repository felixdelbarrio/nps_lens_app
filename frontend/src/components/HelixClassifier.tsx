import { RecordTable } from "./RecordTable";
import { formatVolume, formatPercentage } from "../utils/numberFormat";
import { useState } from "react";
import useSWR from "swr";
import { LoadingState } from "./LoadingState";
import { taxonomyRequest, taxonomyUrl, type TaxonomyContext, type TaxonomyMode } from "../api";
import { TaxonomyProjectInstructions } from "./TaxonomyProjectInstructions";
import { ExchangeFiles } from "./ExchangeFiles";
import { ProjectUrlField } from "./ProjectUrlField";
import { ADDITIONAL_TOPICS, ExchangeProgress } from "./ExchangeProgress";
import { exportClassification, classificationImportMessage, type ClassificationExport } from "../utils/classificationExchange";
import { PROJECT_NAMES, TAXONOMY_NAMES } from "../utils/taxonomy";

const pendingAfterImport = (status: Status) => status.pending + status.link_pending;

type Status = { analysis_horizon?: { link_comment_start: string | null; link_comment_end: string | null; helix_start: string | null; helix_end: string | null; link_windows?:Array<{comment_start:string;comment_end:string;helix_start:string}> }; comment_total?:number|null;comment_pending?:number;excluded_without_temporal_pair?:number;reason?:string;import_summary?:{evaluations_saved:number;categories_only:number;stale:number;unchanged:number}; link_received?:number; pending_by_month?:Array<{month:string;classification:number;linking:number}>; total:number; received:number; classified:number; unassigned:number; coverage:number; mode:TaxonomyMode; taxonomy_fingerprint:string; link_pending:number; multiple:number; categories:Array<{lever:string;sublever:string;count:number}>; pending: number; taxonomies: Partial<Record<TaxonomyMode, {received:number;pending:number}>> };
export function HelixClassifier({ context, mode, url, disabled, onChange, compact = false }: { context: TaxonomyContext; mode: TaxonomyMode; url: string; disabled: boolean; onChange: () => Promise<void>; compact?: boolean }) {
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const [exported, setExported] = useState<ClassificationExport | null>(null);
  const { data, error, mutate, isValidating } = useSWR([taxonomyUrl("/helix", context), mode], () => taxonomyRequest<Status>("/helix", context), { shouldRetryOnError: false });
  async function run(action: () => Promise<void>) {
    setBusy(true); setMessage("");
    try { await action(); }
    catch (error) { setMessage(error instanceof Error ? error.message : "No se pudo completar la operación."); }
    finally { setBusy(false); }
  }
  async function importZip(file: File) {
    const body = new FormData();
    body.append("file", file);
    const result = await taxonomyRequest<Status>("/helix/import", context, { method: "POST", body });
    const success = "Clasificaciones Helix importadas con formato y citas comprobados.";
    const summary = result.import_summary;
    const details = summary ? `Evaluaciones guardadas: ${formatVolume(summary.evaluations_saved)}. Solo categoría conservada: ${formatVolume(summary.categories_only)}. Sin cambios: ${formatVolume(summary.unchanged)}.${summary.stale ? ` ${formatVolume(summary.stale)} incidencias cambiaron o ya no existen; no se ha sobrescrito su clasificación vigente.` : ""}` : "";
    const confirmation = `${success} ${details}`;
    setMessage(confirmation);
    try {
      const current = await mutate();
      await onChange();
      setMessage(current ? `${confirmation} Ámbito actual: ${classificationImportMessage(pendingAfterImport(current))} ${current.link_pending} incidencias pendientes de evaluar vínculos.` : `${confirmation} No se pudo actualizar el ámbito actual; vuelve a consultar el estado.`);
    } catch {
      setMessage(`${confirmation} La importación se ha guardado, pero no se pudo actualizar el ámbito actual; vuelve a consultar el estado.`);
    }
  }
  async function importComments(file: File) {
    const body = new FormData(); body.append("file", file);
    await taxonomyRequest("/discovery/classifier/import", context, {method:"POST", body});
    setMessage("Comentarios importados. Actualizando el ámbito de vinculación.");
    await mutate(); await onChange();
  }
  const locked = disabled || busy || isValidating || Boolean(error);
  const pending = data ? pendingAfterImport(data) : 0;
  const categoriesOnly = Boolean(data?.comment_pending);
  const reevaluate = !categoriesOnly && Boolean(data?.received) && pending === 0;
  const canExport = categoriesOnly ? Boolean(data?.pending) : Boolean(pending || data?.received);
  return <article className="settings-subsection"><h3>{PROJECT_NAMES.helix}</h3>
    {!compact ? <ProjectUrlField context={context} field="helix_classifier_url" label={`URL · ${PROJECT_NAMES.helix}`} url={url} disabled={locked} /> : null}
    <TaxonomyProjectInstructions role="helix" context={context} />
    <p>Lente activa: {TAXONOMY_NAMES[mode]} ({data?.mode || mode}) · fingerprint <code>{data?.taxonomy_fingerprint?.slice(0, 8)}</code>. Este intercambio clasifica las incidencias y evalúa sus vínculos con los comentarios. Cada lente conserva sus propios resultados.</p>
    {data?.analysis_horizon?.link_windows?.length ? <div className="field-hint">Ventanas del mes seleccionado por año: {data.analysis_horizon.link_windows.map(window => `${window.comment_start} a ${window.comment_end} (Helix desde ${window.helix_start})`).join(" · ")}</div> : data?.analysis_horizon?.link_comment_start ? <p className="field-hint">Periodo de comentarios: {data.analysis_horizon.link_comment_start} a {data.analysis_horizon.link_comment_end}. Ventana Helix: {data.analysis_horizon.helix_start} a {data.analysis_horizon.helix_end}.</p> : null}
    {!data && !error ? <LoadingState label="Consultando clasificación Helix…" panel={false} /> : null}
    {busy ? <LoadingState mode="refresh" label="Procesando clasificación…" panel={false} /> : null}
    {data ? <><ExchangeProgress counts={data} unit="incidencias" metrics={[{label:"Con categoría",value:data.classified},{label:"Sin encaje",value:data.unassigned},{...ADDITIONAL_TOPICS,value:data.multiple}]} /><p>Cobertura temática: {formatPercentage(data.coverage)}. Sin encaje incluye categorías de reserva y resultados sin categoría. Las citas comprueban procedencia; la afinidad semántica requiere revisión.</p>
    {data.categories?.length ? <details><summary>Distribución de incidencias</summary><RecordTable label="Distribución de incidencias" rows={data.categories.map(row => ({ Palanca: row.lever, Subpalanca: row.sublever, Incidencias: row.count }))} emptyMessage="Sin incidencias." /></details> : null}</> : null}
    {data && typeof data.link_received === "number" ? <p><strong>{formatVolume(data.link_received)} de {formatVolume(data.total)}</strong> incidencias con evaluación LLM vigente en el periodo seleccionado.</p> : null}
    {typeof data?.comment_total === "number" ? <p className="field-hint">Comentarios con pareja temporal posible: {formatVolume(data.comment_total - (data.comment_pending || 0))} de {formatVolume(data.comment_total)} clasificados. {data.reason}</p> : null}
    {Boolean(data?.excluded_without_temporal_pair) ? <p className="field-hint">{formatVolume(data?.excluded_without_temporal_pair || 0)} incidencias sin pareja temporal posible quedan fuera de la evaluación, no de los datos operativos.</p> : null}
    {categoriesOnly ? <><TaxonomyProjectInstructions role="classifier" context={context} /><div className="inline-actions"><button className="button secondary" disabled={locked} onClick={() => void run(async () => {setExported(null); setExported(await exportClassification({...context, linking_only:"true", taxonomy_fingerprint:data!.taxonomy_fingerprint}, "/discovery/classifier/export")); await mutate(); await onChange();})}>Descargar comentarios pendientes de este ámbito</button><label>Importar ZIP de comentarios del ámbito<input type="file" accept=".zip,application/zip" disabled={locked} onChange={e => {const file = e.currentTarget.files?.[0]; e.currentTarget.value = ""; if (file) void run(() => importComments(file));}} /></label></div></> : null}
    {categoriesOnly ? <p role="status">Puedes clasificar las incidencias pendientes ahora. La evaluación de vínculos se exportará cuando estén clasificados los comentarios relevantes; no se pierde ninguna categoría.</p> : null}
    {data ? <p>{formatVolume(data.pending + data.link_pending)} incidencias sin evaluación vigente (incluye {formatVolume(data.pending)} sin categoría). Las categorías existentes se conservan exactamente. El método de vinculación se elige en los filtros de Insights · Evidencia Helix ↔ VoC.</p> : null}
    {data?.pending_by_month?.length ? <details><summary>Pendientes por mes de la incidencia Helix</summary><RecordTable label="Pendientes por mes de la incidencia Helix" rows={data.pending_by_month.map(row => ({ Mes: row.month, "Clasificación pendiente": row.classification, "Evaluación LLM pendiente": row.linking }))} emptyMessage="Sin incidencias pendientes." /></details> : null}
    {error ? <p role="status">{error.message}</p> : null}
    <div className="inline-actions">{!categoriesOnly && Boolean(data?.pending) ? <button className="button secondary" disabled={locked} onClick={() => void run(async () => {setExported(null); setExported(await exportClassification({...context, categories_only: "true"}, "/helix/export"));})}>Descargar solo categorías de incidencias pendientes</button> : null}<button className="button primary" disabled={locked || !canExport} onClick={() => void run(async () => { setExported(null); setExported(await exportClassification({...context, reevaluate: String(reevaluate)}, "/helix/export")); })}>{categoriesOnly ? "Descargar ZIP de categorías pendientes (sin vínculos)" : reevaluate ? "Reevaluar vínculos conservando categorías" : "Descargar todos los ZIP de incidencias pendientes"}</button>
    <label>Importar ZIP de incidencias clasificadas<input type="file" accept=".zip,application/zip" disabled={locked} onChange={e => { const file = e.currentTarget.files?.[0]; e.currentTarget.value = ""; if (file) void run(() => importZip(file)); }} /></label></div>
    <ExchangeFiles result={exported} />
    {message ? <p role="status">{message}</p> : null}
  </article>;
}
