import { HelixClassifier } from "./HelixClassifier";
import { useState } from "react";
import useSWR from "swr";
import { LoadingState } from "./LoadingState";
import { taxonomyRequest, taxonomyUrl, type TaxonomyContext, type TaxonomyMode } from "../api";
import { TAXONOMY_NAMES } from "../utils/taxonomy";
import { formatVolume } from "../utils/numberFormat";

export type EngineStatus = {selected_engine:"rules"|"llm";base_available:boolean;ready:boolean;linking_ready:boolean;reason:string;active:TaxonomyMode;received:number;total:number;link_received?:number;link_pending?:number;comment_total?:number;comment_pending?:number;excluded_without_temporal_pair?:number};
export function ClassificationEngineControl({kind, context, disabled, onChange, allowPreparation = false}: {kind:"comments"|"helix";context:TaxonomyContext;disabled:boolean;onChange:()=>Promise<void>;allowPreparation?:boolean}) {
  const path = `/${kind}/engine`;
  const {data, error, mutate, isValidating} = useSWR(taxonomyUrl(path,context),()=>taxonomyRequest<EngineStatus>(path,context),{revalidateOnFocus:true});
  const [preparing,setPreparing] = useState(false);
  const [busy,setBusy] = useState(false);
  const [message,setMessage] = useState("");
  async function change(engine: string) {
    setBusy(true);setMessage("");
    try { const status = await taxonomyRequest<EngineStatus>(path,{...context,engine},{method:"PUT"});await mutate(status,{revalidate:false});await onChange(); }
    catch(error) { setMessage(error instanceof Error ? error.message : "No se pudo cambiar el motor."); }
    finally {setBusy(false);}
  }
  const llmRequired = kind === "comments" && data?.active === "DISCOVERED";
  const locked = disabled || busy || !data || isValidating || Boolean(error);
  return <div className="classification-engine">
    {!data && !error ? <LoadingState label="Consultando método de clasificación…" panel={false} mode="refresh" /> :
      busy || isValidating ? <LoadingState label="Actualizando clasificación…" panel={false} mode="refresh" /> : null}
    {kind === "helix" ? <>
      <span>Método de vinculación</span>
      <label className="switch-field"><span>TF-IDF / reglas</span>
        <input type="checkbox" role="switch" aria-label="Vinculación con LLM" checked={data?.selected_engine === "llm"} disabled={locked || (!data?.linking_ready && data?.selected_engine !== "llm")} onChange={e => void change(e.target.checked ? "llm" : "rules")} />
        <span>LLM semántico</span>
      </label>
      <p className="field-hint">TF-IDF compara texto y aplica reglas. LLM utiliza los vínculos evaluados en Clasifica incidencias.</p>
    </> : <label>Clasificación de comentarios<select aria-label="Clasificación de comentarios" value={llmRequired ? "llm" : data?.selected_engine || "rules"} disabled={locked || llmRequired} onChange={e => void change(e.target.value)}>
      {!llmRequired && data?.base_available ? <option value="rules">Clasificación base</option> : null}
      <option value="llm" disabled={!data?.ready}>Clasificación LLM</option>
    </select></label>}
    {llmRequired ? <p className="field-hint">Clasificación LLM requerida para DISCOVERED.</p> : null}
    {data ? <p className="field-hint">Marco: {TAXONOMY_NAMES[data.active]}. {formatVolume(data.received)} de {formatVolume(data.total)} {kind === "helix" ? "incidencias elegibles del periodo" : "comentarios del horizonte analítico"} procesados. {data.reason}</p> : null}
    {kind === "helix" && typeof data?.link_received === "number" ? <p className="field-hint">Evaluación LLM vigente: {formatVolume(data.link_received)} de {formatVolume(data.total)} incidencias elegibles del periodo.</p> : null}
    {kind === "helix" && typeof data?.comment_total === "number" ? <p className="field-hint">Comentarios interpretables con pareja temporal posible: {formatVolume(data.comment_total - (data.comment_pending || 0))} de {formatVolume(data.comment_total)} con categoría. Solo cuentan los del ámbito de vinculación.</p> : null}
    {kind === "helix" && Boolean(data?.excluded_without_temporal_pair) ? <p className="field-hint">{formatVolume(data?.excluded_without_temporal_pair || 0)} incidencias de la ventana amplia sin pareja temporal posible no bloquean la activación.</p> : null}
    {kind === "helix" && !data?.linking_ready && data?.selected_engine === "llm" ? <p role="status">El método LLM sigue seleccionado; el análisis de este ámbito está pendiente. No se sustituye por TF-IDF automáticamente.</p> : null}
    {message || error ? <p role="status">{message || error.message}</p> : null}
    {kind === "helix" && allowPreparation && data && (preparing || !data.linking_ready && data.total > 0) ? <>
      <button className="button secondary" disabled={locked} aria-expanded={preparing} onClick={() => setPreparing(value => !value)}>{preparing ? "Cerrar preparación" : "Preparar vínculos de este ámbito"}</button>
      {preparing ? <HelixClassifier key={taxonomyUrl("/helix",context)} context={context} mode={data.active} url="" compact disabled={disabled || busy} onChange={async () => {await mutate(); await onChange();}} /> : null}
    </> : null}
  </div>;
}
