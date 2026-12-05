import { useState } from "react";
import useSWR from "swr";
import { taxonomyRequest, taxonomyUrl, type TaxonomyContext } from "../api";
import { exportClassification, type ClassificationExport } from "../utils/classificationExchange";
import { ExchangeFiles } from "./ExchangeFiles";
import { ExchangeProgress } from "./ExchangeProgress";
import { TaxonomyProjectInstructions } from "./TaxonomyProjectInstructions";
import { ProjectUrlField } from "./ProjectUrlField";

export type HelixStatus = {total:number; received:number; pending:number; link_received:number; link_pending:number; comment_pending?:number; reason?:string};
export function monthContext(context: TaxonomyContext, month: string): TaxonomyContext {
  return {...context, pop_year:month.slice(0,4), pop_month:month.slice(5), nps_group:"Todos"};
}
export function HelixWorkflow({context, fingerprint, url, disabled, linking, month, onMonth, onChange}: {context:TaxonomyContext; fingerprint:string; url:string; disabled:boolean; linking:boolean; month:string; onMonth:(month:string)=>void; onChange:()=>Promise<void>}) {
  const scoped = linking ? monthContext(context, month) : {...context, categories_only:"true", ...(month ? {classification_month:month} : {})};
  const {data,error,mutate,isValidating} = useSWR(!linking || month ? taxonomyUrl("/helix",scoped) : null, () => taxonomyRequest<HelixStatus>("/helix",scoped), {shouldRetryOnError:false});
  const [busy,setBusy] = useState(false);
  const [message,setMessage] = useState("");
  const [exported,setExported] = useState<ClassificationExport|null>(null);
  const title = linking ? "Vincula Helix ↔ VoC" : "Clasifica incidencias";
  const received = linking ? data?.link_received ?? 0 : data?.received ?? 0;
  const counts = {total:data?.total ?? 0,received,pending:(data?.total ?? 0)-received};
  const locked = disabled || busy || isValidating || !data || Boolean(error);
  const eligible = !linking || (!data?.pending && !data?.comment_pending);
  async function run(action:()=>Promise<void>) {
    setBusy(true);setMessage("");
    try {await action();} catch(e) {setMessage(e instanceof Error ? e.message : "No se pudo completar la operación.");} finally {setBusy(false);}
  }
  return <article className="settings-subsection"><h3>{title}</h3>
    <p>{linking ? "Evalúa vínculos sin modificar categorías. Se requiere clasificación completa del ámbito." : "Clasificación independiente de comentarios y de la vinculación."}</p>
    <label>{linking ? "Mes de vinculación" : "Mes de clasificación de incidencias (opcional)"}<input type="month" value={month} disabled={disabled || busy} onChange={e=>{onMonth(e.target.value);setExported(null);setMessage("");}} /></label>
    {!linking ? <ProjectUrlField context={context} field="helix_classifier_url" label="URL · Clasifica incidencias" url={url} disabled={disabled || busy}/> : null}
    <TaxonomyProjectInstructions role="helix" context={context} label={title}/>
    <p className="field-hint">{linking ? "Usa el protocolo Helix existente: conserva classification y devuelve links, incluso si están vacíos." : "El ZIP de categorías no contiene candidatos; devuelve links vacíos."}</p>
    <p className="field-hint">Fingerprint <code>{fingerprint.slice(0,8)}</code>{linking ? ` · Canal: ${context.score_channel || "Todos"} · Ventana: ${context.max_days_apart || "configurada"} días` : ""}</p>
    {data ? <ExchangeProgress counts={counts} unit={linking ? "evaluaciones de incidencias" : "incidencias"} metrics={[]}/> : null}
    {linking && data && !eligible ? <p role="status">{data.reason || "Completa las clasificaciones del ámbito."}</p> : null}
    {error ? <p role="alert">{error.message}<button onClick={()=>void mutate()}>Actualizar</button></p> : null}
    <div className="inline-actions"><button className="button primary" disabled={locked || !eligible || !counts.pending} onClick={()=>void run(async()=>{setExported(null);setExported(await exportClassification({...scoped,taxonomy_fingerprint:fingerprint,...(linking ? {links_only:"true"} : {})},"/helix/export"));})}>{linking ? "Descargar ZIP de vínculos pendientes" : "Descargar ZIP de incidencias pendientes"}</button>
    <label>{linking ? "Importar ZIP de vínculos" : "Importar ZIP de incidencias clasificadas"}<input type="file" accept=".zip,application/zip" disabled={disabled || busy} onChange={e=>{const file=e.currentTarget.files?.[0];e.currentTarget.value="";if(file)void run(async()=>{const body=new FormData();body.append("file",file);await taxonomyRequest("/helix/import",context,{method:"POST",body});setMessage("ZIP importado.");await mutate();await onChange();});}}/></label></div>
    <ExchangeFiles result={exported}/>{message ? <p role="status">{message}</p> : null}
  </article>;
}
