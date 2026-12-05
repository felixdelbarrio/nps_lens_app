import { monthContext, type HelixStatus } from "./HelixWorkflow";
import { useState } from "react";
import useSWR from "swr";
import { taxonomyRequest, taxonomyUrl, type TaxonomyContext, type TaxonomyMode } from "../api";
import { formatVolume, formatPercentage } from "../utils/numberFormat";
import { TableCell, TableFrame, type TableColumn } from "./TableFrame";
import { LoadingState } from "./LoadingState";

type Counts = {total: number; received: number; pending: number};
type Month = {month: string; comments: Counts; incidents: Counts};
type Coverage = {mode: TaxonomyMode; taxonomy_fingerprint: string; months: Month[]; undated: {comments: Counts; incidents: Counts}; unidentified_incidents: number};
const COLUMNS: readonly TableColumn[] = [["Periodo", "date"], ["Comentarios", "narrative"], ["Incidencias · fecha de creación", "narrative"], ["Vinculación", "action"]];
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

function LinkCoverage({context,month,disabled,onPrepare}: {context:TaxonomyContext;month:string;disabled:boolean;onPrepare:(month:string)=>void}) {
  const scoped=monthContext(context,month);
  const {data,error}=useSWR(taxonomyUrl("/helix",scoped),()=>taxonomyRequest<HelixStatus>("/helix",scoped),{shouldRetryOnError:false,revalidateOnFocus:false});
  const received=data?.link_received ?? 0;
  return <>{data ? <CoverageBar counts={{total:data.total,received,pending:data.total-received}}/> : <p className="field-hint">{error ? "No disponible" : "Consultando vínculos…"}</p>}<button disabled={disabled} onClick={()=>onPrepare(month)}>Preparar vínculos</button></>;
}
export function TaxonomyCoverage({context, classificationContext, fingerprint, disabled, onPrepare}: {context:TaxonomyContext;classificationContext:TaxonomyContext;fingerprint:string;disabled:boolean;onPrepare:(month:string)=>void}) {
  const scoped={...context,taxonomy_fingerprint:fingerprint};
  const {data,error,mutate,isValidating}=useSWR(taxonomyUrl("/coverage",scoped),()=>taxonomyRequest<Coverage>("/coverage",scoped),{shouldRetryOnError:false});
  const [year,setYear]=useState("");
  const years=[...new Set(data?.months.map(row=>row.month.slice(0,4)) || [])];
  const selectedYear=years.includes(year)?year:years[0] || "";
  return <article className="settings-subsection"><h3>Cobertura LLM por periodo</h3><p>Clasificación por mes de registro; vinculación por mes de comentarios, canal y ventana retrospectiva. Una evaluación sin vínculos también cuenta como procesada.</p><p className="field-hint">Fingerprint <code>{fingerprint.slice(0,8)}</code></p>
    {error ? <p role="alert">{error.message}</p> : null}{!data && !error ? <LoadingState label="Consultando cobertura mensual…" panel={false}/> : null}
    {data ? <><div className="inline-actions"><label>Año<select value={selectedYear} onChange={e=>setYear(e.target.value)}>{years.map(value=><option key={value}>{value}</option>)}</select></label><button disabled={disabled || isValidating} onClick={()=>void mutate()}>Actualizar</button></div>
    <TableFrame columns={COLUMNS} label="Cobertura mensual LLM" cards={true} className="taxonomy-table taxonomy-coverage-table" shellClassName="taxonomy-table-shell"><tbody role="rowgroup">{data.months.filter(row=>row.month.startsWith(selectedYear)).map(row=><tr role="row" key={row.month}><TableCell column={COLUMNS[0]}>{monthLabel(row.month)}</TableCell><TableCell column={COLUMNS[1]}><CoverageBar counts={row.comments}/></TableCell><TableCell column={COLUMNS[2]}><CoverageBar counts={row.incidents}/></TableCell><TableCell column={COLUMNS[3]}><LinkCoverage context={classificationContext} month={row.month} disabled={disabled} onPrepare={onPrepare}/></TableCell></tr>)}</tbody></TableFrame>
    <p className="field-hint">Fuera de los meses: {formatVolume(data.undated.comments.total)} comentarios sin fecha, {formatVolume(data.undated.incidents.total)} incidencias sin fecha y {formatVolume(data.unidentified_incidents)} incidencias sin identificador.</p></> : null}</article>;
}
