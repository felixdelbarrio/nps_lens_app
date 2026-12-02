import { icons } from "../design/icons.js";

type PrimaryNavProps = {
  items: Array<{id:string;label:string}>;
  value: string;
  onChange: (value:string)=>void;
  onReport: ()=>void;
  disabled?: boolean;
};
export function PrimaryNav({items,value,onChange,onReport,disabled=false}:PrimaryNavProps) {
  // Radar groups its report action with Administration on the right. Keep the
  // report action separate from the selected analytical/administrative view.
  const admin = items.find(item=>item.id === "admin");
  const navigation = [...items.filter(item=>item.id !== "admin"), {id:"report",label:"Informes"}, ...(admin ? [admin] : [])];
  return <nav className="main-nav" aria-label="Secciones">
    {navigation.map(item=>item.id === "report" ? (
      <button key={item.id} className="nav-button nav-utility-start" type="button" title="Descargar informe en PowerPoint" aria-label="Informes: Generar reporte en PowerPoint" data-testid="generate-report-button" disabled={disabled} onClick={onReport}>
        <span className="icon" aria-hidden="true" dangerouslySetInnerHTML={{__html:icons.report}}/><span className="nav-label">Informes</span>
      </button>
    ) : (
      <button key={item.id} id={item.id==='admin'?'admin-nav':undefined} className={`nav-button${item.id===value?' active':''}`} aria-current={item.id===value?'page':undefined} disabled={disabled} onClick={()=>onChange(item.id)} type="button" aria-label={item.label} data-view={item.id}><span className="icon" aria-hidden="true" dangerouslySetInnerHTML={{__html:icons[item.id]||''}}/><span className="nav-label">{item.label}</span>{item.id === "admin" || item.id === "linking" ? <span className="nav-label-compact" aria-hidden="true">{item.id === "admin" ? "Admin." : "Helix ↔ VoC"}</span> : null}</button>
    ))}
  </nav>;
}
