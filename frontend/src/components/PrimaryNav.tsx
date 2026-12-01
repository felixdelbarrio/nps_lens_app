import { icons } from "../design/icons.js";

type PrimaryNavProps = {
  items: Array<{id:string;label:string}>;
  value: string;
  onChange: (value:string)=>void;
  disabled?: boolean;
};
export function PrimaryNav({items,value,onChange,disabled=false}:PrimaryNavProps) {
  return <nav className="main-nav" aria-label="Secciones">
    {items.map(item=><button key={item.id} id={item.id==='admin'?'admin-nav':undefined} className={`nav-button${item.id===value?' active':''}`} aria-current={item.id===value?'page':undefined} disabled={disabled} onClick={()=>onChange(item.id)} type="button" aria-label={item.label} data-view={item.id}><span className="icon" aria-hidden="true" dangerouslySetInnerHTML={{__html:icons[item.id]||''}}/><span className="nav-label">{item.label}</span>{item.id === "admin" || item.id === "linking" ? <span className="nav-label-compact" aria-hidden="true">{item.id === "admin" ? "Admin." : "Helix ↔ VoC"}</span> : null}</button>)}
  </nav>;
}
