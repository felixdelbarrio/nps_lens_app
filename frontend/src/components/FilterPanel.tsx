import { useEffect, useRef } from "react";
import { mountFilters, type FilterConfig, type FilterField, type FilterValues } from "../design/filters.js";
export type { FilterField, FilterValues };
export const filterOptions = (values: string[], label: (value:string)=>string = value=>value) => values.map(value=>({value,label:label(value)}));

// The imperative controller owns only this isolated host, never React-owned children.
export function FilterPanel({fields, values, initial, commit, disabled, testId}:FilterConfig & {testId?:string}) {
  const root=useRef<HTMLDivElement>(null);
  const latest=useRef(commit);
  latest.current=commit;
  const first=useRef<FilterValues>(initial || values);
  const signature=JSON.stringify({fields,values,initial:initial || first.current,disabled});
  useEffect(()=>{
    const target=root.current;
    if(!target)return;
    const config=JSON.parse(signature) as Omit<FilterConfig,"commit">;
    return mountFilters(target,{...config,commit:(next,action)=>latest.current(next,action)});
  },[signature]);
  return <div ref={root} className="radar-filters" data-testid={testId} />;
}
