export type FilterOption = {value:string; label:string};
export type FilterField = {key:string;label:string;options:FilterOption[];clear?:string;fixed?:boolean;always?:boolean;testId?:string;fallback?:"latest";dependsOn?:string;optionsBy?:Record<string,FilterOption[]>};
export type FilterValues = Record<string,string>;
export type FilterConfig = {fields:FilterField[];values:FilterValues;initial?:FilterValues;commit:(values:FilterValues, action:string)=>void;disabled?:boolean};
export function mountFilters(root:HTMLElement,config:FilterConfig):()=>void;
export function chartLayout(source?:Record<string,unknown>):Record<string,unknown>;
