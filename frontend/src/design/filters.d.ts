export type FilterOption = {value:string; label:string};
export type FilterField = {key:string;label:string;options:FilterOption[];clear?:string;fixed?:boolean;always?:boolean;testId?:string;inputType?:"search"|"date";placeholder?:string;minField?:string;fallback?:"latest";dependsOn?:string;optionsBy?:Record<string,FilterOption[]>};
export type FilterValues = Record<string,string>;
export type FilterConfig = {fields:FilterField[];values:FilterValues;initial?:FilterValues;commit:(values:FilterValues, action:string)=>void;disabled?:boolean};
export function mountFilters(root:HTMLElement,config:FilterConfig):()=>void;
export function chartLayout(source?:Record<string,unknown>, width?:number, data?:unknown[]):Record<string,unknown>;
export type PlotlyRenderer = {
  newPlot(root: HTMLDivElement, data: unknown[], layout?: Record<string, unknown>, config?: Record<string, unknown>): Promise<void>;
  react(root: HTMLDivElement, data: unknown[], layout?: Record<string, unknown>, config?: Record<string, unknown>): Promise<void>;
  purge(root: HTMLDivElement): void;
};
export function mountChart(root:HTMLElement,plotly:PlotlyRenderer,figure:{data?:unknown[];layout?:Record<string,unknown>;config?:Record<string,unknown>}):()=>void;
