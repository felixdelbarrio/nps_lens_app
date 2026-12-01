export type Geography = {value:string;code:string;label:string;flag:string};
export function geographyOptions(owners:string[]):Geography[];
export function mountGeographies(target:HTMLElement, config:{owners:string[];selected:string;onSelect:(owner:string)=>void;disabled?:boolean}):()=>void;
