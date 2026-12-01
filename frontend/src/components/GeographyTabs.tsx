import { useLayoutEffect, useRef } from "react";
import { mountGeographies } from "../design/geography.js";

type Props = { owners: string[]; selected: string; onSelect: (owner: string) => void; disabled?: boolean };
export function GeographyTabs({owners, selected, onSelect, disabled=false}:Props) {
  const root=useRef<HTMLDivElement>(null);
  const callback=useRef(onSelect);
  callback.current=onSelect;
  const ownersKey=JSON.stringify(owners);
  useLayoutEffect(()=>{
    const target=root.current;
    if(target) mountGeographies(target,{owners:JSON.parse(ownersKey) as string[],selected,disabled,onSelect:value=>callback.current(value)});
  },[ownersKey,selected,disabled]);
  return <div ref={root} className="geography-tabs" role="group" aria-label="Geografías"/>;
}
