import { icons } from "./icons.js";
import { beginLoading, resetLoading } from "./loading.js";

// One controller for the React desktop and the Apps Script HTML application.
// A field can be immutable (published snapshot) or depend on a second draft field.
let sequence = 0;
const normalized = value => String(value).normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
const optionList = (field, values) => field.optionsBy?.[values[field.dependsOn]] || field.options;
const optionLabel = (field, values) => optionList(field, values).find(option => option.value === values[field.key])?.label ?? values[field.key] ?? '';
function make(tag, attributes = {}, text = '') {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  if (text) node.textContent = text;
  return node;
}
function button(text, className = 'button secondary', attributes = {}) {
  return make('button', {type:'button', class:className, ...attributes}, text);
}

// Single-select variant of Market Pulse's searchable-select control. Native select
// stays as the canonical form control; the popup mirrors it and provides keyboard search.
function searchable(select, label, onChange) {
  const root = make('div',{class:'searchable-select'});
  const trigger = button('', 'select-trigger', {'aria-haspopup':'listbox','aria-expanded':'false'});
  const popup = make('div',{class:'select-popup',popover:'manual',hidden:''});
  const search = make('input',{type:'search',placeholder:'Buscar opciones','aria-label':'Buscar opciones: '+label,role:'combobox','aria-autocomplete':'list','aria-expanded':'false'});
  const list = make('div',{class:'select-options',role:'listbox','aria-label':label,id:select.id+'-options',tabindex:'-1'});
  const empty = make('p',{class:'small muted',hidden:''},'Sin coincidencias');
  trigger.setAttribute('aria-controls',list.id); search.setAttribute('aria-controls',list.id);
  popup.append(search,list,empty); root.append(trigger,popup,select); select.hidden=true;
  let opened=false, active=-1, options=[];
  function highlight(index) {
    active=index;
    options.forEach((item,i)=>item.classList.toggle('is-focused',i===active));
    const id=options[index]?.id;
    for (const control of [search,list]) if(id)control.setAttribute('aria-activedescendant',id);else control.removeAttribute('aria-activedescendant');
  }
  function position() {
    const rect=trigger.getBoundingClientRect(), height=document.documentElement.clientHeight;
    if(!rect.width || rect.bottom<0 || rect.top>height){close(false);return;}
    const below=height-rect.bottom, above=rect.top, upward=below<popup.scrollHeight&&above>below;
    Object.assign(popup.style,{left:rect.left+'px',width:rect.width+'px',maxHeight:Math.max(0,upward?above:below)+'px',top:upward?'auto':rect.bottom+'px',bottom:upward?height-rect.top+'px':'auto'});
  }
  function filter() {
    const query=normalized(search.value);
    for (const item of list.children) item.hidden=!normalized(item.textContent).includes(query);
    options=[...list.children].filter(item=>!item.hidden&&!item.disabled);
    empty.hidden=options.length!==0;
    const selected=options.findIndex(item=>item.getAttribute('aria-selected')==='true');
    highlight(selected<0?0:selected);
    if(opened)position();
  }
  function refresh() {
    const selected=select.selectedOptions[0];
    trigger.textContent=selected?.textContent||'Sin selección'; trigger.setAttribute('aria-label',label+': '+trigger.textContent);
    search.hidden=select.options.length<=6;
    list.replaceChildren(...[...select.options].map((option,index)=>{
      const item=button(option.textContent,'', {role:'option',id:list.id+'-'+index,tabindex:'-1','aria-selected':String(option.selected)});
      item.disabled=option.disabled;
      item.addEventListener('pointerover',()=>highlight(options.indexOf(item)));
      item.addEventListener('click',()=>{select.value=option.value;close(true);onChange(select.value);});
      return item;
    }));
    filter();
  }
  function outside(event){if(!root.contains(event.target))close(false);}
  function close(focus=false){if(!opened)return;opened=false; if(typeof popup.hidePopover==='function')popup.hidePopover();popup.hidden=true;trigger.setAttribute('aria-expanded','false');search.setAttribute('aria-expanded','false');window.removeEventListener('resize',position);window.removeEventListener('scroll',position,true);document.removeEventListener('pointerdown',outside);document.removeEventListener('focusin',outside);search.value='';if(focus)trigger.focus({preventScroll:true});}
  function open(){if(opened)return;opened=true;popup.hidden=false;trigger.setAttribute('aria-expanded','true');search.setAttribute('aria-expanded','true');if(typeof popup.showPopover==='function')popup.showPopover();filter();if(!opened)return;(search.hidden?list:search).focus({preventScroll:true});window.addEventListener('resize',position);window.addEventListener('scroll',position,true);document.addEventListener('pointerdown',outside);document.addEventListener('focusin',outside);}
  trigger.onclick=()=>opened?close():open();search.oninput=filter;
  select.onchange=()=>onChange(select.value);
  root.addEventListener('keydown',event=>{
    if(event.key==='Escape'&&opened){event.preventDefault();event.stopPropagation();close(true);}
    else if(['ArrowDown','ArrowUp','Home','End'].includes(event.key)){
      // Do not steal Home/End from the search input.
      if(event.target===search&&['Home','End'].includes(event.key))return;
      event.preventDefault();const was=opened;if(!was)open();if(!options.length)return;
      const step=event.key==='ArrowUp'?-1:1;
      highlight(event.key==='Home'?0:event.key==='End'?options.length-1:!was?(step===1?0:options.length-1):(active+step+options.length)%options.length);options[active]?.scrollIntoView({block:'nearest'});
    }else if(event.key==='Enter'&&opened&&event.target!==trigger){event.preventDefault();options[active]?.click();}
  });
  return {root,refresh,close};
}

export function mountFilters(root, {fields, values, initial, commit, disabled=false}) {
  const uid='nps-filters-'+(++sequence);
  const editable=fields.filter(field=>!field.fixed&&(field.inputType||field.options.length>0));
  const initialValues={...values,...initial};
  const allValues=Object.fromEntries(fields.map(field=>[field.key,field.fixed?values[field.key]:(field.clear??values[field.key])]));
  let draft={...values};
  const toolbar=make('div',{class:'selection-toolbar'}), opener=button('','button secondary',{'aria-haspopup':'dialog','aria-controls':uid});
  opener.innerHTML=icons.filter+' <span>Filtros</span>';opener.disabled=disabled;
  const chips=make('div',{class:'filter-chips','aria-label':'Filtros activos','aria-live':'polite'});
  toolbar.append(opener,chips);root.classList.add('radar-filters');root.replaceChildren(toolbar);
  function reconcile(input){const next={...values,...input};for(const field of fields){if(field.fixed){next[field.key]=values[field.key];continue;}if(field.inputType){next[field.key]=String(next[field.key]??'');if(field.inputType==='search')next[field.key]=next[field.key].trim();continue;}const choices=optionList(field,next);if(!choices.some(option=>option.value===next[field.key]))next[field.key]=(field.fallback==='latest'?choices.filter(option=>option.value!==field.clear).slice(-1)[0]?.value:undefined)??choices.find(option=>option.value===field.clear)?.value??choices[0]?.value??next[field.key];}return next;}
  function apply(next,action){if(disabled)return;close();commit(reconcile(next),action);requestAnimationFrame(()=>{if(!document.activeElement||document.activeElement===document.body)root.querySelector('[aria-haspopup=dialog]')?.focus({preventScroll:true});});}
  for(const field of fields){
    if(!field.always&&!field.fixed&&values[field.key]===allValues[field.key])continue;
    const caption=field.label+': '+optionLabel(field,values), removable=!field.fixed&&field.clear!==undefined&&(field.inputType||optionList(field,values).some(option=>option.value===field.clear))&&values[field.key]!==allValues[field.key];
    const chip=removable?button('','filter-chip',{'aria-label':'Quitar filtro '+field.label}):make('span',{class:'filter-chip'});
    chip.append(make('span',{},caption));
    if(removable){chip.append(make('span',{'aria-hidden':'true'},'×'));chip.disabled=disabled;chip.onclick=()=>apply({...values,[field.key]:allValues[field.key]},'remove');}
    chips.append(chip);
  }
  chips.hidden=!chips.childElementCount;
  // Read-only published context uses the exact same chip component, without a fake filter action.
  opener.hidden=!editable.length;
  if(!editable.length)return ()=>root.replaceChildren();
  const dialog=make('dialog',{class:'filter-dialog',id:uid,'aria-labelledby':uid+'-title'});
  const header=make('div',{class:'dialog-header'}), closeButton=button('✕','button secondary',{'aria-label':'Cerrar panel','data-close':''});
  header.append(make('h2',{id:uid+'-title'},'Filtros'),closeButton);
  const form=make('form',{class:'filter-panel',id:uid+'-form'}), actions=make('div',{class:'filter-dialog-actions'});
  const restore=button('Restaurar filtros iniciales'), all=button('Ver todo'), submit=make('button',{class:'button primary',type:'submit',form:uid+'-form'},'Aplicar filtros');
  actions.append(restore,all,submit);dialog.append(header,form,actions);root.append(dialog);
  const controls=[];
  function update(){for(const {field,select,combo} of controls){if(combo){select.replaceChildren(...optionList(field,draft).map(option=>make('option',{value:option.value},option.label)));select.value=draft[field.key]??'';combo.refresh();}else select.value=draft[field.key]??'';}validateDates();}
  function validateDates(){for(const {field,select} of controls){if(field.inputType==='date'&&field.minField){const min=draft[field.minField]||'';select.min=min;select.setCustomValidity(min&&select.value&&select.value<min?'La fecha final no puede ser anterior a la inicial.':'');}}}
  function changed(field,value){draft=reconcile({...draft,[field.key]:value});update();}
  for(const field of fields){
    const wrapper=make('div',{class:'filter-field'});
    if(field.fixed||(!field.inputType&&!field.options.length)){wrapper.append(make('label',{},field.label),make('div',{class:'fixed-filter'},optionLabel(field,values)));form.append(wrapper);continue;}
    if(field.inputType){
      const input=make('input',{type:field.inputType,name:field.key,id:uid+'-'+field.key,'aria-label':field.label,autocomplete:'off'});
      if(field.testId)input.dataset.testid=field.testId;
      if(field.placeholder)input.placeholder=field.placeholder;
      if(field.inputType==='search')input.maxLength=180;
      input.addEventListener('input',()=>{draft={...draft,[field.key]:input.value};validateDates();});
      wrapper.append(make('label',{for:input.id},field.label),input);form.append(wrapper);controls.push({field,select:input});continue;
    }
    const select=make('select',{name:field.key,id:uid+'-'+field.key,'aria-label':field.label});
    if(field.testId)select.dataset.testid=field.testId;
    const label=make('label',{for:select.id},field.label);
    const combo=searchable(select,field.label,value=>changed(field,value));label.onclick=event=>{event.preventDefault();combo.root.querySelector('button').focus();};wrapper.append(label,combo.root);form.append(wrapper);controls.push({field,select,combo});
  }
  function close(){controls.forEach(({combo})=>combo?.close());if(dialog.open){if(typeof dialog.close==='function')dialog.close();else dialog.removeAttribute('open');}if(!opener.hidden)opener.focus({preventScroll:true});}
  opener.onclick=()=>{draft=reconcile(values);update();if(typeof dialog.showModal==='function')dialog.showModal();else dialog.setAttribute('open','');};
  closeButton.onclick=close;dialog.addEventListener('cancel',event=>{event.preventDefault();close();});dialog.addEventListener('close',()=>controls.forEach(({combo})=>combo?.close()));
  dialog.addEventListener('click',event=>{if(event.target===dialog){const bounds=dialog.getBoundingClientRect();if(event.clientX<bounds.left||event.clientX>bounds.right||event.clientY<bounds.top||event.clientY>bounds.bottom)close();}});
  restore.onclick=()=>apply(initialValues,'restore');all.onclick=()=>apply(allValues,'all');
  form.onsubmit=event=>{event.preventDefault();apply(draft,'apply');};
  update();
  return ()=>{controls.forEach(({combo})=>combo?.close());if(dialog.open&&typeof dialog.close==='function')dialog.close();root.replaceChildren();};
}

// Keep the full chart data; only layout changes with the actual container width.
export function chartLayout(source = {}, width = 0, data = []) {
  const tokens=getComputedStyle(document.documentElement);
  const size=parseFloat(tokens.getPropertyValue('--text-s'))||12;
  const font={...(source.font||{}),family:tokens.getPropertyValue('--font-body').trim(),color:tokens.getPropertyValue('--color-primary-text-main').trim(),size:Math.max(size,Number(source.font?.size)||0)};
  const layout={...source,autosize:!width,uirevision:source.uirevision??"nps-responsive",font,paper_bgcolor:tokens.getPropertyValue('--color-primary-bg-alternative').trim(),plot_bgcolor:tokens.getPropertyValue('--color-primary-bg-surface').trim()};
  delete layout.width;
  if(width>0)layout.width=width;
  if(!width||width>520)return layout;
  const margin=source.margin||{};
  layout.margin={...margin,l:Math.min(margin.l??40,40),r:Math.min(margin.r??24,24),t:source.title||source.showlegend!==false?Math.min(margin.t??56,64):Math.min(margin.t??24,24),b:Math.min(margin.b??48,56),autoexpand:true};
  if(source.title)layout.title={...(typeof source.title==='string'?{text:source.title}:source.title),automargin:true};
  const axes=new Set(['xaxis','yaxis',...Object.keys(source).filter(key=>/^[xy]axis\d*$/.test(key))]);
  // Keep the original values and hover text. Only axis display labels wrap.
  const wrap=(value,max=14)=>String(value).replace(/<br\s*\/?\s*>/gi,' ').split(/\s+/).reduce((lines,word)=>{
    const pieces=word.match(new RegExp(`.{1,${max}}`,'gu'))||[''];
    for(const piece of pieces){const i=lines.length-1;if(!lines[i])lines[i]=piece;else if(lines[i].length+1+piece.length<=max)lines[i]+=' '+piece;else lines.push(piece);}
    return lines;
  },['']).map(line=>line.replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]))).join('<br>');
  const maxY=Math.max(9,Math.min(18,Math.floor(width/22)));
  let minHeight=320;
  for(const key of axes){
    const axis=source[key]||{};
    const next={...axis,automargin:true,tickfont:{...(axis.tickfont||{}),size:Math.max(size,Number(axis.tickfont?.size)||0)}};
    const direction=key[0];
    const traceAxis=key.replace('axis','');
    const traces=data.filter(trace=>(trace[key[0]+'axis']||direction)===traceAxis);
    if(direction==='y'){
      const categories=[...new Set(traces.filter(trace=>axis.type==='category'||trace.orientation==='h'||trace.type==='heatmap').flatMap(trace=>Array.isArray(trace.y)?trace.y:[]))];
      if(Array.isArray(axis.ticktext)&&axis.ticktext.some(value=>String(value).length>maxY))next.ticktext=axis.ticktext.map(value=>wrap(value,maxY));
      else if(!axis.ticktext&&!axis.tickvals&&categories.length&&categories.every(value=>typeof value==='string')&&categories.some(value=>value.length>maxY))Object.assign(next,{tickmode:'array',tickvals:categories,ticktext:categories.map(value=>wrap(value,maxY))});
      if(categories.length){
        const lines=categories.reduce((total,value)=>total+wrap(value,maxY).split('<br>').length,0);
        minHeight=Math.max(minHeight,lines*(size+5)+120);
      }
    }else if(!axis.tickvals){
      next.nticks=Math.min(axis.nticks||5,Math.max(3,Math.floor(width/85)));
      if(traces.some(trace=>trace.type==='heatmap'))next.tickangle=-55;
    }
    // Long axis titles also wrap, instead of overflowing the available drawing area.
    if(axis.title){
      const title=typeof axis.title==='string'?{text:axis.title}:axis.title;
      if(title.text)next.title={...title,text:wrap(title.text,Math.max(16,Math.floor(width/11))),font:{...(title.font||{}),size:Math.max(size,Number(title.font?.size)||0)}};
    }
    layout[key]=next;
  }
  if(source.coloraxis?.colorbar){
    const bar=source.coloraxis.colorbar;
    layout.coloraxis={...source.coloraxis,colorbar:{...bar,orientation:'h',x:0.5,xanchor:'center',y:1.04,yanchor:'bottom',len:0.95,thickness:12,title:{text:typeof bar.title==='string'?bar.title:bar.title?.text||'',side:'top',font:{size}},tickfont:{...(bar.tickfont||{}),size}}};
    minHeight+=80;layout.margin.t=Math.max(layout.margin.t,80);
  }
  if(source.showlegend!==false){
    layout.legend={...(source.legend||{}),orientation:'h',x:0,xanchor:'left',y:-0.22,yanchor:'top',font:{...(source.legend?.font||{}),size:Math.max(size,Number(source.legend?.font?.size)||0)}};
    minHeight+=Math.max(48,data.length*18);
  }
  layout.height=Math.max(Number(source.height)||0,minHeight);
  return layout;
}

// One lifecycle for both runtimes. Separate graph node prevents a late Plotly
// promise from purging a new figure when a filter or geography changes.
export function mountChart(root, plotly, figure) {
  resetLoading(root);
  const graph=document.createElement('div');graph.className='plotly-graph';root.replaceChildren(graph);
  const finishLoading=beginLoading(root,'replace','Preparando visualización…');
  let disposed=false, rendering=false, rendered=false, lastWidth=0, frame=0;
  const config={displayModeBar:false,...figure.config,responsive:false};
  const schedule=()=>{if(!disposed&&!frame)frame=requestAnimationFrame(()=>{frame=0;void draw();});};
  async function draw(){
    if(disposed||rendering||!root.isConnected)return;
    const width=Math.floor(root.clientWidth);
    if(!width||width===lastWidth)return;
    rendering=true;lastWidth=width;
    try{
      const layout=chartLayout(figure.layout||{},width,figure.data||[]);
      await (rendered?plotly.react(graph,figure.data||[],layout,config):plotly.newPlot(graph,figure.data||[],layout,config));
      rendered=true;
    }catch(error){
      if(!disposed){graph.textContent='No se ha podido mostrar la visualización.';graph.className='plotly-graph empty-state';}
    }finally{
      rendering=false;finishLoading();
      if(disposed)plotly.purge(graph);
      else if(Math.floor(root.clientWidth)!==lastWidth)schedule();
    }
  }
  const observer=typeof ResizeObserver==='function'?new ResizeObserver(schedule):null;
  if(observer)observer.observe(root);else window.addEventListener('resize',schedule);
  schedule();
  return ()=>{disposed=true;finishLoading();if(frame)cancelAnimationFrame(frame);observer?.disconnect();if(!observer)window.removeEventListener('resize',schedule);if(!rendering&&rendered)plotly.purge(graph);graph.remove();};
}
