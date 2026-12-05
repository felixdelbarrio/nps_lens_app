import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { SWRConfig } from "swr";
import { afterEach, expect, it, vi } from "vitest";
import { HelixClassifier } from "./HelixClassifier";
import { ClassificationEngineControl } from "./ClassificationEngineControl";
afterEach(() => vi.unstubAllGlobals());
it("imports independent taxonomy assignments without method selectors and autosaves URL", async () => {
  const fetcher = vi.fn(async (url: string) => {
    if (url.includes("/instructions")) return new Response(JSON.stringify({versions:{designer:"1",classifier:"1",helix:"2",normalizer:"1"},helix:"Reglas Helix"}));
    return new Response(JSON.stringify({pending:2,taxonomies:{SOURCE:{received:0,pending:1},COMPLETED:{received:0,pending:1}}}));
  });
  vi.stubGlobal("fetch", fetcher);
  const onChange = vi.fn(async () => {});
  const user = userEvent.setup();
  render(<SWRConfig value={{provider: () => new Map()}}><HelixClassifier context={{service_origin:"Bank"}} mode="SOURCE" url="https://chatgpt.com/g/test" disabled={false} onChange={onChange} /></SWRConfig>);
  expect(screen.queryByRole("switch")).not.toBeInTheDocument();
  expect(screen.queryByRole("combobox")).not.toBeInTheDocument();
  const url = screen.getByLabelText("URL · Clasifica incidencias");
  await waitFor(() => expect(url).toBeEnabled());
  await user.clear(url); await user.type(url,"https://chatgpt.com/g/updated"); await user.tab();
  await waitFor(() => expect(fetcher).toHaveBeenCalledWith(expect.stringContaining("/discovery"), expect.objectContaining({method:"PUT",body:JSON.stringify({helix_classifier_url:"https://chatgpt.com/g/updated"})})));
  const input = screen.getByLabelText("Importar ZIP de incidencias clasificadas");
  await waitFor(() => expect(input).toBeEnabled());
  await user.upload(input, new File(["ZIP"], "response.zip", {type:"application/zip"}));
  await waitFor(() => expect(onChange).toHaveBeenCalled());
});
it.each([false,true])("enables the linking toggle only when linking_ready=%s", async ready => {
  let engine = "rules";
  const fetcher = vi.fn(async (url: string, init?: RequestInit) => {
    if (init?.method === "PUT") engine = new URL(url, "http://localhost").searchParams.get("engine")!;
    return Response.json({selected_engine:engine,ready:true,linking_ready:ready,reason:ready ? "" : "Completa comentarios e incidencias",active:"SOURCE"});
  });
  vi.stubGlobal("fetch",fetcher);
  const user = userEvent.setup();
  render(<SWRConfig value={{provider: () => new Map()}}><ClassificationEngineControl kind="helix" context={{service_origin:"Bank"}} disabled={false} onChange={async () => {}} /></SWRConfig>);
  await screen.findByText(/Marco: Taxonomía Original/);
  const toggle = screen.getByRole("switch", {name:"Vinculación con LLM"});
  expect(screen.queryByLabelText("Importar ZIP de vínculos evaluados")).not.toBeInTheDocument();
  if (ready) {
    expect(toggle).toBeEnabled();
    await user.click(toggle);
    await waitFor(()=>expect(toggle).toBeChecked());
    await user.click(toggle);
    await waitFor(()=>expect(toggle).not.toBeChecked());
    expect(fetcher).toHaveBeenCalledWith(expect.stringContaining("engine=rules"),expect.objectContaining({method:"PUT"}));
  } else {
    expect(toggle).toBeDisabled();
    expect(screen.getByText(/Completa comentarios e incidencias/)).toBeInTheDocument();
  }
});
it("allows returning to rules when the selected LLM has pending evaluations", async () => {
  let engine = "llm";
  const fetcher = vi.fn(async (url: string, init?: RequestInit) => {
    if (init?.method === "PUT") engine = new URL(url, "http://localhost").searchParams.get("engine")!;
    return Response.json({selected_engine:engine,ready:false,linking_ready:false,reason:"Evaluación LLM pendiente",active:"DISCOVERED",received:1,total:2});
  });
  vi.stubGlobal("fetch", fetcher);
  const onChange = vi.fn(async () => {});
  render(<SWRConfig value={{provider: () => new Map()}}><ClassificationEngineControl kind="helix" context={{service_origin:"Bank"}} disabled={false} onChange={onChange} /></SWRConfig>);
  await screen.findByText(/Evaluación LLM pendiente/);
  const toggle = screen.getByRole("switch", {name:"Vinculación con LLM"});
  expect(toggle).toBeChecked();
  expect(toggle).toBeEnabled();
  await userEvent.click(toggle);
  await waitFor(() => expect(toggle).not.toBeChecked());
  expect(toggle).toBeDisabled();
  expect(fetcher).toHaveBeenCalledWith(expect.stringContaining("engine=rules"), expect.objectContaining({method:"PUT"}));
  await waitFor(() => expect(onChange).toHaveBeenCalled());
});
it("exports pending link evaluations from the incident classifier", async () => {
  const fetcher = vi.fn(async (url: string) => {
    if (url.includes("/instructions")) return Response.json({versions:{helix:"2"},helix:"Reglas Helix"});
    if (url.includes("/export")) return Response.json({saved_paths:[],saved_directory:null,batches:0});
    return Response.json({mode:"DISCOVERED",taxonomy_fingerprint:"abcdef123456",pending:0,link_pending:2,total:2,received:2});
  });
  vi.stubGlobal("fetch", fetcher);
  render(<SWRConfig value={{provider: () => new Map()}}><HelixClassifier context={{service_origin:"Bank"}} mode="DISCOVERED" url="" disabled={false} onChange={async () => {}} /></SWRConfig>);
  await screen.findByText("abcdef12");
  const button = screen.getByRole("button",{name:"Descargar todos los ZIP de incidencias pendientes"});
  expect(button).toBeEnabled();
  expect(screen.queryByText("Vínculos NPS")).not.toBeInTheDocument();
  await userEvent.click(button);
  await waitFor(() => expect(fetcher).toHaveBeenCalledWith(expect.stringMatching(/\/helix\/export\?.*reevaluate=false/), expect.objectContaining({method:"POST"})));
});

it("requires LLM for discovered comments and never offers rules", async () => {
  vi.stubGlobal("fetch", vi.fn(async () => Response.json({active:"DISCOVERED",selected_engine:"llm",base_available:false,ready:false,total:3,received:0,reason:"Clasificación pendiente"})));
  render(<SWRConfig value={{provider: () => new Map()}}><ClassificationEngineControl kind="comments" context={{service_origin:"Bank"}} disabled={false} onChange={async () => {}} /></SWRConfig>);
  await screen.findByText("Clasificación LLM requerida para DISCOVERED.");
  expect(screen.getByLabelText("Clasificación de comentarios")).toHaveValue("llm");
  expect(screen.queryByRole("option", {name:"Clasificación base"})).not.toBeInTheDocument();
});

it("selects available base and LLM comment classifications using the existing endpoint", async () => {
  let selected_engine = "rules";
  const fetcher = vi.fn(async (url: string, init?: RequestInit) => {
    if (init?.method === "PUT") selected_engine = new URL(url,"http://localhost").searchParams.get("engine")!;
    return Response.json({active:"COMPLETED",selected_engine,base_available:true,ready:true,total:3,received:3});
  });
  vi.stubGlobal("fetch",fetcher);
  render(<SWRConfig value={{provider: () => new Map()}}><ClassificationEngineControl kind="comments" context={{service_origin:"Bank"}} disabled={false} onChange={async () => {}} /></SWRConfig>);
  await screen.findByText(/Marco: Taxonomía Manual/);
  const selector = screen.getByLabelText("Clasificación de comentarios");
  await userEvent.selectOptions(selector,"llm");
  await waitFor(() => expect(selector).toHaveValue("llm"));
  await userEvent.selectOptions(selector,"rules");
  await waitFor(() => expect(selector).toHaveValue("rules"));
  expect(fetcher).toHaveBeenCalledWith(expect.stringContaining("/comments/engine?"), expect.objectContaining({method:"PUT"}));
});

it("allows reevaluating links when the previous evaluation has no pending incidents", async () => {
  const fetcher = vi.fn(async (url: string) => {
    if (url.includes("/instructions")) return Response.json({versions:{helix:"1"},helix:"Clasifica incidencias y evalúa vínculos"});
    if (url.includes("/export")) return Response.json({saved_paths:[],saved_directory:null,batches:0});
    return Response.json({mode:"DISCOVERED",pending:0,link_pending:0,total:1902,received:1902});
  });
  vi.stubGlobal("fetch", fetcher);
  render(<SWRConfig value={{provider: () => new Map()}}><HelixClassifier context={{service_origin:"Bank"}} mode="DISCOVERED" url="" disabled={false} onChange={async () => {}} /></SWRConfig>);
  const button = await screen.findByRole("button",{name:"Reevaluar vínculos conservando categorías"});
  expect(button).toBeEnabled();
  await userEvent.click(button);
  await waitFor(() => expect(fetcher).toHaveBeenCalledWith(expect.stringMatching(/\/helix\/export\?.*reevaluate=true/), expect.objectContaining({method:"POST"})));
});

it("distinguishes the selected comment period from Helix lookback and pending decisions", async () => {
  vi.stubGlobal("fetch", vi.fn(async (url: string) => {
    if (url.includes("/instructions")) return Response.json({versions:{helix:"1"},helix:"Clasifica incidencias"});
    return Response.json({mode:"DISCOVERED",total:3,received:2,classified:2,unassigned:0,multiple:0,coverage:2/3,pending:1,link_pending:1,link_received:1,analysis_horizon:{link_comment_start:"2026-08-01",link_comment_end:"2026-08-31",helix_start:"2026-05-03",helix_end:"2026-08-31"},pending_by_month:[{month:"2026-05",classification:1,linking:0},{month:"2026-08",classification:0,linking:1}]});
  }));
  render(<SWRConfig value={{provider: () => new Map()}}><HelixClassifier context={{service_origin:"Bank",pop_year:"2026",pop_month:"08"}} mode="DISCOVERED" url="" disabled={false} onChange={async () => {}} /></SWRConfig>);
  expect(await screen.findByText(/Ventana Helix: 2026-05-03 a 2026-08-31/)).toBeInTheDocument();
  expect(screen.getByText(/incidencias con evaluación LLM vigente en el periodo seleccionado/)).toBeInTheDocument();
  await userEvent.click(screen.getByText("Pendientes por mes de la incidencia Helix"));
  expect(screen.getByText("2026-05")).toBeInTheDocument();
  expect(screen.getByText("2026-08")).toBeInTheDocument();
  expect(screen.getByRole("button",{name:"Descargar todos los ZIP de incidencias pendientes"})).toBeEnabled();
});

it("classifies the exact scope independently of the linking selector", async () => {
  const context = {service_origin:"Bank",pop_year:"2026",pop_month:"07",score_channel:"Todos",max_days_apart:"90"};
  let complete = false;
  const fetcher = vi.fn(async (url: string) => {
    if (url.includes("/instructions")) return Response.json({versions:{helix:"2"},helix:"Reglas Helix"});
    if (url.includes("/export")) return Response.json({saved_paths:[],saved_directory:null,batches:0});
    if (url.includes("/helix/import")) complete = true;
    return Response.json({active:"DISCOVERED",mode:"DISCOVERED",selected_engine:"rules",linking_ready:complete,ready:complete,total:2089,received:complete ? 2089 : 1559,pending:complete ? 0 : 530,link_pending:complete ? 0 : 1559,link_received:complete ? 2089 : 0,comment_total:812,comment_pending:0,taxonomy_fingerprint:"abcdef123456",classified:1559,unassigned:0,multiple:0,coverage:1559/2089,categories:[],taxonomies:{}});
  });
  vi.stubGlobal("fetch",fetcher);
  const {unmount} = render(<SWRConfig value={{provider: () => new Map()}}><HelixClassifier context={context} mode="DISCOVERED" url="" disabled={false} onChange={async () => {}} /></SWRConfig>);
  const user = userEvent.setup();
  const download = await screen.findByRole("button",{name:"Descargar solo categorías de incidencias pendientes"});
  await waitFor(() => expect(download).toBeEnabled());
  await user.click(download);
  await waitFor(() => expect(fetcher).toHaveBeenCalledWith(expect.stringMatching(/\/helix\/export\?.*pop_year=2026&pop_month=07&score_channel=Todos&max_days_apart=90&categories_only=true/),expect.objectContaining({method:"POST"})));
  expect(screen.queryByRole("switch",{name:"Vinculación con LLM"})).not.toBeInTheDocument();
  const input = screen.getByLabelText("Importar ZIP de incidencias clasificadas");
  await waitFor(() => expect(input).toBeEnabled());
  await user.upload(input, new File(["ZIP"], "response.zip", {type:"application/zip"}));
  await waitFor(() => expect(complete).toBe(true));
  unmount();
  render(<SWRConfig value={{provider: () => new Map()}}><ClassificationEngineControl kind="helix" context={context} disabled={false} onChange={async () => {}} /></SWRConfig>);
  await waitFor(() => expect(screen.getByRole("switch",{name:"Vinculación con LLM"})).toBeEnabled());
});
