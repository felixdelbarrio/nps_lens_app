import { loadingMarkup, type LoadingMode } from "../design/loading.js";

type Props = { label?: string; mode?: LoadingMode; panel?: boolean };

/** News Radar markup, rendered from the same source as the WebApp. */
export function LoadingState({ label = "Cargando contenido…", mode = "replace", panel = true }: Props) {
  return <section className={panel ? "panel" : undefined} aria-busy="true" data-loading={mode}
    dangerouslySetInnerHTML={{ __html: loadingMarkup(mode, label) }} />;
}
