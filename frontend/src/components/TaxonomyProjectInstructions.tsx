import { useState } from "react";
import useSWR from "swr";

import { taxonomyRequest, taxonomyUrl, type TaxonomyContext, type TaxonomyProjectInstructions as Instructions } from "../api";

import { PROJECT_NAMES } from "../utils/taxonomy";

export function TaxonomyProjectInstructions({ role, context, label }: { role: keyof typeof PROJECT_NAMES; context: TaxonomyContext; label?: string }) {
  const { data, error, mutate } = useSWR(
    taxonomyUrl("/discovery/instructions", context),
    () => taxonomyRequest<Instructions>("/discovery/instructions", context),
    { revalidateOnFocus: false, revalidateOnReconnect: false }
  );
  const [expanded, setExpanded] = useState(false);
  const [message, setMessage] = useState("");
  const title = label || PROJECT_NAMES[role];

  const template = data?.[role];
  const version = data?.versions?.[role];
  const available = typeof template === "string" && !!template.trim() && typeof version === "string" && !!version.trim();

  async function copy() {
    if (!available) return;
    try {
      if (!navigator.clipboard?.writeText) throw new Error("Clipboard unavailable");
      await navigator.clipboard.writeText(template);
      setMessage("Instrucciones copiadas. Pégalas en las instrucciones del proyecto.");
    } catch {
      setExpanded(true);
      setMessage("No se pudo acceder al portapapeles. Selecciona el texto y cópialo manualmente.");
    }
  }

  return <div className="taxonomy-project-instructions">
    <button type="button" className="button secondary" disabled={!available || !!error} onClick={() => void copy()}>
      {`Copiar instrucciones de ${title}`}
    </button>
    {error || (data && !available) ? <p role="alert">No se pudieron cargar las instrucciones. <button type="button" onClick={() => void mutate()}>Reintentar</button></p> : null}
    {available && !error ? <details className="taxonomy-details" open={expanded} onToggle={event => setExpanded(event.currentTarget.open)}>
      <summary>{`Ver instrucciones de ${title}`}</summary>
      <p className="field-hint">Versión {version} · El batch utiliza estas mismas reglas.</p>
      <textarea aria-label={`Instrucciones de ${title}`} readOnly rows={12} value={template} onFocus={event => event.currentTarget.select()} />
    </details> : null}
    {message ? <p role="status">{message}</p> : null}
  </div>;
}
