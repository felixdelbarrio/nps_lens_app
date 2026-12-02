/* Shared presentation-only column sizing for React and Apps Script.
 * Sizes live in design-system.css, derived from the existing spacing tokens.
 */
const tableColumnKinds = ["metric", "identifier", "date", "category", "text", "narrative", "field", "action"];

function tableColumnName(value) {
  return String(value || "").replace(/([a-z])([A-Z])/g, "$1 $2").normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "").toLowerCase().replace(/_/g, " ").trim();
}

export function tableColumnKind(label, samples = [], key = label) {
  const names = [tableColumnName(label), tableColumnName(key)];
  const matches = pattern => names.some(name => pattern.test(name));
  if (matches(/^(?:id|identificador|incident number|record id|incident id|comment id|nps id|id de la incidencia|numero de incidencia|upload id)$/)) return "identifier";
  if (matches(/(?:^|\b)(?:fecha|date|timestamp|primer acceso|ultimo acceso|ultimo uso|generad[ao]|publicad[ao]|imported at|generated at|last seen at|first seen at|created at|updated at)(?:\b|$)/)) return "date";
  if (matches(/^(?:acciones|actions)$/)) return "action";
  if (matches(/^(?:nps topic|topico\b.*|palanca\b.*|subpalanca\b.*|journey\b.*|categoria\b.*|origen|destino|grupo|geografia|owner support company)$/)) return "category";
  if (matches(/(?:^|\b)(?:summary|descripcion|description|narrativa|narrative|resolucion|resolution|ejemplos?|examples?|evidencia|evidence|comment|comentario)(?:\b|$)/)
      && !matches(/^(?:comentarios|comments|evidence pairs|evidencias|incidencias|respuestas)\b/)) return "narrative";
  // Numeric strings are common in existing public snapshots. Never coerce data.
  const values = samples.filter(value => value != null && !/^(?:|—|-|n\/d|n\/a)$/i.test(String(value).trim()));
  const numeric = value => typeof value === "number" && Number.isFinite(value)
    || typeof value === "string" && /^[+−-]?(?:\d[\d.,\u00a0 ]*\d|\d)(?:\s*%|\s*pp|\s*ms)?$/i.test(value.trim());
  if (values.length && values.every(numeric)) return "metric";
  if (matches(/^(?:nps(?:\s*\[.*\])?|score|confianza semantica|peso en la muestra|%.*|brecha\b.*|total opiniones\b.*|opiniones detractoras\b.*|comentarios\b.*|comments\b.*|incidencias\b.*|filas|registros|volumen|dias|sesiones\b.*|eventos\b.*|vistas|solicitados|aceptados|insertados|actualizados|duplicados)$/)
      && !values.length) return "metric";
  if (matches(/^(?:usuario|administrador|email|correo(?: electronico)?|fichero|filename|file name)$/)) return "category";
  return "text";
}

export function recordTableKinds(columns, rows, labels = {}) {
  const sample = rows.slice(0, 32);
  return columns.map(key => tableColumnKind(labels[key] || key, sample.map(row => row[key]), key));
}

export function tableLayout(kinds) {
  const valid = kinds.map(kind => tableColumnKinds.includes(kind) ? kind : "text");
  // Only one kind is elastic, so every elastic column has the same minimum.
  const flexible = ["narrative", "field", "category", "text"].find(kind => valid.includes(kind));
  const minWidth = valid.length ? `calc(${tableColumnKinds.filter(kind => valid.includes(kind))
    .map(kind => `${valid.filter(value => value === kind).length} * var(--table-col-${kind})`).join(" + ")})` : "0px";
  return { minWidth, columns: valid.map(kind => ({ kind, flexible: kind === flexible })) };
}
