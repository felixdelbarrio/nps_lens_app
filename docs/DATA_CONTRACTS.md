# Contratos de datos (Fuentes) y modelo canónico

## Identidad canónica de dimensiones

La ingesta conserva los valores originales de Canal, Palanca, Subpalanca y Comment.
Las equivalencias se aplican automáticamente al resolver las lentes Original y Manual, por dominio y dimensión
(`nps.*` o `helix.*`), mediante alias explícitos. Las variantes por acento, mayúsculas o
separadores se sugieren para revisión; no se agrupan automáticamente. Cambiar una
equivalencia no modifica el histórico original ni la identidad de los registros.

La clasificación NPS se calcula exclusivamente desde la nota y no admite equivalencias.
Véase [Taxonomy Engine](TAXONOMY_ENGINE.md) para modos, caché y snapshots.

Los esquemas NPS admitidos incluyen las cabeceras actuales de Senda:
`gf_cust_survey_response_date`, `gf_cust_survey_opinion_id`, `user_type`, `nps_response`,
`comment_response`, `toma_desicion`, `gf_operating_system_name` y
`gf_survey_acc_user_device_desc`.

Este documento define:
- columnas mínimas por Fuente
- normalización
- validación
- modelo canónico (entidades) para análisis multi‑fuente

---

## 1) Fuente: NPS (Excel)

### Columnas mínimas esperadas
- `Fecha` (o equivalente; se normaliza a `Fecha`)
- `ID` (si existe; recomendable)
- `NPS` (nota entera de 0 a 10; las filas con notas inválidas se descartan con diagnóstico)
- `Comment` (texto)
- `Canal`
- Opcionales: `Palanca`, `Subpalanca` (su ausencia no impide importar)
- Opcionales: `Segmento`, `UsuarioDecisión`, etc.

### Clasificación automática
`NPS Group` es un campo calculado: ≤6 → `DETRACTOR`, 7–8 → `PASIVO` (neutro), ≥9 → `PROMOTOR`. Las etiquetas manuales del Excel no participan en la clasificación ni en los cálculos. La regla fija se muestra en Configuración → Reglas de ingesta y no admite equivalencias.

La lectura del histórico recalcula el grupo desde `NPS`. Las nuevas publicaciones mantienen el campo `NPS Group` y sus valores en el Snapshot que consume la WebApp; no requieren cambios en ella. Los snapshots ya publicados son inmutables: para reflejar la corrección se genera una nueva publicación local.

### Normalización
- `Fecha` → datetime naive
- `Comment` y categorías fuente conservados sin normalización destructiva
- texto preparado para análisis en columnas internas independientes
- columnas de control internas:
  - `_text_norm`
  - `_service_origin_n2_key`

### Semántica de negocio
- `Score` = valor 0-10 individual o media 0-10.
- `NPS` = `% promotores - % detractores`.
- `NPS` como columna de ingesta = puntuación individual; en UI = indicador agregado. No se renombra destructivamente la columna `NPS` para mantener compatibilidad de ingesta y tests.
- El filtro `Canal` se calcula desde `Canal`; por defecto usa `Web` si existe y `Todos` si no.

### Taxonomía temporal oficial
- `historical_previous`: mes natural inmediatamente anterior al mes activo, incluso si no tiene datos; no muestra deltas.
- `current_period`: mes seleccionado, hasta la última fecha disponible. Si el filtro es abierto (`Todos`), el último mes compatible con los filtros. Los deltas comparan con el mes natural anterior; sin muestra previa, `null`.
- `cumulative_to_current`: alcance histórico hasta el corte activo, con volumen, score medio y recuentos de grupos. `classic_nps` es `null`: no se publica NPS histórico acumulado.
- `internal_period_evolution`: primer día observado y cierre acumulado del mes, exclusivamente para narrativa diaria; no genera deltas.
- `period_aggregates`: NPS independiente por mes natural; meses sin muestra mantienen `null`. El gráfico diario de NPS y peso detractor acumula numeradores y denominadores desde el día 1 y reinicia al cambiar de mes; la distribución y volumen diarios conservan sus snapshots.
- `metric_basis: calendar_month_v1` identifica la semántica mensual en `screens.dashboard`. El esquema de publicación 5.1 mantiene las claves internas `classic_nps`/`NPS` por compatibilidad. La WebApp no recalcula indicadores. Las ediciones antiguas deben regenerarse e importarse para ver las nuevas métricas.
- Brechas NPS compara el NPS de cada tópico del mes activo con el NPS del mismo tópico del mes natural inmediatamente anterior. Incluye comentarios accionables de todos los grupos NPS del canal seleccionado. Solo publica la brecha cuando ambos meses tienen al menos el mínimo configurado de respuestas válidas del tópico (`min_n_nps_gaps`, entero positivo, por defecto 20); si no existe base o el volumen es insuficiente, la brecha es nula. El umbral es operativo y descriptivo, no una prueba de significación estadística. Se configura una sola vez en Administración → Configuración de negocio → Ajustes avanzados; lo aplican dashboard, informes y publicación. El orden común es delta ascendente (deterioro primero, mejora después), seguido de tópicos no comparables. Los empates se ordenan por volumen descendente y nombre. Las preferencias explícitamente guardadas se conservan; una edición publicada mantiene el mínimo con el que se generó.

El NPS se calcula como `100 * (promotores - detractores) / respuestas válidas`, con promotores `9-10`, pasivos `7-8` y detractores `0-6`. El NPS mensual no es una media de NPS diarios. Los conteos de grupos se calculan en el backend sobre la misma población válida.

---

## 2) Fuente: Incidencias Helix (Excel)

### Columnas típicas (varían por export)
Soportadas (mapeadas a canónico):
- `Owner Support Company` (compañía/geografía obligatoria)
- `BBVA_SourceServiceCompany` (o `Servicio Origen - BU/UG`, conservado como dato de servicio)
- `BBVA_SourceServiceN1` (o `Servicio Origen - Servicio N1`)
- `BBVA_SourceServiceN2` (o `Servicio Origen - Servicio N2`)
- `incident_id` / `ID incidencia` (si existe)
- `Incident Number` / `ID de la Incidencia` / `id`
- `Record ID` / `workItemId` / `InstanceId`
- `Descripción` / `summary` / `Description`
- timestamps:
  - `Fecha` canónica (se intenta derivar de `Submit Date`, `Last Modified Date`, `bbva_startdatetime`, etc.)
  - epochs ms/us/ns/s detectados por magnitud

### Reglas de filtrado por contexto
- Filtrar la ingesta exclusivamente por `Owner Support Company`, único contexto obligatorio.
- N1 y N2 se conservan como atributos fuente de Helix y nunca particionan el histórico.
- Configuración puede asignar valores N1/N2 a un Canal para la causalidad. La asignación es opcional; sin ella, la causalidad usa todos los comentarios y canales de la compañía.
- El Canal NPS procede del fichero y se resuelve mediante las equivalencias configuradas.

### Enlaces Helix
- La URL visible de una incidencia se resuelve por `Record ID`, no por el número `INC...`.
- Se priorizan URLs explícitas válidas en columnas URL/link/href.
- Si no hay URL explícita, se construye `helix_base_url + Record ID`.
- Si no hay `Record ID`, no se inventa `helix_base_url + Incident Number`.

---

## 3) Fuente: Reviews (CSV/Store) — opcional
- `Store`, `Fecha`, `Rating`, `Texto`, `Versión App`, `Geo`
- Normalización similar (fecha/texto)

---

## 4) Modelo canónico (entidades)

```mermaid
classDiagram
  class NpsResponse {
    +date: datetime
    +score: float
    +group: str
    +comment: str
    +lever: str
    +sublever: str
    +channel: str
    +geo: str
    +segment: str?
  }
  class Incident {
    +incident_id: str
    +date: datetime
    +severity: str?
    +system: str?
    +category: str?
    +summary: str
    +channel: str?
    +geo: str?
  }
  class Review {
    +store: str
    +date: datetime
    +rating: float
    +text: str
    +app_version: str?
    +geo: str?
  }
  class EvidenceLink {
    +left_id: str
    +right_id: str
    +score: float
    +explanation: str
  }

  NpsResponse --> EvidenceLink
  Incident --> EvidenceLink
```

---

## 5) Validación (principios)
- Si faltan columnas mínimas: **ERROR** y no se persiste.
- Si hay degradación recuperable: **WARN** (se persiste pero se informa).
- Los issues se devuelven siempre al caller (UI/Batch) para trazabilidad.

### Causalidad — contrato de publicación 4.0 (Iteración 20)

- Evidencias publica seis columnas en el orden de presentación y el enlace auxiliar de `Incident ID`. `NPS Topic` filtra exclusivamente esa tabla, con `Todos` por defecto.
- Journeys rotos publica seis columnas de detalle. `entity_summary.topic_figures` contiene los gráficos calculados localmente por tópico ancla, incluido el ranking de cada tópico antes de limitarlo a diez journeys. Las variantes reutilizan el tema de `entity_summary.figure`; el filtro no modifica los KPIs.
- `scenarios.cards[].identity_rows` define los tres datos de la ficha; la duración se entrega formateada con dos decimales.
- `incident_records[].summary_segments` contiene fragmentos de texto y un booleano `bold`. Se deriva localmente de las características TF-IDF de palabra y carácter que aportan a los enlaces aceptados, reutilizando las matrices dispersas. Se unen los términos de los enlaces de cada incidencia dentro de cada escenario. Los renderizadores escapan el texto y no calculan similitudes ni interpretan HTML.
- Se eliminan las diferencias de nota y tasa foco entre incidencia alta/baja, sus cálculos y el KPI asociado, también en los informes.

La WebApp actualizada requiere publicaciones 4.0: reiniciar el backend local, generar una nueva edición e importar el ZIP para reflejar estos cambios. No se convierten ni reescriben las publicaciones anteriores.

### Contrato WebApp 5.1

La edición ZIP de publicación contiene `publication.json`, los dos PPTX y la newsletter. El JSON admite únicamente `screens.dashboard`, `screens.comments` y `screens.linking`, sin `screens.data`, `snapshots.data` ni metadatos de filas de las bases locales. Las ediciones 5.0 publicadas se proyectan al leerlas, pero no se admiten nuevas importaciones 5.0. El registro `edition_file_id` conserva su nombre: en 5.1 referencia el shell web; en 5.0 puede apuntar al antiguo fichero de datos. No cambian los endpoints locales de datos ni los contratos de métricas NPS.
