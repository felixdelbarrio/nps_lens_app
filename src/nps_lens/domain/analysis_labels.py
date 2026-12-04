"""Population and metric labels shared by analytical presentation surfaces."""

import math

import pandas as pd

TOPIC_METRIC_BASIS = (
    "Por tópico; opiniones de todos los grupos NPS: detractores, pasivos y promotores. "
    "Score medio: media de puntuaciones de 0 a 10."
)
TOPIC_METRIC_CAPTION = (
    "Por tópico · Todos los grupos NPS · Score medio (0–10) · % detractores del tópico. "
)
SIGNALS_TITLE = "Señales por tópico · todos los grupos NPS"
GAP_METRIC_BASIS = (
    "Brecha = NPS del tópico del mes seleccionado − NPS del mismo tópico del mes anterior, "
    "en puntos. Positivo: mejora; negativo: deterioro; cero: sin variación. "
    "Incluye comentarios accionables de todos los grupos NPS del canal seleccionado. "
    "Se compara solo si ambos meses alcanzan el mínimo de respuestas válidas del mismo tópico. "
    "Si falta la base anterior o el volumen mínimo, no se calcula. "
    "Es una señal descriptiva para priorizar la investigación, no una prueba de "
    "significación estadística."
)


def problem_scope_labels(group: str, limit: int = 10) -> dict[str, str]:
    population = "todos los grupos NPS" if group == "Todos" else group.lower()
    return {
        "title": f"Top {limit} {'problemas' if group == 'Detractores' else 'tópicos observados'} · {population}",
        "subtitle": (
            "Agrupación: tópico > problema. Recuento del periodo y canal seleccionados. "
            f"Se muestran hasta {limit} problemas; los restantes no aparecen en este ranking."
        ),
        "count_label": f"Comentarios · {population}",
    }


def gap_metric_label(base_label: str) -> str:
    return f"Brecha NPS vs mismo tópico [{base_label}] (puntos)"


def gap_empty_state(rows: pd.DataFrame, min_n: int) -> str:
    """Explain absence of a comparable bar, without confusing it with loading."""
    if rows.empty:
        return "No hay comentarios accionables con tópico en el mes y canal seleccionados."
    statuses = rows["comparison_status"]
    if statuses.eq("comparable").any():
        return ""
    if statuses.eq("missing_baseline").all():
        return "No hay tópicos comparables: no existen respuestas válidas del mismo tópico en el mes anterior."
    return (
        f"No hay tópicos comparables: se necesitan al menos {min_n} respuestas válidas "
        "del mismo tópico en cada mes. Consulta los volúmenes y el estado de comparación en la tabla."
    )


def negative_gap_headline(rows: pd.DataFrame) -> str:
    if rows.empty or not rows["gap_vs_base"].lt(0).any():
        return "Sin brechas NPS negativas comparables frente al mes anterior"
    worst = rows.loc[rows["gap_vs_base"].idxmin()]
    ties = sum(
        math.isclose(float(value), float(worst["gap_vs_base"]), abs_tol=1e-9)
        for value in rows["gap_vs_base"]
    )
    if ties > 1:
        return f"{ties} tópicos comparten la mayor brecha NPS negativa frente al mismo tópico del mes anterior"
    return f"{worst['value']} presenta la mayor brecha NPS negativa frente al mismo tópico del mes anterior"
