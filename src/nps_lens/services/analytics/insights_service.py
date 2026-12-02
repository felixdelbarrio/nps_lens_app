from __future__ import annotations


def daily_nps_explanation(
    period_kpis: dict[str, object] | None,
) -> list[str]:
    """Explain aggregate and boundary NPS from the canonical period KPI payload."""
    if not period_kpis:
        return []
    fallback = [
        "NPS = % promotores menos % detractores. La serie se acumula desde el día 1 de cada mes y se reinicia al cambiar de mes."
    ]
    display = period_kpis.get("display", {})
    temporal = period_kpis.get("temporal", {})
    if not isinstance(display, dict) or not isinstance(temporal, dict):
        return fallback
    if display.get("classic_nps") in (None, "n/d", "—"):
        return fallback
    base_display = temporal.get("base_display", {})
    actual_display = temporal.get("display", {})
    if not isinstance(base_display, dict) or not isinstance(actual_display, dict):
        return fallback
    period_label = str(period_kpis.get("label") or "el periodo")
    start_label = str(temporal.get("base_label") or "primer día con respuestas")
    end_label = str(temporal.get("actual_label") or "último día con respuestas")
    return [
        f"El NPS mensual de {period_label} es "
        f"**{display.get('classic_nps', 'n/d')}**.",
        f"En el primer día con respuestas ({start_label}) el NPS acumulado del mes es "
        f"**{base_display.get('classic_nps', 'n/d')}**; en el último "
        f"({end_label}) es **{actual_display.get('classic_nps', 'n/d')}**.",
        "El peso detractor acumulado del mes pasa de "
        f"**{base_display.get('detractor_rate', 'n/d')}** a "
        f"**{actual_display.get('detractor_rate', 'n/d')}**.",
        fallback[0],
    ]
