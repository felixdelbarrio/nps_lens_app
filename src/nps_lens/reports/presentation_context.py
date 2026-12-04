from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any, Optional

import pandas as pd
import plotly.graph_objects as go

from nps_lens.settings import DEFAULT_UI_MIN_N_NPS_GAPS


@dataclass(frozen=True)
class CausalEvidenceRecord:
    incident_id: str
    summary: str
    url: str = ""
    segments: list[dict[str, object]] | None = None


@dataclass(frozen=True)
class DimensionViewModel:
    gap_table_df: pd.DataFrame
    base_nps: float | None
    base_n: int
    gap_figure: Optional[go.Figure]
    topic_table_df: pd.DataFrame
    gap_min_n: int = DEFAULT_UI_MIN_N_NPS_GAPS


@dataclass(frozen=True)
class CausalScenarioViewModel:
    index: int
    row: pd.Series[Any]
    comment_lines: list[str]
    helix_evidence_lines: list[str]
    helix_evidence_records: list[CausalEvidenceRecord]


@dataclass(frozen=True)
class CausalViewModel:
    channel: str
    touchpoint_source: str
    method_label: str
    method_title: str
    method_subtitle: str
    entity_summary_df: pd.DataFrame
    entity_summary_figure: Optional[go.Figure]
    entity_summary_kpis: list[dict[str, str]]
    journey_table_df: pd.DataFrame
    scenarios: list[CausalScenarioViewModel]


@dataclass(frozen=True)
class PresentationContext:
    service_origin: str
    service_origin_n1: str
    service_origin_n2: str
    period_start: date
    period_end: date
    period_label: str
    topic_channel: str
    overview: dict[str, object]
    period_kpis: dict[str, object]
    overview_figure: Optional[go.Figure]
    text_topics_df: pd.DataFrame
    current_label: str
    gap_current_label: str
    gap_baseline_label: str
    baseline_label: str
    dimensions: dict[str, DimensionViewModel]
    causal: CausalViewModel
    survey_label: str = ""
    taxonomy_channel: str = "Todos"
