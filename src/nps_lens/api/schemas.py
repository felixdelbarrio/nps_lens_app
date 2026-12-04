from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field

from nps_lens.analytics.linking_policy import LINK_MAX_DAYS_APART, LINK_MIN_SIMILARITY
from nps_lens.settings import DEFAULT_UI_MIN_N_NPS_GAPS


class IssueResponse(BaseModel):
    level: str
    message: str
    column: Optional[str] = None
    code: str = ""
    details: dict[str, Any] = Field(default_factory=dict)


class UploadResponse(BaseModel):
    upload_id: str
    filename: str
    file_hash: str
    uploaded_at: str
    parser_version: str
    status: str
    service_origin: str
    survey_type: str = "canal"
    survey_channel: str = ""
    load_channel: str = ""
    channel_inferred: bool = False
    sheet_name: str = ""
    service_origin_n1: str
    service_origin_n2: str
    total_rows: int
    normalized_rows: int
    inserted_rows: int
    updated_rows: int
    duplicate_in_file_rows: int
    duplicate_historical_rows: int
    extra_columns: list[str] = Field(default_factory=list)
    missing_optional_columns: list[str] = Field(default_factory=list)
    issues: list[IssueResponse] = Field(default_factory=list)


class SummaryResponse(BaseModel):
    total_records: int
    date_range: dict[str, Optional[str]]
    classic_nps: Optional[float] = None
    promoter_rate: Optional[float] = None
    detractor_rate: Optional[float] = None
    uploads: int
    duplicates_prevented: int
    top_drivers: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    latest_uploads: list[dict[str, Any]] = Field(default_factory=list)


class CausalMethodOption(BaseModel):
    value: str
    label: str
    summary: str
    flow: str


class ContextOptionsResponse(BaseModel):
    default_service_origin: str
    default_service_origin_n1: str
    default_service_origin_n2: str = ""
    service_origins: list[str]
    service_origin_n1_map: dict[str, list[str]]
    service_origin_n2_map: dict[str, dict[str, list[str]]] = Field(default_factory=dict)
    service_origin_n2_options: list[str] = Field(default_factory=list)
    available_years: list[str] = Field(default_factory=list)
    available_months_by_year: dict[str, list[str]] = Field(default_factory=dict)
    causal_default_year: str = "Todos"
    causal_default_month: str = "Todos"
    nps_groups: list[str] = Field(default_factory=list)
    score_channels: list[str] = Field(default_factory=list)
    causal_method_options: list[CausalMethodOption] = Field(default_factory=list)
    preferences: dict[str, Any] = Field(default_factory=dict)
    nps_dataset: dict[str, Any] = Field(default_factory=dict)
    unassigned_nps_rows: int = 0
    helix_dataset: dict[str, Any] = Field(default_factory=dict)
    access: dict[str, Any] = Field(default_factory=dict)


class PreferencesResponse(BaseModel):
    service_origin: str
    service_origin_n1: str
    service_origin_n2: str = ""
    pop_year: str = "Todos"
    pop_month: str = "Todos"
    nps_group_choice: str = "Todos"
    score_channel: str = "Todos"
    theme_mode: str = "light"
    downloads_path: str = ""
    helix_base_url: str = ""
    report_dimension_analysis: str = "palanca"
    touchpoint_source: str = "executive_journeys"
    min_similarity: float = LINK_MIN_SIMILARITY
    max_days_apart: int = LINK_MAX_DAYS_APART
    min_n_nps_gaps: int = DEFAULT_UI_MIN_N_NPS_GAPS
    min_n_cross_comparisons: int = 30


class PreferencesUpdateRequest(PreferencesResponse):
    pass


class ServiceOriginHierarchyRequest(BaseModel):
    service_origins: list[str] = Field(default_factory=list)
    service_origin_n1_map: dict[str, list[str]] = Field(default_factory=dict)
    service_origin_n2_map: dict[str, dict[str, list[str]]] = Field(default_factory=dict)


class EquivalenceGroupRequest(BaseModel):
    canonical: str
    aliases: list[str] = Field(default_factory=list)


class EquivalenceRegistryRequest(BaseModel):
    schema_version: str = "3.0"
    dimensions: dict[str, list[EquivalenceGroupRequest]] = Field(default_factory=dict)


class ColumnAliasFieldRequest(BaseModel):
    canonical: str
    required: bool
    aliases: list[str] = Field(default_factory=list)


class ColumnAliasRegistryRequest(BaseModel):
    schema_version: str = "2.0"
    service_origin: str = ""
    service_origin_n1: str = ""
    fields: list[ColumnAliasFieldRequest] = Field(default_factory=list)


class HelixUploadResponse(BaseModel):
    upload_id: str
    filename: str
    uploaded_at: str
    status: str
    row_count: int
    column_count: int
    sheet_name: str = ""
    issues: list[IssueResponse] = Field(default_factory=list)
    dataset: dict[str, Any] = Field(default_factory=dict)


class DatasetTableResponse(BaseModel):
    dataset_kind: str
    total_rows: int
    offset: int
    limit: int
    columns: list[str] = Field(default_factory=list)
    rows: list[dict[str, Any]] = Field(default_factory=list)
    has_more: bool = False


class DashboardResponse(BaseModel):
    context_label: str = ""
    metric_basis: str = ""
    context_pills: list[str] = Field(default_factory=list)
    kpis: dict[str, Any] = Field(default_factory=dict)
    scope: dict[str, Any] = Field(default_factory=dict)
    overview: dict[str, Any] = Field(default_factory=dict)
    cohorts: dict[str, Any] = Field(default_factory=dict)
    gaps: dict[str, Any] = Field(default_factory=dict)
    controls: dict[str, Any] = Field(default_factory=dict)
    empty_state: str = ""


class LinkingResponse(BaseModel):
    diagnostics: dict[str, Any] = Field(default_factory=dict)
    available: bool = False
    context_pills: list[str] = Field(default_factory=list)
    focus_group: str = ""
    focus_label: str = ""
    empty_state: str = ""
    causal_method: dict[str, Any] = Field(default_factory=dict)
    navigation: list[dict[str, Any]] = Field(default_factory=list)
    kpis: dict[str, Any] = Field(default_factory=dict)
    situation: dict[str, Any] = Field(default_factory=dict)
    entity_summary: dict[str, Any] = Field(default_factory=dict)
    scenarios: dict[str, Any] = Field(default_factory=dict)


class TaxonomySettingsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    active: Optional[str] = None
    accept_proposal: bool = False
    discard_proposal: bool = False
    policy: Optional[str] = None


class TaxonomyDiscoverySettingsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    normalizer_url: Optional[str] = None
    semantic_url: Optional[str] = None
    designer_url: Optional[str] = None
    classifier_url: Optional[str] = None
    helix_classifier_url: Optional[str] = None
