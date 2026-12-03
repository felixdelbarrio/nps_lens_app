from __future__ import annotations

import hashlib
import json
from typing import Any

from nps_lens.domain.causal_methods import get_causal_method_spec
from nps_lens.domain.survey_scope import publication_channel, survey_label, survey_type


def build_publication_scope(
    *,
    owner_support_company: str,
    year: str,
    month: str,
    causal_method: str,
    edition_id: str,
    survey_kind: str = "canal",
    taxonomy_channel: str = "Todos",
) -> dict[str, Any]:
    """Return the immutable identity shared by local export, WebApp and newsletter."""

    values = {
        "owner_support_company": str(owner_support_company).strip(),
        "year": str(year).strip(),
        "month": str(month).strip(),
        "causal_method": str(causal_method).strip(),
        "edition_id": str(edition_id).strip(),
        "survey_type": survey_type(survey_kind),
        "taxonomy_channel": publication_channel(
            survey_kind, str(taxonomy_channel).strip() or "Todos"
        ),
    }
    missing = [
        key
        for key in ("owner_support_company", "year", "month", "causal_method", "edition_id")
        if not values[key]
    ]
    if missing or values["year"] == "Todos" or values["month"] == "Todos":
        raise ValueError(
            "Selecciona Owner Support Company, año, mes y método causal antes de preparar la edición web."
        )
    canonical = json.dumps(
        values,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    scope_key = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]
    audience_canonical = json.dumps(
        {"owner_support_company": values["owner_support_company"]},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    audience_key = hashlib.sha256(audience_canonical.encode("utf-8")).hexdigest()[:20]
    method = get_causal_method_spec(values["causal_method"])
    return {
        **values,
        "key": scope_key,
        "audience_key": audience_key,
        "causal_method_label": method.label,
        "label": " · ".join(
            [
                values["owner_support_company"],
                survey_label(values["survey_type"]),
                values["taxonomy_channel"],
                values["year"],
                values["month"],
                method.label,
            ]
        ),
    }
