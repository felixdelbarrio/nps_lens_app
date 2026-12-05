"""Persisted monthly LLM evidence survives unrelated classifier artifact revisions."""

import io
import json
import zipfile

import pandas as pd
import pytest

from nps_lens.analytics.linking_policy import LINK_TOP_K_PER_INCIDENT
from nps_lens.domain.models import UploadContext
from nps_lens.repositories.sqlite_repository import SqliteNpsRepository
from nps_lens.services.classification_protocol import HELIX_SCHEMA, digest
from nps_lens.services.helix_exchange import HelixExchange
from nps_lens.services.taxonomy_exchange import TaxonomyExchange
from nps_lens.services.taxonomy_prompts import (
    COMMENT_CLASSIFIER_INSTRUCTIONS_VERSION,
    HELIX_INSTRUCTIONS_VERSION,
)
from nps_lens.services.taxonomy_service import TaxonomyService

AUGUST = {"pop_year": "2026", "pop_month": "08", "max_days_apart": 90}
SEPTEMBER = {**AUGUST, "pop_month": "09"}
MODE = "DISCOVERED"
CATALOG = {
    "taxonomy": [
        {
            "lever": "Atencion",
            "sublevers": [{"name": "Transferencia", "criterion": "Transferencias retenidas."}],
        }
    ]
}
ASSIGNMENT = {
    "primary_classification": {"lever": "Atencion", "sublever": "Transferencia"},
    "secondary_classifications": [],
}


@pytest.fixture
def period_exchange(tmp_path, monkeypatch):
    repository = SqliteNpsRepository(tmp_path / "nps.sqlite3")
    taxonomy = TaxonomyService(repository, tmp_path / "equivalences.json")
    context = UploadContext("Bank")
    frame = pd.DataFrame(
        {
            "_business_key": ["aug-1", "aug-2", "sep-1"],
            "Fecha": pd.to_datetime(["2026-08-10", "2026-08-20", "2026-09-10"]),
            "NPS": [2, 2, 2],
            "Canal": ["Web"] * 3,
            "Palanca": [""] * 3,
            "Subpalanca": [""] * 3,
            "Comment": [
                "Transferencia retenida sin comprobante",
                "Transferencia retenida en el portal",
                "Transferencia retenida en septiembre",
            ],
        }
    )
    incidents = pd.DataFrame(
        {
            "Incident Number": ["INC-1", "INC-2", "INC-3"],
            "Detailed Description": ["Transferencia retenida sin comprobante"] * 3,
            "Submit Date": pd.to_datetime(["2026-08-01", "2026-07-20", "2026-09-01"]),
            "BBVA_SourceServiceN2": ["Web"] * 3,
        }
    )
    monkeypatch.setattr(taxonomy, "source", lambda context: frame.copy())
    taxonomy.save_state(
        context,
        {"active": MODE, "policy": "ACTIVE_ONLY", "artifacts": {}, "discovered_taxonomy": CATALOG},
    )
    comments = TaxonomyExchange(taxonomy, tmp_path)

    def classify(keys):
        with repository._connect() as db:
            comments._persist_assignments(
                db,
                context,
                frame,
                {
                    "mode": MODE,
                    "taxonomy": CATALOG,
                    "manual_revision": "",
                    "instructions_version": COMMENT_CLASSIFIER_INSTRUCTIONS_VERSION,
                },
                {key: ASSIGNMENT for key in keys},
            )
        comments._clear_caches()

    classify(["aug-1", "aug-2"])
    return HelixExchange(taxonomy, tmp_path), context, frame, incidents, classify


def v1_inputs(inputs):
    """Use exactly the pre-fix scope contract to simulate existing SQLite data."""
    legacy_scope = digest(
        [
            inputs["classification_scopes"][MODE],
            inputs["frame"].attrs["classification_signature"],
            "llm",
            "contextual-retrieval/1",
            inputs["analysis_horizon"]["max_days_apart"],
            LINK_TOP_K_PER_INCIDENT,
            HELIX_SCHEMA,
            HELIX_INSTRUCTIONS_VERSION,
            inputs["comments"],
        ]
    )
    return {
        **inputs,
        "scopes": {MODE: legacy_scope},
        "period_classification": None,
        "effective_scopes": {},
    }


def evaluate(handler, context, inputs):
    """Exercise the real numbered ZIP exchange, including an explicit no-match decision."""
    result = handler.export(context, inputs)
    for path in result["saved_paths"]:
        with zipfile.ZipFile(path) as request:
            manifest = json.loads(request.read("manifest.json"))
            catalog = json.loads(request.read("taxonomies.json"))[MODE]
            category = next(iter(catalog))
            responses = {}
            for name in request.namelist():
                if not name.startswith("incidents/"):
                    continue
                decisions = []
                for incident in json.loads(request.read(name))["incidents"]:
                    links = []
                    if incident["id"] == "INC-1" and incident["candidates"]:
                        candidate = incident["candidates"][0]
                        links = [
                            {
                                "nps_id": candidate["id"],
                                "confidence": 0.9,
                                "same_task": True,
                                "same_symptom": True,
                                "incident_quote": incident["description"],
                                "comment_quote": candidate["Comment"],
                            }
                        ]
                    decisions.append(
                        {
                            "id": incident["id"],
                            **incident.get(
                                "classification", {"primary": category, "secondary": []}
                            ),
                            "links": links,
                        }
                    )
                responses[name.replace("incidents/", "results/")] = {"classifications": decisions}
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as response:
            response.writestr("manifest.json", json.dumps(manifest))
            for name, decisions in responses.items():
                response.writestr(name, json.dumps(decisions))
        handler.import_response(context, inputs, output.getvalue())
    return result


@pytest.mark.parametrize("legacy", [False, True])
def test_august_evaluations_survive_september_classification_and_restart(period_exchange, legacy):
    handler, context, frame, incidents, classify = period_exchange
    initial = handler.inputs(context, incidents, MODE, **AUGUST)
    assert {row["id"] for row in initial["incidents"]} == {"INC-1", "INC-2"}
    persisted = v1_inputs(initial) if legacy else initial
    assert evaluate(handler, context, persisted)["pending"] == 2
    assert handler.status(context, initial)["ready"]
    initial_links = handler.current(context, initial)[MODE]
    assert initial_links["INC-1"]["links"] and initial_links["INC-2"]["links"] == []
    september = handler.inputs(context, incidents, MODE, **SEPTEMBER)
    assert not handler.status(context, september)["ready"]

    # The artifact for the whole historical corpus changes, but August's inputs do not.
    classify(frame["_business_key"].tolist())
    restarted = HelixExchange(
        TaxonomyService(handler.repository, handler.taxonomy.equivalences_path), handler.downloads
    )
    restarted.taxonomy.source = handler.taxonomy.source
    latest = restarted.inputs(context, incidents, MODE, **AUGUST)
    assert (
        latest["frame"].attrs["classification_signature"]
        != initial["frame"].attrs["classification_signature"]
    )
    assert latest["scopes"] == initial["scopes"]
    assert restarted.current(context, latest)[MODE] == initial_links
    status = restarted.status(context, latest)
    assert status["received"] == status["link_received"] == 2
    assert status["pending"] == status["link_pending"] == 0
    assert status["ready"]
    assert restarted.export(context, latest)["saved_paths"] == []
    links = restarted.links(context, latest, latest["frame"], latest["incident_frame"])
    assert set(links.incident_id) == {"INC-1"}
    with handler.repository._connect() as db:
        # Legacy decisions are promoted once, preserving the original historical rows.
        assert db.execute("SELECT COUNT(*) FROM helix_incident_links").fetchone()[0] == (
            4 if legacy else 2
        )


@pytest.mark.parametrize("change", ["text", "date", "window", "taxonomy"])
def test_legacy_recovery_rejects_changed_period_inputs(period_exchange, change):
    handler, context, frame, incidents, classify = period_exchange
    initial = handler.inputs(context, incidents, MODE, **AUGUST)
    evaluate(handler, context, v1_inputs(initial))
    classify(frame["_business_key"].tolist())
    scope = AUGUST.copy()
    if change == "text":
        frame.loc[0, "Comment"] = "Una narrativa diferente"
    elif change == "date":
        frame.loc[0, "Fecha"] = pd.Timestamp("2026-08-12")
    elif change == "window":
        scope["max_days_apart"] = 60
    else:
        state = handler.taxonomy.state(context)
        state["discovered_taxonomy"]["taxonomy"][0]["sublevers"][0]["criterion"] = "Otro criterio."
        handler.taxonomy.save_state(context, state)
        handler.taxonomy.clear_source_cache()
    updated = handler.inputs(context, incidents, MODE, **scope)
    assert handler.status(context, updated)["link_received"] == 0
    assert not handler.status(context, updated)["ready"]


def test_only_new_incident_is_pending_in_a_previously_evaluated_period(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    initial = handler.inputs(context, incidents, MODE, **AUGUST)
    evaluate(handler, context, v1_inputs(initial))
    classify(frame["_business_key"].tolist())
    incidents.loc[2, "Submit Date"] = pd.Timestamp("2026-08-02")
    updated = handler.inputs(context, incidents, MODE, **AUGUST)
    status = handler.status(context, updated)
    assert (status["received"], status["link_received"], status["pending"]) == (2, 2, 1)
    assert status["pending_by_month"] == [{"month": "2026-08", "classification": 1, "linking": 0}]
    assert evaluate(handler, context, updated)["pending"] == 1
    assert handler.status(context, updated)["ready"]
    assert handler.status(context, updated)["link_received"] == 3


def test_legacy_recovery_does_not_restore_incident_with_changed_date(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    initial = handler.inputs(context, incidents, MODE, **AUGUST)
    evaluate(handler, context, v1_inputs(initial))
    classify(frame["_business_key"].tolist())
    incidents.loc[0, "Submit Date"] = pd.Timestamp("2026-08-02")
    updated = handler.inputs(context, incidents, MODE, **AUGUST)
    status = handler.status(context, updated)
    assert (status["received"], status["link_received"], status["link_pending"]) == (2, 1, 1)
    assert set(handler.current(context, updated)[MODE]) == {"INC-2"}


def test_link_export_requires_existing_categories(period_exchange):
    handler, context, _, incidents, _ = period_exchange
    inputs = handler.inputs(context, incidents, MODE, **AUGUST)
    with pytest.raises(ValueError, match="Completa la clasificación"):
        handler.export(context, inputs, links_only=True)
    inventory = handler.classification_inputs(context, incidents, MODE)
    inventory["all_incident_frame"] = incidents
    evaluate(handler, context, inventory)
    assert handler.status(context, inventory)["received"] == 3
    assert handler.status(context, inputs)["link_received"] == 0
    result = handler.export(context, inputs, links_only=True)
    assert result["pending"] == 2
    for path in result["saved_paths"]:
        with zipfile.ZipFile(path) as request:
            for name in request.namelist():
                if name.startswith("incidents/"):
                    assert all(
                        "classification" in row
                        for row in json.loads(request.read(name))["incidents"]
                    )
