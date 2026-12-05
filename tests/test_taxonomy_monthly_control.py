"""Month inventory, durable decisions and independent numbered exchanges."""

import io
import json
import zipfile

import pandas as pd
import pytest
from test_helix_period_reuse import AUGUST, MODE, evaluate
from test_helix_period_reuse import period_exchange as _period_exchange

from nps_lens.analytics.nps_helix_link import missing_link_classification
from nps_lens.services import taxonomy_exchange
from nps_lens.services.taxonomy_exchange import TaxonomyExchange
from nps_lens.services.taxonomy_prompts import INSTRUCTIONS_VERSIONS, PROJECT_INSTRUCTIONS

# Register the shared fixture without shadowing an imported name in test signatures.
period_exchange = _period_exchange


def test_exact_month_and_reload_preserve_old_decisions(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    exchange = TaxonomyExchange(handler.taxonomy, handler.downloads)
    assert exchange.monthly_coverage(context, MODE) == {
        "2026-08": {"total": 2, "received": 2, "pending": 0},
        "2026-09": {"total": 1, "received": 0, "pending": 1},
    }
    omitted = frame.loc[0].copy()
    frame.drop(index=0, inplace=True)
    classify(["aug-2", "sep-1"])
    frame.loc[0] = omitted
    frame.loc[3] = {
        **omitted.to_dict(),
        "_business_key": "aug-new",
        "Comment": "Otro comentario de agosto",
    }
    exchange._clear_caches()
    assert exchange.monthly_coverage(context, MODE)["2026-08"] == {
        "total": 3,
        "received": 2,
        "pending": 1,
    }
    result = exchange.export(context, "classifier", classification_month="2026-08")
    with zipfile.ZipFile(result["saved_paths"][0]) as request:
        names = [name for name in request.namelist() if name.startswith("comments/")]
        rows = [row for name in names for row in json.loads(request.read(name))["comments"]]
        assert [row["Comment"] for row in rows] == ["Otro comentario de agosto"]
    with pytest.raises(ValueError):
        exchange.export(context, "classifier", classification_month="2026-13")


def test_incident_inventory_does_not_depend_on_link_eligibility(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    inputs = handler.classification_inputs(context, incidents, MODE)
    assert handler.monthly_coverage(context, inputs)["2026-07"] == {
        "total": 1,
        "received": 0,
        "pending": 1,
    }
    selected = handler.classification_inputs(context, incidents, MODE, "2026-08")
    assert [row["id"] for row in selected["incidents"]] == ["INC-1"]
    # The same ZIP importer receives category-only decisions; no fake link evaluation.
    result = evaluate(handler, context, {**selected, "all_incident_frame": incidents})
    assert result["pending"] == 1
    updated = handler.classification_inputs(context, incidents.assign(Status="Closed"), MODE)
    assert handler.monthly_coverage(context, updated)["2026-08"] == {
        "total": 1,
        "received": 1,
        "pending": 0,
    }
    analytical = handler.inputs(context, incidents, MODE, **AUGUST)
    assert not handler.status(context, analytical)["ready"]
    assert "INC-1" in handler.classifications(context, analytical)[MODE]
    evaluate(handler, context, analytical)
    assert handler.status(context, analytical)["ready"]


def _response(path):
    with zipfile.ZipFile(path) as request:
        manifest = request.read("manifest.json")
        results = {}
        for name in request.namelist():
            if name.startswith("comments/"):
                rows = json.loads(request.read(name))["comments"]
                results[name.replace("comments/", "results/")] = {
                    "classifications": [
                        {"id": row["id"], "primary": "c001", "secondary": []} for row in rows
                    ]
                }
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as response:
        response.writestr("manifest.json", manifest)
        for name, value in results.items():
            response.writestr(name, json.dumps(value))
    return output.getvalue()


def test_unchanged_zip_imports_when_sibling_changed(period_exchange, monkeypatch):
    handler, context, frame, incidents, classify = period_exchange
    exchange = TaxonomyExchange(handler.taxonomy, handler.downloads)
    frame.loc[3] = {
        **frame.loc[2].to_dict(),
        "_business_key": "sep-2",
        "Comment": "Otro tema en septiembre",
    }
    exchange._clear_caches()
    monkeypatch.setattr(taxonomy_exchange, "COMMENT_CLASSIFICATION_BATCH_ROWS", 1)
    paths = exchange.export(context, "classifier", classification_month="2026-09")["saved_paths"]
    assert len(paths) == 2
    responses = [_response(path) for path in paths]
    frame.loc[2, "Comment"] = "Texto sustituido después de exportar"
    exchange._clear_caches()
    exchange.import_response(context, responses[1], "classifier")
    with pytest.raises(ValueError, match="corpus"):
        exchange.import_response(context, responses[0], "classifier")
    assert exchange.monthly_coverage(context, MODE)["2026-09"] == {
        "total": 2,
        "received": 1,
        "pending": 1,
    }


def test_transport_prompts_fit_and_keep_semantic_versions():
    assert all(len(value) <= 5000 for value in PROJECT_INSTRUCTIONS.values())
    assert "cualquier orden" in PROJECT_INSTRUCTIONS["classifier"]
    assert "cualquier orden" in PROJECT_INSTRUCTIONS["helix"]
    assert "category_only=true" in PROJECT_INSTRUCTIONS["helix"]
    assert INSTRUCTIONS_VERSIONS["classifier"] and INSTRUCTIONS_VERSIONS["helix"]


def test_empty_and_undated_incident_inventory(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    empty = handler.classification_inputs(context, pd.DataFrame(), MODE)
    assert handler.monthly_coverage(context, empty) == {}
    incidents.loc[0, "Submit Date"] = pd.NaT
    incidents.loc[1, "Incident Number"] = ""
    inventory = handler.classification_inputs(context, incidents, MODE)
    assert inventory["unidentified"] == 1
    assert handler.monthly_coverage(context, inventory)[""] == {
        "total": 1,
        "received": 0,
        "pending": 1,
    }


def test_linking_preparation_exports_only_missing_categories(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    selected = handler.classification_inputs(context, incidents, MODE, "2026-08")
    evaluate(handler, context, {**selected, "all_incident_frame": incidents})
    analytical = handler.inputs(context, incidents, MODE, **AUGUST)
    status = handler.status(context, analytical)
    assert (status["total"], status["received"], status["link_received"]) == (2, 1, 0)
    assert not status["ready"]
    result = handler.export(context, analytical, categories_only=True)
    assert result["pending"] == 1
    with zipfile.ZipFile(result["saved_paths"][0]) as request:
        manifest = json.loads(request.read("manifest.json"))
        assert manifest["category_only"] is True
        rows = [
            row
            for name in request.namelist()
            if name.startswith("incidents/")
            for row in json.loads(request.read(name))["incidents"]
        ]
        assert [row["id"] for row in rows] == ["INC-2"]
        assert rows[0]["candidates"] == []
    evaluate(handler, context, {**analytical, "category_only": True})
    status = handler.status(context, analytical)
    assert status["received"] == 2
    assert status["link_received"] == 0
    assert not status["ready"]
    evaluate(handler, context, analytical)
    assert handler.status(context, analytical)["ready"]


def test_linking_comment_export_excludes_other_months_and_unpairable_rows(period_exchange):
    handler, context, frame, incidents, classify = period_exchange
    frame.loc[3] = {
        **frame.loc[0].to_dict(),
        "_business_key": "aug-new",
        "Comment": "Nuevo comentario de agosto",
    }
    frame.loc[4] = {
        **frame.loc[0].to_dict(),
        "_business_key": "jul-new",
        "Fecha": pd.Timestamp("2026-07-15"),
        "Comment": "Comentario de julio",
    }
    exchange = TaxonomyExchange(handler.taxonomy, handler.downloads)
    exchange._clear_caches()
    inputs = handler.inputs(context, incidents, MODE, **AUGUST)
    relevant = inputs["link_frame"]
    keys = set(relevant.loc[missing_link_classification(relevant), "_business_key"])
    assert keys == {"aug-new"}
    result = exchange.export(context, "classifier", linking_comment_keys=keys, **AUGUST)
    with zipfile.ZipFile(result["saved_paths"][0]) as request:
        manifest = json.loads(request.read("manifest.json"))
        assert manifest["scope"]["linking_only"] is True
        rows = [
            row
            for name in request.namelist()
            if name.startswith("comments/")
            for row in json.loads(request.read(name))["comments"]
        ]
        assert [row["Comment"] for row in rows] == ["Nuevo comentario de agosto"]
