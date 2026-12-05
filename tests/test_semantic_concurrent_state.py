"""Semantic state writes must not overwrite concurrent taxonomy changes."""

import pytest
from test_taxonomy_exchange import exchange_fixture as exchange_fixture
from test_taxonomy_exchange import semantic_response, zipped


def test_semantic_import_rejects_concurrent_state_change(exchange, monkeypatch):
    handler, context, frame, _ = exchange
    frame["Palanca"], frame["Subpalanca"] = "Atencion", "Resolucion"
    response = semantic_response(handler, context)
    original_save = handler._save_semantic_state

    def concurrent_save(ctx, state, expected_payload):
        concurrent = handler.taxonomy.state(ctx)
        concurrent["concurrent_marker"] = True
        handler.taxonomy.save_state(ctx, concurrent)
        original_save(ctx, state, expected_payload)

    monkeypatch.setattr(handler, "_save_semantic_state", concurrent_save)
    with pytest.raises(ValueError, match="han cambiado"):
        handler.import_response(context, zipped(response), "semantic")
    handler.taxonomy.clear_artifact_caches()
    assert handler.taxonomy.state(context)["concurrent_marker"] is True
    assert handler.taxonomy.semantic_status(context, "SOURCE")["received"] == 0
