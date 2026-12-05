"""Regression tests for semantic criteria exchange."""

import pytest
from test_taxonomy_exchange import exchange_fixture as exchange_fixture
from test_taxonomy_exchange import semantic_response, zipped


def test_stale_semantic_response_cannot_replace_newer_criteria(exchange):
    handler, ctx, frame, _ = exchange
    frame["Palanca"], frame["Subpalanca"] = "Atencion", "Resolucion"
    first = semantic_response(handler, ctx)
    second = semantic_response(handler, ctx)
    second["criteria.json"]["criteria"]["c001"] = "Una frontera alternativa de uso."
    handler.import_response(ctx, zipped(second), "semantic")
    before = handler.taxonomy.state(ctx)
    with pytest.raises(ValueError, match="han cambiado"):
        handler.import_response(ctx, zipped(first), "semantic")
    assert handler.taxonomy.state(ctx) == before
    handler.import_response(ctx, zipped(second), "semantic")
    assert handler.taxonomy.state(ctx) == before


def test_failed_semantic_export_does_not_save_job(exchange, monkeypatch):
    handler, ctx, frame, _ = exchange
    frame["Palanca"], frame["Subpalanca"] = "Atencion", "Resolucion"

    def fail(job):
        raise OSError("disk full")

    def unexpected_save(*args):
        pytest.fail("Failed export must not save a job")

    monkeypatch.setattr(handler, "_write", fail)
    monkeypatch.setattr(handler, "_save", unexpected_save)
    with pytest.raises(OSError, match="disk full"):
        handler.export(ctx, "semantic", semantic_mode="SOURCE")
