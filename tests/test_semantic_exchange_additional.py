"""Additional semantic exchange regression tests."""

from pathlib import Path

import pytest
from test_taxonomy_exchange import exchange_fixture as exchange_fixture
from test_taxonomy_exchange import semantic_response, zipped


def test_semantic_empty_corpus_rejected(exchange):
    handler, ctx, frame, _ = exchange
    frame["Palanca"], frame["Subpalanca"] = "Atencion", "Resolucion"
    frame["Comment"] = "  "
    with pytest.raises(ValueError, match="comentarios con texto"):
        handler.export(ctx, "semantic", semantic_mode="SOURCE")


def test_designer_exports_do_not_evict_semantic_job(exchange):
    handler, ctx, frame, _ = exchange
    frame["Palanca"], frame["Subpalanca"] = "Atencion", "Resolucion"
    response = semantic_response(handler, ctx)
    for _ in range(4):
        handler.export(ctx, "designer")
    assert handler.import_response(ctx, zipped(response), "semantic")["imported"]


def test_semantic_failed_registration_removes_zip(exchange, monkeypatch):
    handler, ctx, frame, _ = exchange
    frame["Palanca"], frame["Subpalanca"] = "Atencion", "Resolucion"
    paths = []
    original_write = handler._write

    def write(job):
        result = original_write(job)
        paths.append(Path(result["saved_path"]))
        return result

    def fail(*args):
        raise OSError("registration failed")

    monkeypatch.setattr(handler, "_write", write)
    monkeypatch.setattr(handler, "_save", fail)
    with pytest.raises(OSError, match="registration failed"):
        handler.export(ctx, "semantic", semantic_mode="SOURCE")
    assert paths and not paths[0].exists()
