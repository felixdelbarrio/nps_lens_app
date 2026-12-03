"""The catalog is common; classification and evidence use the selected channel."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import test_helix_period_reuse
import test_taxonomy_exchange
from test_helix_period_reuse import AUGUST, MODE
from test_taxonomy_exchange import (
    TAXONOMY,
    classifier_files,
    classifier_zip,
    exported,
    reviewed_taxonomy,
    zipped,
)

period_exchange = test_helix_period_reuse.period_exchange
exchange_fixture = test_taxonomy_exchange.exchange_fixture


def comments_in(files):
    return [
        row["Comment"]
        for name, part in files.items()
        if name.startswith("comments/")
        for row in part["comments"]
    ]


def test_common_designer_and_incremental_channel_classification(exchange):
    handler, context, frame, _ = exchange
    frame.drop(frame.index[4:], inplace=True)
    frame["Canal"] = ["Web", "Web", "Móvil", "App"]
    designer = exported(handler.export(context, "designer", score_channel="Web")["saved_path"])
    assert comments_in(designer) == frame.Comment.tolist()
    handler.import_response(
        context,
        zipped(
            {
                "manifest.json": designer["manifest.json"],
                "taxonomy.json": reviewed_taxonomy(TAXONOMY, designer),
            }
        ),
        "designer",
    )
    handler.taxonomy.configure(context, {"accept_proposal": True})
    handler.taxonomy.configure(context, {"active": "DISCOVERED"})
    web = exported(handler.export(context, "classifier", score_channel="Web")["saved_paths"])
    assert comments_in(web) == frame.Comment.iloc[:2].tolist()
    handler.import_response(
        context, classifier_zip(classifier_files(web["manifest.json"], web)), "classifier"
    )
    for channel, received, pending in [("Web", 2, 0), ("App", 0, 2), ("Todos", 2, 2)]:
        progress = handler.progress(context, score_channel=channel)
        assert (progress["received"], progress["pending"]) == (received, pending)
    assert (
        handler.progress(context, score_channel="Web")["taxonomy_fingerprint"]
        == handler.progress(context, score_channel="App")["taxonomy_fingerprint"]
    )
    mobile = exported(handler.export(context, "classifier", score_channel="Móvil")["saved_paths"])
    assert comments_in(mobile) == frame.Comment.iloc[2:].tolist()
    handler.import_response(
        context, classifier_zip(classifier_files(mobile["manifest.json"], mobile)), "classifier"
    )
    assert handler.progress(context, score_channel="Todos")["pending"] == 0
    assert handler.taxonomy.state(
        replace(context, taxonomy_channel="App")
    ) == handler.taxonomy.state(context)


def test_helix_category_scope_is_common_but_comment_evidence_is_channel_specific(period_exchange):
    handler, context, frame, incidents, _ = period_exchange
    frame.loc[frame._business_key.eq("aug-2"), "Canal"] = "Móvil"
    web = handler.inputs(context, incidents, MODE, score_channel="Web", **AUGUST)
    mobile = handler.inputs(context, incidents, MODE, score_channel="App", **AUGUST)
    both = handler.inputs(context, incidents, MODE, score_channel="Todos", **AUGUST)
    assert (
        web["classification_scopes"]
        == mobile["classification_scopes"]
        == both["classification_scopes"]
    )
    assert {row["id"] for row in web["comments"]} == {"aug-1"}
    assert {row["id"] for row in mobile["comments"]} == {"aug-2"}
    assert {row["id"] for row in both["comments"]} == {"aug-1", "aug-2"}
    assert web["scopes"] != mobile["scopes"]


def test_inflight_web_classifier_survives_unrelated_mobile_ingestion(exchange):
    handler, context, frame, _ = exchange
    frame.drop(frame.index[4:], inplace=True)
    frame["Canal"] = ["Web", "Web", "App", "App"]
    designer = exported(handler.export(context, "designer")["saved_path"])
    handler.import_response(
        context,
        zipped(
            {
                "manifest.json": designer["manifest.json"],
                "taxonomy.json": reviewed_taxonomy(TAXONOMY, designer),
            }
        ),
        "designer",
    )
    handler.taxonomy.configure(context, {"accept_proposal": True})
    handler.taxonomy.configure(context, {"active": "DISCOVERED"})
    web = exported(handler.export(context, "classifier", score_channel="Web")["saved_paths"])
    new_row = frame.iloc[-1].copy()
    new_row["_business_key"] = "new-mobile"
    new_row["Comment"] = "Nueva respuesta móvil"
    frame.loc[len(frame)] = new_row
    frame.loc[2, "Comment"] = "Cambio en comentario móvil no enviado"
    handler.import_response(
        context, classifier_zip(classifier_files(web["manifest.json"], web)), "classifier"
    )
    assert handler.progress(context, score_channel="Web")["pending"] == 0
    assert handler.progress(context, score_channel="App")["pending"] == 3


def test_concurrent_channel_imports_preserve_both_results(exchange):
    handler, context, frame, _ = exchange
    frame.drop(frame.index[4:], inplace=True)
    frame["Canal"] = ["Web", "Web", "App", "App"]
    designer = exported(handler.export(context, "designer")["saved_path"])
    handler.import_response(
        context,
        zipped(
            {
                "manifest.json": designer["manifest.json"],
                "taxonomy.json": reviewed_taxonomy(TAXONOMY, designer),
            }
        ),
        "designer",
    )
    handler.taxonomy.configure(context, {"accept_proposal": True})
    handler.taxonomy.configure(context, {"active": "DISCOVERED"})
    requests = [
        exported(handler.export(context, "classifier", score_channel=channel)["saved_paths"])
        for channel in ("Web", "App")
    ]
    barrier = Barrier(2, timeout=10)

    def receive(request):
        content = classifier_zip(classifier_files(request["manifest.json"], request))
        barrier.wait()
        return handler.import_response(context, content, "classifier")

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(receive, requests))
    assert all(result["stage"] == "complete" for result in results)
    assert handler.progress(context, score_channel="Todos")["pending"] == 0
