from __future__ import annotations

import json
from io import BytesIO
from zipfile import ZipFile

import pandas as pd
from test_iteration28_taxonomy_helix import discover
from test_taxonomy_exchange import exchange_fixture as exchange_fixture

from nps_lens.reports.executive_ppt import BusinessPptResult


def classified_dashboard(exchange):
    handler, context, frame, client = exchange
    frame.drop(index=frame.index[6:], inplace=True)
    frame["Fecha"] = pd.to_datetime(["2026-07-01"] * 3 + ["2026-08-01"] * 3)
    frame["NPS"] = [0, 10, 10, 0, 0, 10]
    frame["Canal"] = ["Web", "App", "Web", "Web", "App", "App"]
    discover(handler, context)
    state = handler.taxonomy.state(context)
    state["comment_engine"] = "llm"
    handler.taxonomy.save_state(context, state)
    return client.app.state.dashboard_service, context


def test_llm_gaps_keep_all_score_groups_within_selected_channel(exchange):
    service, context = classified_dashboard(exchange)
    result = service.nps_dashboard(
        context=context,
        pop_year="2026",
        pop_month="08",
        nps_group="Detractores",
        score_channel="Web",
        min_n=1,
    )
    gaps = result["gaps"]
    assert gaps["base_nps"] == 0.0
    assert len(gaps["table"]) == 1
    row = gaps["table"][0]
    assert row["n"] == 1
    assert row["valid_n"] == 1
    assert row["base_n"] == 2
    assert row["base_nps"] == 0.0
    assert row["nps"] == -100.0
    assert row["gap_vs_base"] == -100.0
    history = service._load_nps_df(context).copy()
    static = service._build_comments_snapshot(
        history_df=history, pop_year="2026", pop_month="08", min_n=1
    )
    assert static["gaps"]["Web"]["Palanca"]["table"] == gaps["table"]


def test_publication_all_periods_resolves_latest_month_and_preserves_llm(
    exchange, monkeypatch, tmp_path
):
    service, context = classified_dashboard(exchange)
    monkeypatch.setattr(service, "linking_dashboard", lambda **kwargs: {})
    report = BusinessPptResult(
        "report.pptx", b"ppt", 1, compact_file_name="compact.pptx", compact_content=b"compact"
    )
    monkeypatch.setattr(service, "generate_ppt_report", lambda **kwargs: report)
    monkeypatch.setattr(service, "_persist_artifact", lambda content, name: tmp_path / name)
    artifacts = [
        service.generate_publication(context=context, score_channel="Web", min_n=1, min_n_cross=37)
        for _ in range(2)
    ]
    publications = []
    for artifact in artifacts:
        with ZipFile(BytesIO(artifact.content)) as archive:
            publications.append(json.loads(archive.read("publication.json")))
    first, second = publications
    assert first["scope"]["month"] == "08"
    assert first["scope"]["year"] == "2026"
    assert first["scope"]["key"] != second["scope"]["key"]
    assert first["scope"]["audience_key"] == second["scope"]["audience_key"]
    assert first["scope"]["analysis_channel"] == "Web"
    assert first["filters"]["causal_channel"] == "Web"
    assert first["screens"]["comments"]["controls"]["channels"] == ["Web"]
    gaps = first["screens"]["comments"]["gaps"]["Web"]["Palanca"]
    assert gaps["base_nps"] == 0.0
    assert gaps["table"][0]["value"] == "Atención"
    assert gaps["table"][0]["n"] == 1
    assert gaps["table"][0]["gap_vs_base"] == -100.0
    assert first["filters"]["min_n_cross"] == 37
    assert gaps["comparison_basis"] == "same_topic_previous_month_v1"


def test_static_defaults_reference_existing_channels_and_groups(exchange):
    service, context = classified_dashboard(exchange)
    history = service._load_nps_df(context).copy()
    history["Canal"] = history["Canal"].str.upper()
    history["NPS"] = 10
    controls = service._build_comments_snapshot(
        history_df=history, pop_year="2026", pop_month="08"
    )["controls"]
    assert controls["defaults"]["channel"] == "Todos"
    assert controls["defaults"]["group"] in controls["groups"]


def test_gaps_all_periods_compare_latest_month_to_prior_history(exchange):
    service, context = classified_dashboard(exchange)
    all_periods = service.nps_dashboard(context=context, nps_group="Detractores")["gaps"]
    monthly = service.nps_dashboard(
        context=context, pop_year="2026", pop_month="08", nps_group="Todos"
    )["gaps"]
    assert all_periods == monthly
    assert all_periods["table"][0]["n"] == 3
