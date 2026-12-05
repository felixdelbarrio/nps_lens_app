"""Regression coverage for shared exchange retention across LLM projects."""

from test_taxonomy_exchange import exchange_fixture as exchange_fixture

from nps_lens.services.taxonomy_exchange import MAX_RETAINED_JOBS
from nps_lens.services.taxonomy_service import context_key


def test_retention_accepts_nested_stage_and_isolates_projects(exchange):
    handler, context, _, _ = exchange
    for stage in ("semantic", "designer", "classifier", "normalizer"):
        for index in range(MAX_RETAINED_JOBS + 1):
            job = {"id": f"{stage}-{index}"}
            if stage == "normalizer":
                job["manifest"] = {"stage": stage}
            else:
                job["stage"] = stage
            handler._save(context, job)
    with handler.repository._connect() as db:
        ids = {
            row[0]
            for row in db.execute(
                "SELECT id FROM taxonomy_exchange WHERE context=?", (context_key(context),)
            )
        }
    assert ids == {
        f"{stage}-{index}"
        for stage in ("semantic", "designer", "classifier", "normalizer")
        for index in range(0 if stage == "classifier" else 1, MAX_RETAINED_JOBS + 1)
    }
    assert handler._load(context, "normalizer-1")["manifest"]["stage"] == "normalizer"
