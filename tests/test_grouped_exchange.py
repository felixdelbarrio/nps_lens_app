import io
import json
import zipfile

import pytest

from nps_lens.services import taxonomy_exchange as exchange


def zipped(entries):
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, value in entries.items():
            archive.writestr(name, value if isinstance(value, bytes) else json.dumps(value))
    return output.getvalue()


def response(stage, batch, job="job", result_batch=None):
    manifest = {
        "schema_version": {
            "helix": exchange.HELIX_SCHEMA,
            "classifier": exchange.CLASSIFIER_SCHEMA,
        }[stage],
        "stage": stage,
        "instructions_version": "1",
        "job_id": job,
        "batches": [{"id": batch, "count": 1}],
    }
    return zipped({"manifest.json": manifest, f"results/{result_batch or batch}.json": {}})


@pytest.mark.parametrize("stage", ["helix", "classifier"])
def test_grouped_response(stage):
    first = response(stage, "000001")
    second = response(stage, "000002")
    manifest, files = exchange.read_response(
        zipped(
            {
                "2.zip": second,
                "__MACOSX/._2.zip": b"metadata",
                "1.zip": first,
            }
        ),
        stage,
    )
    assert {b["id"] for b in manifest["batches"]} == {"000001", "000002"}
    assert set(files) == {"results/000001.json", "results/000002.json"}
    assert exchange.read_response(first, stage)[0]["batches"] == [{"id": "000001", "count": 1}]


@pytest.mark.parametrize(
    "kind", ["duplicate", "foreign", "swapped", "traversal", "nested", "extra"]
)
def test_reject_invalid_group(kind):
    first = response("helix", "000001")
    entries = {"1.zip": first}
    entries.update(
        {
            "duplicate": {"2.zip": first},
            "foreign": {"2.zip": response("helix", "000002", job="other")},
            "swapped": {"2.zip": response("helix", "000002", result_batch="000003")},
            "traversal": {"../2.zip": first},
            "nested": {"2.zip": zipped({"3.zip": first})},
            "extra": {"unexpected.txt": b"bad"},
        }[kind]
    )
    with pytest.raises(ValueError):
        exchange.read_response(zipped(entries), "helix")


def test_grouped_cumulative_limit(monkeypatch):
    first = response("helix", "000001")
    second = response("helix", "000002")
    monkeypatch.setattr(exchange, "MAX_MEMBERS", 5)
    with pytest.raises(ValueError):
        exchange.read_response(zipped({"1.zip": first, "2.zip": second}), "helix")
