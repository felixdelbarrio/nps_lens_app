"""Versioned, bounded ZIP exchange with strict JSON payloads for the GPT projects."""

from __future__ import annotations

import io
import json
import re
import stat
import tempfile
import uuid
import zipfile
import zlib
from contextlib import suppress
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Iterable, TypeVar

from pydantic import BaseModel, ValidationError

from nps_lens.analytics.signal_quality import audit_classifications
from nps_lens.analytics.taxonomy import signature
from nps_lens.domain.models import UploadContext
from nps_lens.domain.survey_scope import filter_channels
from nps_lens.platform.downloads import persist_download
from nps_lens.services.analysis_horizon import (
    calendar_months,
    classification_month,
    classification_month_horizon,
    monthly_coverage,
    required_comments,
)
from nps_lens.services.classification_protocol import (
    CLASSIFICATION_BATCH_BYTES,
    CLASSIFICATION_TARGET_BYTES,
    CLASSIFIER_SCHEMA,
    COMMENT_CLASSIFICATION_BATCH_ROWS,
    HELIX_SCHEMA,
    CompactCommentResponse,
    canonical_comment_key,
    category_catalog,
    comment_classification_fingerprint,
    digest,
    encode,
    taxonomy_fingerprint,
)
from nps_lens.services.taxonomy_discovery import (
    SemanticCriteriaResponse,
    TaxonomyDesignResponse,
    TaxonomyValidator,
)
from nps_lens.services.taxonomy_prompts import (
    COMMENT_CLASSIFIER_INSTRUCTIONS_VERSION,
    FALLBACK_LEVER,
    FALLBACK_SUBLEVERS,
    INSTRUCTIONS_VERSIONS,
    PROJECT_INSTRUCTIONS,
)
from nps_lens.services.taxonomy_service import TaxonomyService, context_key

MAX_ZIP_BYTES = 32 * 1024 * 1024
MAX_EXPANDED_BYTES = 128 * 1024 * 1024
MAX_MEMBER_BYTES = 2 * 1024 * 1024
MAX_MEMBERS = 4096
BATCH_ROWS = 200
BATCH_BYTES = 80_000
MAX_RETAINED_JOBS = 3


def bounded_batches(
    items: Iterable[dict[str, Any]],
    field: str,
    *,
    max_rows: int,
    target_bytes: int = CLASSIFICATION_TARGET_BYTES,
    max_candidates: int | None = None,
) -> dict[str, list[dict[str, Any]]]:
    batches: dict[str, list[dict[str, Any]]] = {}
    rows: list[dict[str, Any]] = []
    overhead = len(encode({field: []}))
    size = overhead
    candidates = 0
    for row in items:
        pairs = len(row.get("candidates", [])) if max_candidates is not None else 0
        if max_candidates is not None and pairs > max_candidates:
            raise ValueError("Una incidencia supera el presupuesto de candidatos.")
        cost = len(encode(row))
        if overhead + cost > CLASSIFICATION_BATCH_BYTES:
            raise ValueError(
                f"Un elemento supera {CLASSIFICATION_BATCH_BYTES:,} bytes; no se truncará."
            )
        if rows and (
            len(rows) >= max_rows
            or size + 1 + cost > target_bytes
            or (max_candidates is not None and candidates + pairs > max_candidates)
        ):
            batches[f"{len(batches) + 1:06d}"] = rows
            rows, size = [], overhead
            candidates = 0
        size += cost + bool(rows)
        candidates += pairs
        rows.append(row)
    if rows:
        batches[f"{len(batches) + 1:06d}"] = rows
    return batches


def strict_json(raw: bytes) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError("JSON con claves duplicadas.")
            result[key] = value
        return result

    def invalid(value: str) -> None:
        raise ValueError("Constante JSON no válida.")

    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=invalid)
    except (UnicodeError, RecursionError) as exc:
        raise ValueError("JSON UTF-8 inválido.") from exc


Model = TypeVar("Model", bound=BaseModel)


def validate_payload(model: type[Model], payload: Any, filename: str) -> Model:
    try:
        return model.model_validate(payload)
    except ValidationError as exc:
        error = exc.errors(include_input=False, include_url=False)[0]
        location = ".".join(map(str, error["loc"]))[:120]
        raise ValueError(
            f"{filename}: formato inválido en {location}. "
            "Revisa las instrucciones del proyecto y vuelve a generar este lote. No se importó nada."
        ) from exc


_DESIGNER_QUOTE_MIN_SIMILARITY = 0.92
_DESIGNER_QUOTE_MIN_MARGIN = 0.05


def _ground_designer_quote(
    quote: str,
    comments: list[str],
    normalized_comments: list[str] | None = None,
) -> str:
    """Resolve a designer review quote to one source comment without accepting free paraphrase."""
    normalized_quote = canonical_comment_key(quote)
    if not normalized_quote:
        raise ValueError("La revisión contiene una cita vacía.")

    for text in comments:
        if quote in text:
            return quote
    if normalized_comments is None:
        normalized_comments = [canonical_comment_key(text) for text in comments]
    for text, normalized_text in zip(comments, normalized_comments, strict=True):
        if normalized_quote == normalized_text or (
            len(normalized_quote.split()) >= 5 and normalized_quote in normalized_text
        ):
            return text

    # LLMs occasionally make a tiny grammatical rewrite while intending to copy a
    # source quote. Repair only a long, uniquely-near duplicate and persist the
    # exact source text so downstream evidence remains grounded in the corpus.
    if len(normalized_quote) < 30 or len(normalized_quote.split()) < 5:
        raise ValueError(f"La revisión contiene evidencia ajena al corpus: {quote[:120]!r}.")

    matches: list[tuple[float, str]] = []
    quote_words = set(re.findall(r"\w+", normalized_quote, flags=re.UNICODE))
    for text, normalized_text in zip(comments, normalized_comments, strict=True):
        text_words = set(re.findall(r"\w+", normalized_text, flags=re.UNICODE))
        if quote_words and len(quote_words & text_words) / len(quote_words) < 0.7:
            continue
        score = SequenceMatcher(None, normalized_quote, normalized_text).ratio()
        if score >= _DESIGNER_QUOTE_MIN_SIMILARITY:
            matches.append((score, text))

    matches.sort(key=lambda item: item[0], reverse=True)
    if matches and (
        len(matches) == 1 or matches[0][0] - matches[1][0] >= _DESIGNER_QUOTE_MIN_MARGIN
    ):
        return matches[0][1]
    raise ValueError(f"La revisión contiene evidencia ajena al corpus: {quote[:120]!r}.")


def _ground_designer_quotes(quotes: list[str], comments: list[str]) -> list[str]:
    return [_ground_designer_quote(quote, comments) for quote in quotes]


_CLASSIFIER_FIELDS = frozenset({"id", "primary", "secondary"})
_CLASSIFIER_IGNORABLE_ANNOTATIONS = frozenset({"evidence", "reason", "rationale"})


def normalize_classifier_payload(payload: Any) -> Any:
    """Drop only known non-semantic LLM annotations at the exchange boundary.

    The persisted contract remains exactly ``id/primary/secondary`` and every unknown
    extra field is still rejected by the strict Pydantic model. This makes imports
    resilient to explanatory prose that some LLMs add despite the ZIP instructions,
    without silently accepting schema drift.
    """
    if not isinstance(payload, dict):
        return payload
    rows = payload.get("classifications")
    if not isinstance(rows, list):
        return payload

    normalized: list[Any] = []
    changed = False
    for row in rows:
        if not isinstance(row, dict):
            normalized.append(row)
            continue
        extras = set(row) - _CLASSIFIER_FIELDS
        if extras and extras <= _CLASSIFIER_IGNORABLE_ANNOTATIONS:
            normalized.append(
                {key: value for key, value in row.items() if key in _CLASSIFIER_FIELDS}
            )
            changed = True
        else:
            normalized.append(row)
    if not changed:
        return payload
    return {**payload, "classifications": normalized}


def normalize_reserve_secondaries(
    response: CompactCommentResponse, catalog: dict[str, dict[str, str]]
) -> CompactCommentResponse:
    """Remove fallback categories when an LLM emits them as secondary topics.

    Fallbacks describe the absence of a classifiable secondary topic, so persisting one
    as an additional topic would violate the domain invariant.  We repair only this
    deterministic contradiction; unknown categories, duplicate topics and every other
    semantic/schema error remain strict and are rejected by ``expand``.
    """
    fallback_ids = {key for key, category in catalog.items() if category["lever"] == FALLBACK_LEVER}
    if not fallback_ids:
        return response

    changed = False
    classifications = []
    for row in response.classifications:
        ids = [row.primary, *row.secondary]
        if len(ids) != len(set(ids)) or any(key not in catalog for key in ids):
            raise ValueError(
                "ID de categoría desconocido en la taxonomía o temas secundarios inválidos."
            )
        secondary = [key for key in row.secondary if key not in fallback_ids]
        if secondary != row.secondary:
            row = row.model_copy(update={"secondary": secondary})
            changed = True
        classifications.append(row)
    if not changed:
        return response
    return response.model_copy(update={"classifications": classifications})


def read_zip(content: bytes) -> dict[str, Any]:
    if len(content) > MAX_ZIP_BYTES:
        raise ValueError("ZIP demasiado grande (máximo 32 MiB).")
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            members = archive.infolist()
            names = [item.filename for item in members]
            if not members or len(members) > MAX_MEMBERS or len(names) != len(set(names)):
                raise ValueError("ZIP vacío, con demasiados ficheros o nombres duplicados.")
            if sum(item.file_size for item in members) > MAX_EXPANDED_BYTES:
                raise ValueError("ZIP expandido demasiado grande (máximo 128 MiB).")
            result = {}
            for item in members:
                name = item.filename
                if (
                    item.is_dir()
                    or name.startswith("/")
                    or "\\" in name
                    or any(part in ("", ".", "..") for part in name.split("/"))
                    or stat.S_ISLNK(item.external_attr >> 16)
                    or item.flag_bits & 1
                    or item.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
                    or item.file_size > MAX_MEMBER_BYTES
                    or not name.endswith(".json")
                ):
                    raise ValueError("El ZIP contiene una entrada no permitida.")
                with archive.open(item) as handle:
                    raw = handle.read(MAX_MEMBER_BYTES + 1)
                if len(raw) > MAX_MEMBER_BYTES:
                    raise ValueError("Fichero JSON demasiado grande.")
                result[name] = strict_json(raw)
            return result
    except (zipfile.BadZipFile, RuntimeError, EOFError, NotImplementedError, zlib.error) as exc:
        raise ValueError("ZIP corrupto o no compatible.") from exc


def _read_numbered_responses(content: bytes, stage: str) -> dict[str, Any]:
    """Merge sibling responses before the existing job validation and persistence."""
    if len(content) > MAX_ZIP_BYTES:
        raise ValueError("ZIP demasiado grande (máximo 32 MiB).")
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            members = archive.infolist()
            names = [item.filename for item in members]
            if not any(name.endswith(".zip") for name in names):
                return read_zip(content)
            if (
                not members
                or len(members) > MAX_MEMBERS
                or len(names) != len(set(names))
                or sum(item.file_size for item in members) > MAX_EXPANDED_BYTES
            ):
                raise ValueError("ZIP agrupado fuera de límites o con duplicados.")
            merged: dict[str, Any] = {}
            batches: list[Any] = []
            batch_ids: set[str] = set()
            expanded = sum(item.file_size for item in members)
            member_count = len(members)
            for item in members:
                name = item.filename
                if (
                    name.startswith("/")
                    or "\\" in name
                    or any(part in ("", ".", "..") for part in name.split("/"))
                    or stat.S_ISLNK(item.external_attr >> 16)
                    or item.flag_bits & 1
                    or item.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
                ):
                    raise ValueError("El ZIP contiene una entrada no permitida.")
                if re.fullmatch(r"__MACOSX/\._[^/]+\.zip", name):
                    if item.file_size > MAX_MEMBER_BYTES:
                        raise ValueError("Metadatos ZIP fuera de límites.")
                    continue
                if not re.fullmatch(r"[^/:]+\.zip", name) or item.file_size > MAX_ZIP_BYTES:
                    raise ValueError("El ZIP agrupado solo admite ZIP de respuesta.")
                with archive.open(item) as handle:
                    raw = handle.read(MAX_ZIP_BYTES + 1)
                if len(raw) > MAX_ZIP_BYTES:
                    raise ValueError("ZIP de respuesta demasiado grande.")
                with zipfile.ZipFile(io.BytesIO(raw)) as child:
                    entries = child.infolist()
                    expanded += sum(entry.file_size for entry in entries)
                    member_count += len(entries)
                if expanded > MAX_EXPANDED_BYTES or member_count > MAX_MEMBERS:
                    raise ValueError("ZIP agrupado fuera de límites.")
                manifest, files = _validate_response_files(read_zip(raw), stage)
                current = manifest.pop("batches", None)
                if not isinstance(current, list) or not current:
                    raise ValueError("Manifiesto sin lotes.")
                if "manifest.json" in merged and merged["manifest.json"] != manifest:
                    raise ValueError("Los manifiestos no pertenecen al mismo intercambio.")
                merged["manifest.json"] = manifest
                ids: set[str] = set()
                for batch in current:
                    key = batch.get("id") if isinstance(batch, dict) else None
                    if not isinstance(key, str) or key in ids or key in batch_ids:
                        raise ValueError("Lote duplicado o inválido.")
                    ids.add(key)
                if set(files) != {f"results/{key}.json" for key in ids}:
                    raise ValueError("Los resultados no coinciden con los lotes del manifiesto.")
                batch_ids.update(ids)
                batches.extend(current)
                merged.update(files)
            if "manifest.json" not in merged:
                raise ValueError("ZIP agrupado sin respuestas.")
            merged["manifest.json"]["batches"] = batches
            return merged
    except (zipfile.BadZipFile, RuntimeError, EOFError, NotImplementedError, zlib.error) as exc:
        raise ValueError("ZIP corrupto o no compatible.") from exc


def read_response(content: bytes, stage: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Bounded ZIP contracts; each project validates its own JSON payload."""
    if stage not in ("designer", "classifier", "helix", "normalizer", "semantic"):
        raise ValueError("Proyecto desconocido.")
    files = (
        _read_numbered_responses(content, stage)
        if stage in ("classifier", "helix")
        else read_zip(content)
    )
    return _validate_response_files(files, stage)


def _validate_response_files(
    files: dict[str, Any], stage: str
) -> tuple[dict[str, Any], dict[str, Any]]:
    manifest = files.pop("manifest.json", None)
    schema = {
        "classifier": CLASSIFIER_SCHEMA,
        "helix": HELIX_SCHEMA,
        "normalizer": "nps-lens-normalization/2",
        "semantic": "nps-lens-semantics/1",
    }.get(stage, "nps-lens-taxonomy/4")
    if (
        not isinstance(manifest, dict)
        or manifest.get("schema_version") != schema
        or manifest.get("stage") != stage
        or not isinstance(manifest.get("instructions_version"), str)
        or not manifest["instructions_version"]
        or not isinstance(manifest.get("job_id"), str)
        or not manifest["job_id"]
    ):
        raise ValueError(
            f"manifest.json incompatible con el proyecto seleccionado; se requiere {schema}. Exporta un nuevo ZIP."
        )
    response_files = {
        "designer": "taxonomy.json",
        "normalizer": "equivalences.json",
        "semantic": "criteria.json",
    }
    valid = (
        set(files) == {response_files[stage]}
        if stage in response_files
        else bool(files) and all(re.fullmatch(r"results/[0-9]{6}\.json", name) for name in files)
    )
    if not valid:
        expected = response_files.get(stage, "results/NNNNNN.json")
        raise ValueError(
            f"El ZIP de respuesta debe contener únicamente manifest.json y {expected}."
        )
    return manifest, files


def validate_manifest(manifest: dict[str, Any], expected: dict[str, Any]) -> set[str]:
    """A response belongs to the exact batches advertised by its input ZIP."""
    batches = manifest.get("batches")
    known = {row["id"]: row for row in expected["batches"]}
    if not isinstance(batches, list) or not batches or manifest != {**expected, "batches": batches}:
        raise ValueError("El manifiesto no coincide con la exportación.")
    ids: set[str] = set()
    for batch in batches:
        key = batch.get("id") if isinstance(batch, dict) else None
        if not isinstance(key, str) or key in ids or known.get(key) != batch:
            raise ValueError("El manifiesto contiene un lote desconocido, alterado o repetido.")
        ids.add(key)
    return ids


def write_classification_zips(
    downloads: Path,
    label: str,
    manifest: dict[str, Any],
    batches: dict[str, list[dict[str, Any]]],
    shared: dict[str, Any],
    field: str,
) -> dict[str, Any]:
    """Publish numbered ZIPs atomically, reusing compressed shared evidence."""
    instructions = PROJECT_INSTRUCTIONS[manifest["stage"]].encode()
    expanded = len(instructions)
    if len(shared) + 3 > MAX_MEMBERS:
        raise ValueError("Demasiados ficheros para un intercambio ZIP.")
    base = io.BytesIO()
    with zipfile.ZipFile(base, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("INSTRUCCIONES.txt", instructions)
        for name, payload in shared.items():
            raw = encode(payload)
            expanded += len(raw)
            if len(raw) > MAX_MEMBER_BYTES or expanded > MAX_EXPANDED_BYTES:
                raise ValueError(
                    "El corpus supera los límites del intercambio ZIP; reduce el dataset."
                )
            archive.writestr(name, raw)
    base_content = base.getvalue()
    if len(base_content) > MAX_ZIP_BYTES:
        raise ValueError("El ZIP de entrada supera 32 MiB.")
    directory = downloads / f"{label}-{datetime.now():%Y%m%d-%H%M%S}-{manifest['job_id']}"
    downloads.mkdir(parents=True, exist_ok=True)
    paths = []
    with tempfile.TemporaryDirectory(prefix=".nps-lens-", dir=downloads) as temporary:
        for index, batch in enumerate(manifest["batches"], 1):
            key = batch["id"]
            parts = {
                "manifest.json": encode({**manifest, "batches": [batch]}),
                f"{field}/{key}.json": encode({field: batches[key]}),
            }
            if (
                any(len(raw) > MAX_MEMBER_BYTES for raw in parts.values())
                or expanded + sum(map(len, parts.values())) > MAX_EXPANDED_BYTES
            ):
                raise ValueError(
                    "El corpus supera los límites del intercambio ZIP; reduce el dataset."
                )
            output = io.BytesIO(base_content)
            with zipfile.ZipFile(output, "a", zipfile.ZIP_DEFLATED) as archive:
                for name, raw in parts.items():
                    archive.writestr(name, raw)
            content = output.getvalue()
            if len(content) > MAX_ZIP_BYTES:
                raise ValueError("El ZIP de entrada supera 32 MiB.")
            name = f"{index}_{len(batches)}_{label}.zip"
            persist_download(content, name, Path(temporary))
            paths.append(str(directory / name))
        Path(temporary).rename(directory)
    return {"saved_paths": paths, "saved_directory": str(directory), "batches": len(paths)}


class TaxonomyExchange:
    def __init__(self, taxonomy: TaxonomyService, downloads: Path):
        self.taxonomy = taxonomy
        self.repository = taxonomy.repository
        self.downloads = downloads
        with self.repository._connect() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS taxonomy_exchange (id TEXT PRIMARY KEY, context TEXT NOT NULL, payload TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS taxonomy_exchange_batches (job TEXT NOT NULL, batch TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(job, batch))"
            )

    def _frame(self, context: UploadContext) -> Any:
        if self.taxonomy.state(context).get("restored"):
            raise ValueError("Snapshot inmutable: vuelve al dataset local.")
        return (
            self.taxonomy.resolver.resolve(
                self.taxonomy.source(context), "SOURCE", self.taxonomy.registry(context)
            )
            .sort_values("_business_key")
            .reset_index(drop=True)
        )

    def _corpus(self, context: UploadContext, frame: Any, legacy_context: str | None = None) -> str:
        return digest(
            [
                legacy_context or context_key(context),
                list(
                    zip(
                        frame["_business_key"].astype(str),
                        frame["Comment"].astype("string").fillna(""),
                        strict=False,
                    )
                ),
            ]
        )

    def _save(self, context: UploadContext, job: dict[str, Any]) -> None:
        stage = job.get("stage") or job.get("manifest", {}).get("stage")
        if stage not in ("designer", "classifier", "semantic", "normalizer"):
            raise ValueError("Etapa de intercambio desconocida.")
        with self.repository._connect() as db:
            db.execute(
                "INSERT OR REPLACE INTO taxonomy_exchange VALUES (?, ?, ?)",
                (job["id"], context_key(context), encode(job).decode()),
            )
            stale = [
                row[0]
                for row in db.execute(
                    "SELECT id FROM taxonomy_exchange WHERE context=? "
                    "AND COALESCE(json_extract(payload, '$.stage'), "
                    "json_extract(payload, '$.manifest.stage')) = ? "
                    "AND ? != 'classifier' "
                    "ORDER BY rowid DESC LIMIT -1 OFFSET ?",
                    (context_key(context), stage, stage, MAX_RETAINED_JOBS),
                ).fetchall()
            ]
            if stale:
                placeholders = ",".join("?" for _ in stale)
                db.execute(
                    f"DELETE FROM taxonomy_exchange_batches WHERE job IN ({placeholders})",
                    stale,
                )
                db.execute(
                    f"DELETE FROM taxonomy_exchange WHERE id IN ({placeholders})",
                    stale,
                )

    def _load(
        self, context: UploadContext, job_id: str, *, legacy_classifier: bool = False
    ) -> dict[str, Any]:
        with self.repository._connect() as db:
            row = db.execute(
                "SELECT payload FROM taxonomy_exchange WHERE id=? AND context=?",
                (job_id, context_key(context)),
            ).fetchone()
            if row is None and legacy_classifier:
                prefix = context_key(context) + ":channel:"
                row = db.execute(
                    "SELECT payload,context FROM taxonomy_exchange WHERE id=? AND context>=? AND context<? AND json_extract(payload,'$.stage') IN ('classifier','complete')",
                    (job_id, prefix, context_key(context) + ":channel;"),
                ).fetchone()
                if row is not None:
                    job = dict(strict_json(row[0].encode()))
                    job["legacy_channel_context"] = row[1]
                    return job
        if row is None:
            raise ValueError("El ZIP no corresponde a un intercambio de este dataset.")
        return dict(strict_json(row[0].encode()))

    def _manifest(self, job: dict[str, Any], stage: str) -> dict[str, Any]:
        return {
            **(
                {"scope": job["scope"], "analysis_horizon": job["analysis_horizon"]}
                if stage == "classifier"
                else {}
            ),
            "schema_version": {
                "classifier": CLASSIFIER_SCHEMA,
                "semantic": "nps-lens-semantics/1",
            }.get(stage, "nps-lens-taxonomy/4"),
            "job_id": job["id"],
            "instructions_version": job["instructions_version"],
            "stage": stage,
            "corpus_sha256": job["corpus"],
            "taxonomy_mode": job["mode"],
            "manual_revision": job["manual_revision"],
            "taxonomy_fingerprint": (
                taxonomy_fingerprint(job["taxonomy"])
                if stage in ("classifier", "semantic")
                else None
            ),
            "taxonomy_sha256": (
                digest({"categories": category_catalog(job["taxonomy"])})
                if stage in ("classifier", "semantic")
                else None
            ),
            "batches": [
                {"id": key, "count": len(rows), "sha256": digest({"comments": rows})}
                for key, rows in job["batches"].items()
            ],
        }

    def assignments(
        self,
        context: UploadContext,
        frame: Any,
        mode: str,
        artifact: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        catalog = (
            artifact.get("taxonomy")
            if artifact is not None
            else self.taxonomy.catalog(context, mode)
        )
        if not catalog:
            return {}
        fingerprint = taxonomy_fingerprint(catalog)
        artifact = artifact or self.taxonomy.classification_artifact(
            context, mode, fingerprint=fingerprint
        )
        if artifact.get("taxonomy_fingerprint") != fingerprint:
            artifact = {}
        return self._compatible_assignments(context, frame, mode, fingerprint, artifact)

    def _compatible_assignments(
        self,
        context: UploadContext,
        frame: Any,
        mode: str,
        fingerprint: str,
        artifact: dict[str, Any],
    ) -> dict[str, Any]:
        shared = self._artifact_assignments(frame, fingerprint, artifact)
        if len(shared) == len(frame):
            return shared
        # A reload can temporarily omit previously classified observations. The
        # latest artifact contains the live corpus, not the whole durable history.
        # Recover only missing decisions from compatible immutable artifacts.
        with self.repository._connect() as db:
            archived = (
                db.execute(
                    "SELECT signature FROM taxonomy_artifacts WHERE context=? AND mode=? "
                    "AND json_extract(payload,'$.taxonomy_fingerprint')=? "
                    "AND json_extract(payload,'$.config.instructions_version')=? "
                    "ORDER BY rowid DESC",
                    (
                        context_key(context),
                        mode,
                        fingerprint,
                        COMMENT_CLASSIFIER_INSTRUCTIONS_VERSION,
                    ),
                ).fetchall()
                if artifact
                else []
            )
        for (sig,) in archived:
            if sig == artifact.get("signature"):
                continue
            missing = frame.loc[~frame["_business_key"].isin(shared)]
            if missing.empty:
                return shared
            shared.update(
                self._artifact_assignments(missing, fingerprint, self.taxonomy.artifact(sig) or {})
            )
        if len(shared) == len(frame):
            return shared
        prefix = context_key(context) + ":channel:"
        with self.repository._connect() as db:
            rows = db.execute(
                "SELECT signature, context FROM taxonomy_artifacts WHERE context>=? AND context<? "
                "AND mode=? AND json_extract(payload,'$.taxonomy_fingerprint')=? "
                "AND json_extract(payload,'$.config.instructions_version')=? ORDER BY rowid DESC",
                (
                    prefix,
                    context_key(context) + ":channel;",
                    mode,
                    fingerprint,
                    COMMENT_CLASSIFIER_INSTRUCTIONS_VERSION,
                ),
            ).fetchall()
        seen: set[str] = set()
        inherited: dict[str, Any] = {}
        conflicts: set[str] = set()
        for sig, legacy_context in rows:
            if legacy_context in seen:
                continue
            seen.add(legacy_context)
            for key, value in self._artifact_assignments(
                frame, fingerprint, self.taxonomy.artifact(sig) or {}
            ).items():
                if key in shared:
                    continue
                if key in inherited and inherited[key] != value:
                    conflicts.add(key)
                inherited[key] = value
        return {
            **{key: value for key, value in inherited.items() if key not in conflicts},
            **shared,
        }

    def _artifact_assignments(
        self, frame: Any, fingerprint: str, artifact: dict[str, Any]
    ) -> dict[str, Any]:
        if (
            artifact.get("config", {}).get("instructions_version")
            != COMMENT_CLASSIFIER_INSTRUCTIONS_VERSION
            or artifact.get("taxonomy_fingerprint") != fingerprint
        ):
            return {}
        hashes = artifact.get("comment_hashes", {})
        comments = dict(zip(frame["_business_key"], frame["Comment"].fillna(""), strict=False))
        secondary = artifact.get("secondary_classifications", {})
        by_key = {
            key: {
                "primary_classification": {"lever": lever, "sublever": sub},
                "secondary_classifications": secondary.get(key, []),
            }
            for key, lever, sub in zip(
                artifact.get("keys", []),
                artifact.get("lever", []),
                artifact.get("sublever", []),
                strict=False,
            )
            if lever and sub and lever.strip() and sub.strip()
        }
        by_fingerprint = {hashes[key]: value for key, value in by_key.items() if hashes.get(key)}
        retained = {}
        for key, comment in comments.items():
            fingerprint = comment_classification_fingerprint(comment)
            value = by_key.get(key) if hashes.get(key) == fingerprint else None
            if value is None:
                value = by_fingerprint.get(fingerprint)
            if value is not None:
                retained[key] = value
        equivalent = {
            canonical: by_key[key]
            for canonical, key in artifact.get("canonical_representatives", {}).items()
            if key in by_key
        }
        equivalent.update(
            {digest(canonical_comment_key(comments[key])): value for key, value in retained.items()}
        )
        for key, comment in comments.items():
            value = equivalent.get(digest(canonical_comment_key(comment)))
            if value is not None and key not in retained:
                retained[key] = value
        return retained

    @staticmethod
    def _classification_scope(frame: Any, **scope: Any) -> tuple[Any, Any]:
        month = scope.get("classification_month")
        if month is not None:
            month = classification_month(month)
            horizon = classification_month_horizon(month)
            return frame.loc[calendar_months(frame["Fecha"]).eq(month)], horizon
        selected, horizon = required_comments(frame, **scope)
        return filter_channels(selected, scope.get("score_channel")), horizon

    def monthly_coverage(self, context: UploadContext, mode: str) -> dict[str, dict[str, int]]:
        frame = self._frame(context)
        assignments = self.assignments(context, frame, mode)
        return monthly_coverage(
            calendar_months(frame["Fecha"]), frame["_business_key"].isin(assignments)
        )

    def progress(self, context: UploadContext, **scope: Any) -> dict[str, Any]:
        full_frame = self._frame(context)
        frame, horizon = self._classification_scope(full_frame, **scope)
        state = self.taxonomy.state(context)
        mode = state["active"]
        catalog = self.taxonomy.catalog(context, mode)
        assignments = self.assignments(context, frame, mode) if catalog["taxonomy"] else {}
        received = len(assignments)
        designer = state.get("designer_progress", {})
        designed = (
            designer.get("received", 0)
            if designer.get("corpus") == self._corpus(context, full_frame)
            else 0
        )
        return {
            "analysis_horizon": horizon.payload(),
            "mode": mode,
            "taxonomy_fingerprint": taxonomy_fingerprint(catalog),
            "total": len(frame),
            "received": received,
            "pending": len(frame) - received,
            "multiple": sum(bool(row["secondary_classifications"]) for row in assignments.values()),
            "semantic": {
                candidate: self.taxonomy.semantic_status(context, candidate)
                for candidate in ("SOURCE", "COMPLETED")
                if candidate == "SOURCE" or state.get("artifacts", {}).get(candidate)
            },
            "designer": {
                "total": len(full_frame),
                "received": designed,
                "pending": len(full_frame) - designed,
                "levers": len(state.get("discovered_taxonomy", {}).get("taxonomy", [])),
                "sublevers": sum(
                    len(branch["sublevers"])
                    for branch in state.get("discovered_taxonomy", {}).get("taxonomy", [])
                ),
            },
        }

    def apply(self, context: UploadContext, frame: Any, mode: str) -> Any:
        assignments = self.assignments(context, frame, mode)
        out = frame.copy()
        keys = out["_business_key"]
        for column, field in (("Palanca", "lever"), ("Subpalanca", "sublever")):
            out[column] = keys.map(
                {key: row["primary_classification"][field] for key, row in assignments.items()}
            ).fillna("")
        out["Temas adicionales"] = keys.map(
            {
                key: " · ".join(
                    pair["lever"] + " > " + pair["sublever"]
                    for pair in row["secondary_classifications"]
                )
                for key, row in assignments.items()
            }
        ).fillna("")
        out.attrs["taxonomy_mode"] = mode
        return out

    def export(
        self,
        context: UploadContext,
        stage: str,
        *,
        linking_comment_keys: set[str] | None = None,
        **scope: Any,
    ) -> dict[str, Any]:
        if stage not in ("designer", "classifier", "semantic"):
            raise ValueError("Proyecto desconocido.")
        pending = stage == "classifier"
        frame = self._frame(context)
        full_frame = frame
        horizon = None
        if pending:
            frame, horizon = self._classification_scope(full_frame, **scope)
            if linking_comment_keys is not None:
                frame = frame.loc[frame["_business_key"].isin(linking_comment_keys)]
                scope["linking_only"] = True
        horizon_keys = frame["_business_key"].tolist() if pending else []
        state = self.taxonomy.state(context)
        mode = state["active"] if pending else "DISCOVERED"
        if stage == "semantic":
            mode = scope.pop("semantic_mode", state["active"])
        if stage == "semantic" and mode not in ("SOURCE", "COMPLETED"):
            raise ValueError("Selecciona la taxonomía original o manual para definir criterios.")
        taxonomy = (
            self.taxonomy.catalog(context, mode, semantic=stage != "semantic")
            if stage != "designer"
            else None
        )
        if stage == "semantic" and (not taxonomy or not taxonomy["taxonomy"]):
            raise ValueError("No hay categorías para definir criterios.")
        revision = state.get("artifacts", {}).get("COMPLETED", "") if mode == "COMPLETED" else ""
        groups: dict[str, list[str]] = {}
        if pending:
            self.taxonomy.guard_export(context, mode)
            if not taxonomy or not taxonomy["taxonomy"]:
                raise ValueError("Crea o importa primero la taxonomía de la lente LLM.")
            retained = self.assignments(context, full_frame, mode)
            frame = frame.loc[~frame["_business_key"].isin(retained)]
            fallback = {"lever": FALLBACK_LEVER, "sublever": FALLBACK_SUBLEVERS[0]}
            categories = category_catalog(taxonomy)
            if any(
                all(pair[field] == fallback[field] for field in fallback)
                for pair in categories.values()
            ):
                empty_keys = frame.loc[
                    frame["Comment"].fillna("").str.strip().eq(""), "_business_key"
                ]
                if len(empty_keys):
                    retained.update(
                        {
                            key: {
                                "primary_classification": fallback,
                                "secondary_classifications": [],
                            }
                            for key in empty_keys
                        }
                    )
                    with self.repository._connect() as db:
                        self._persist_assignments(
                            db,
                            context,
                            full_frame,
                            {
                                "mode": mode,
                                "taxonomy": taxonomy,
                                "manual_revision": revision,
                                "instructions_version": COMMENT_CLASSIFIER_INSTRUCTIONS_VERSION,
                            },
                            retained,
                        )
                    self._clear_caches()
                    frame = frame.loc[~frame["_business_key"].isin(retained)]
            representatives: dict[str, str] = {}
            # Keep a raw representative; normalize only the grouping key.
            for key, comment in zip(
                frame["_business_key"], frame["Comment"].fillna(""), strict=False
            ):
                canonical = canonical_comment_key(comment)
                groups.setdefault(canonical, []).append(key)
                representatives.setdefault(canonical, comment)
            rows = [
                {"id": str(i), "Comment": representatives[text]} for i, text in enumerate(groups, 1)
            ]
            if not rows:
                return {
                    "stage": "complete",
                    "saved_paths": [],
                    "saved_directory": None,
                    "batches": 0,
                }
            batches = bounded_batches(
                rows,
                "comments",
                max_rows=COMMENT_CLASSIFICATION_BATCH_ROWS,
                target_bytes=CLASSIFICATION_TARGET_BYTES,
            )
        else:
            if frame.empty:
                raise ValueError("No hay comentarios que exportar.")
            batches = {}
            rows = []
            size = total = 0
            comments = frame["Comment"].astype("string").fillna("")
            if stage in ("designer", "semantic"):
                # Both projects need distinct evidence, not repeated survey rows.
                # Preserve exact text, including case, whitespace and negations.
                comments = comments.drop_duplicates()
            if stage == "semantic":
                comments = comments[comments.str.strip().ne("")]
                if comments.empty:
                    raise ValueError("No hay comentarios con texto para definir criterios.")
            for index, comment in enumerate(comments):
                row = {"id": str(index + 1), "Comment": str(comment)}
                cost = len(encode(row)) + 1
                if cost > BATCH_BYTES:
                    raise ValueError("Un comentario supera 80.000 bytes; no se truncará.")
                if rows and (len(rows) >= BATCH_ROWS or size + cost > BATCH_BYTES):
                    batches[f"{len(batches) + 1:06d}"] = rows
                    rows, size = [], 0
                rows.append(row)
                size += cost
                total += cost
                if stage == "semantic" and total > MAX_EXPANDED_BYTES // 2:
                    raise ValueError("Corpus demasiado grande para un intercambio ZIP (64 MiB).")
            if rows:
                batches[f"{len(batches) + 1:06d}"] = rows
        if not pending and (total > MAX_EXPANDED_BYTES // 2 or len(batches) > MAX_MEMBERS - 4):
            raise ValueError(
                "Corpus demasiado grande para un intercambio ZIP (64 MiB o 4092 lotes). Divide el dataset explícitamente."
            )
        job = {
            "id": uuid.uuid4().hex,
            "scope": scope if pending else {},
            "horizon_keys": horizon_keys,
            "analysis_horizon": horizon.payload() if horizon else None,
            "corpus": self._corpus(context, full_frame),
            "groups": {str(i): keys for i, keys in enumerate(groups.values(), 1)},
            # A classifier categorizes the frozen texts, not unrelated additions
            # to the country. Keep the full manifest hash for provenance.
            "comment_hashes": (
                {
                    key: comment_classification_fingerprint(comment)
                    for key, comment in zip(
                        frame["_business_key"], frame["Comment"].fillna(""), strict=True
                    )
                }
                if pending
                else {}
            ),
            "mode": mode,
            "manual_revision": revision,
            "batches": batches,
            "taxonomy": taxonomy,
            "stage": stage,
            "instructions_version": (
                COMMENT_CLASSIFIER_INSTRUCTIONS_VERSION if pending else INSTRUCTIONS_VERSIONS[stage]
            ),
        }
        if stage == "semantic":
            job["previous_semantic_fingerprint"] = taxonomy_fingerprint(
                self.taxonomy.catalog(context, mode)
            )
            result = self._write(job)
            try:
                self._save(context, job)
            except Exception:
                with suppress(OSError):
                    Path(result["saved_path"]).unlink(missing_ok=True)
                raise
            return result
        if not pending:
            self._save(context, job)
            return self._write(job)
        result = write_classification_zips(
            self.downloads,
            "comentarios",
            self._manifest(job, "classifier"),
            batches,
            {"taxonomy.json": {"categories": categories}},
            "comments",
        )
        self._save(context, job)
        return {**result, "job_id": job["id"], "stage": "classifier"}

    def _write(self, job: dict[str, Any]) -> dict[str, Any]:
        stage = job["stage"]
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
            archive.writestr("manifest.json", encode(self._manifest(job, stage)))
            archive.writestr("INSTRUCCIONES.txt", PROJECT_INSTRUCTIONS[stage])
            if stage == "semantic":
                catalog_bytes = encode({"categories": category_catalog(job["taxonomy"])})
                if len(catalog_bytes) > MAX_MEMBER_BYTES:
                    raise ValueError(
                        "El catálogo supera 2 MiB; reduce la taxonomía antes de exportar."
                    )
                archive.writestr("taxonomy.json", catalog_bytes)
            for key, rows in job["batches"].items():
                archive.writestr(f"comments/{key}.json", encode({"comments": rows}))
        content = output.getvalue()
        if len(content) > MAX_ZIP_BYTES:
            raise ValueError("El ZIP de entrada supera 32 MiB.")
        path = persist_download(content, f"nps-lens-{stage}-{job['id']}.zip", self.downloads)
        return {
            "job_id": job["id"],
            "instructions_version": job["instructions_version"],
            "stage": stage,
            "saved_path": str(path),
            "batches": len(job["batches"]),
        }

    def _save_semantic_state(
        self, context: UploadContext, state: dict[str, Any], expected_payload: str | None
    ) -> None:
        key = context_key(context)
        payload = json.dumps(state, ensure_ascii=False, allow_nan=False)
        with self.repository._connect() as db:
            if expected_payload is None:
                cursor = db.execute(
                    "INSERT INTO taxonomy_state VALUES (?, ?) ON CONFLICT(context) DO NOTHING",
                    (key, payload),
                )
            else:
                cursor = db.execute(
                    "UPDATE taxonomy_state SET payload=? WHERE context=? AND payload=?",
                    (payload, key, expected_payload),
                )
            if cursor.rowcount != 1:
                raise ValueError("Los criterios semánticos o la taxonomía han cambiado; reintenta.")

    def import_response(self, context: UploadContext, content: bytes, stage: str) -> dict[str, Any]:
        manifest, files = read_response(content, stage)
        frame = self._frame(context)
        if stage == "semantic":
            job = self._load(context, manifest["job_id"])
            if job["stage"] != "semantic":
                raise ValueError("El intercambio no corresponde a criterios semanticos.")
            mode = job["mode"]
            if manifest != self._manifest(job, stage) or job["corpus"] != self._corpus(
                context, frame, job.get("legacy_corpus_context")
            ):
                raise ValueError("El manifiesto o el corpus ha cambiado; exporta de nuevo.")
            with self.repository._connect() as db:
                state_row = db.execute(
                    "SELECT payload FROM taxonomy_state WHERE context=?", (context_key(context),)
                ).fetchone()
            expected_payload = state_row[0] if state_row is not None else None
            base = self.taxonomy.catalog(context, mode, semantic=False)
            if taxonomy_fingerprint(base) != taxonomy_fingerprint(job["taxonomy"]):
                raise ValueError("La taxonomía ha cambiado; exporta de nuevo.")
            semantic_response = validate_payload(
                SemanticCriteriaResponse, files["criteria.json"], "criteria.json"
            )
            categories = category_catalog(base)
            if set(semantic_response.criteria) != set(categories):
                raise ValueError(
                    "Los criterios deben conservar exactamente todas las categorías exportadas."
                )
            semantic_comments = list(
                dict.fromkeys(row["Comment"] for rows in job["batches"].values() for row in rows)
            )
            if (
                any(text.strip() for text in semantic_comments)
                and not semantic_response.review.quotes
            ):
                raise ValueError("La revisión requiere evidencia del corpus.")
            try:
                normalized_comments = [canonical_comment_key(text) for text in semantic_comments]
                grounded = {
                    quote: _ground_designer_quote(quote, semantic_comments, normalized_comments)
                    for quote in dict.fromkeys(semantic_response.review.quotes)
                }
                quotes = [grounded[quote] for quote in semantic_response.review.quotes]
            except ValueError:
                raise ValueError(
                    "La revisión contiene evidencia no verificable del corpus."
                ) from None
            branches: dict[str, list[dict[str, str]]] = {}
            for key, category in categories.items():
                branches.setdefault(category["lever"], []).append(
                    {"name": category["sublever"], "criterion": semantic_response.criteria[key]}
                )
            enriched = {
                "taxonomy": [
                    {"lever": lever, "sublevers": subs} for lever, subs in branches.items()
                ]
            }
            current = taxonomy_fingerprint(self.taxonomy.catalog(context, mode))
            previous = job.get("previous_semantic_fingerprint", taxonomy_fingerprint(base))
            proposed_fingerprint = taxonomy_fingerprint(enriched)
            if current != previous and current != proposed_fingerprint:
                raise ValueError("Los criterios semánticos han cambiado; exporta de nuevo.")
            state = self.taxonomy.state(context)
            if current == proposed_fingerprint and state.get("semantic_catalogs", {}).get(
                mode, {}
            ).get(taxonomy_fingerprint(base)):
                return {
                    "stage": stage,
                    "imported": True,
                    **self.taxonomy.semantic_status(context, mode),
                }
            state.setdefault("semantic_catalogs", {}).setdefault(mode, {})[
                taxonomy_fingerprint(base)
            ] = {
                "taxonomy": enriched,
                "review": {**semantic_response.review.model_dump(), "quotes": quotes},
            }
            self._save_semantic_state(context, state, expected_payload)
            self._clear_caches()
            return {
                "stage": stage,
                "imported": True,
                **self.taxonomy.semantic_status(context, mode),
            }
        if stage == "designer":
            job = self._load(context, manifest["job_id"])
            if manifest.get("corpus_sha256") != self._corpus(
                context, frame, job.get("legacy_corpus_context")
            ):
                raise ValueError(
                    "El corpus ha cambiado o el ZIP pertenece a otro dataset. Exporta de nuevo."
                )
            taxonomy = validate_payload(
                TaxonomyDesignResponse, files["taxonomy.json"], "taxonomy.json"
            )
            if manifest != self._manifest(job, "designer"):
                raise ValueError("El manifiesto del diseñador ha cambiado; exporta de nuevo.")
            comments = frame["Comment"].fillna("").astype(str)
            if comments.str.strip().ne("").any() and not taxonomy.review.quotes:
                raise ValueError("La revisión de taxonomía requiere evidencia del corpus.")
            grounded_quotes = _ground_designer_quotes(taxonomy.review.quotes, comments.tolist())
            TaxonomyValidator._validate_taxonomy(taxonomy)
            state = self.taxonomy.state(context)
            proposed = taxonomy.model_dump(exclude={"review"})
            state["proposed_discovered_taxonomy"] = proposed
            state["proposed_discovered_fingerprint"] = taxonomy_fingerprint(proposed)
            state["designer_review"] = {
                **taxonomy.review.model_dump(),
                "quotes": grounded_quotes,
            }
            state["designer_progress"] = {
                "received": len(frame),
                "corpus": self._corpus(context, frame),
            }
            self.taxonomy.save_state(context, state)
            return {
                "stage": "designer",
                "imported": True,
                "proposed_discovered_fingerprint": state["proposed_discovered_fingerprint"],
            }
        files = {
            name.removeprefix("results/").removesuffix(".json"): value
            for name, value in files.items()
        }
        job = self._load(context, manifest["job_id"], legacy_classifier=True)
        mode = job.get("mode")
        if mode not in ("SOURCE", "COMPLETED", "DISCOVERED"):
            raise ValueError("Exporta un nuevo intercambio con la lente LLM seleccionada.")
        allowed_batches = validate_manifest(manifest, self._manifest(job, "classifier"))
        legacy_context = job.get("legacy_channel_context")
        frozen_hashes = job.get("comment_hashes")
        if frozen_hashes is not None:
            # Validate precisely the observations sent for classification. A new
            # ingestion in another channel must not invalidate an in-flight ZIP.
            submitted_keys = {
                business_key
                for batch in files
                if batch in allowed_batches
                for row in job["batches"][batch]
                for business_key in job["groups"][row["id"]]
            }
            submitted = frame.loc[frame["_business_key"].isin(frozen_hashes)]
            current_hashes = {
                key: comment_classification_fingerprint(comment)
                for key, comment in zip(
                    submitted["_business_key"], submitted["Comment"].fillna(""), strict=True
                )
            }
            corpus_matches = all(
                current_hashes.get(key) == frozen_hashes.get(key) for key in submitted_keys
            )
        else:
            # Legacy manifests have no per-comment evidence; keep their original
            # strict validation rather than silently accepting changed texts.
            corpus_frame = (
                filter_channels(frame, legacy_context.rsplit(":channel:", 1)[1])
                if legacy_context
                else frame
            )
            corpus_matches = (
                self._corpus(
                    context, corpus_frame, legacy_context or job.get("legacy_corpus_context")
                )
                == job["corpus"]
            )
        if not corpus_matches:
            raise ValueError(
                "El corpus de comentarios enviado ha cambiado. Exporta un nuevo ZIP; no se importó nada."
            )
        if legacy_context and taxonomy_fingerprint(
            self.taxonomy.catalog(context, mode)
        ) != taxonomy_fingerprint(job["taxonomy"]):
            raise ValueError(
                "El ZIP usa una taxonomía histórica de canal distinta del catálogo común activo."
            )
        if job["taxonomy"] is None:
            raise ValueError("Importa primero la taxonomía.")
        categories = category_catalog(job["taxonomy"])
        if not files:
            raise ValueError("No hay resultados de clasificación.")
        validated = {}
        for key, payload in files.items():
            if key not in allowed_batches:
                raise ValueError("Fichero de resultado no esperado en este ZIP.")
            response = validate_payload(
                CompactCommentResponse,
                normalize_classifier_payload(payload),
                f"results/{key}.json",
            )
            expected = [row["id"] for row in job["batches"][key]]
            if [row.id for row in response.classifications] != expected:
                raise ValueError("Los IDs y el orden deben coincidir exactamente con el lote.")
            response = normalize_reserve_secondaries(response, categories)
            for decision in response.classifications:
                decision.expand(categories)
            validated[key] = encode(
                {
                    "classifications": [
                        {
                            "id": row.id,
                            **row.expand(categories),
                        }
                        for row in response.classifications
                    ]
                }
            ).decode()
        fingerprint = taxonomy_fingerprint(job["taxonomy"])
        with self.repository._connect() as db:
            # Merge against the latest committed artifact, not the snapshot
            # observed before another concurrent import committed its batch.
            db.execute("BEGIN IMMEDIATE")
            prior_artifact = self.taxonomy.classification_artifact(
                context, mode, fingerprint=fingerprint
            )
            retained = self._compatible_assignments(
                context, frame, mode, fingerprint, prior_artifact
            )
            existing = dict(
                db.execute(
                    "SELECT batch, payload FROM taxonomy_exchange_batches WHERE job=?", (job["id"],)
                ).fetchall()
            )
            for key, payload in validated.items():
                if key in existing and existing[key] != payload:
                    raise ValueError("Un lote ya importado tiene un resultado diferente.")
            existing.update(validated)
            merged = retained
            for payload in existing.values():
                for row in strict_json(payload.encode())["classifications"]:
                    value = {key: value for key, value in row.items() if key != "id"}
                    for business_key in job["groups"][row["id"]]:
                        # Earlier sibling results can become stale after they were
                        # imported. Do not reapply them to changed or absent rows.
                        if frozen_hashes is not None and current_hashes.get(
                            business_key
                        ) != frozen_hashes.get(business_key):
                            continue
                        if business_key in merged and merged[business_key] != value:
                            raise ValueError(
                                "Un comentario ya tiene una respuesta diferente para esa taxonomía."
                            )
                        merged[business_key] = value
            audit = audit_classifications(
                dict(zip(frame["_business_key"], frame["Comment"].fillna(""), strict=False)),
                merged,
                category_catalog(job["taxonomy"]),
            )
            job["artifact_signature"] = self._persist_assignments(db, context, frame, job, merged)
            job["stage"] = "complete" if len(existing) == len(job["batches"]) else "classifier"
            db.execute(
                "UPDATE taxonomy_exchange SET payload=? WHERE id=?",
                (encode(job).decode(), job["id"]),
            )
            db.executemany(
                "INSERT OR IGNORE INTO taxonomy_exchange_batches VALUES (?, ?, ?)",
                [(job["id"], key, payload) for key, payload in validated.items()],
            )
        self._clear_caches()
        return {
            "classification_audit": audit,
            "job_id": job["id"],
            "stage": job["stage"],
            "received": len(existing),
            "batches": len(job["batches"]),
            "pending": [key for key in job["batches"] if key not in existing],
            "progress": {
                "total": len(job["horizon_keys"]),
                "received": sum(key in merged for key in job["horizon_keys"]),
                "pending": sum(key not in merged for key in job["horizon_keys"]),
            },
        }

    def _persist_assignments(
        self,
        db: Any,
        context: UploadContext,
        frame: Any,
        job: dict[str, Any],
        merged: dict[str, Any],
    ) -> str:
        mode = job["mode"]
        assignments = [
            merged.get(key, {}).get("primary_classification", {"lever": "", "sublever": ""})
            for key in frame["_business_key"]
        ]
        config = {
            "method": "chatgpt_zip",
            "taxonomy_mode": mode,
            "taxonomy_fingerprint": taxonomy_fingerprint(job["taxonomy"]),
            "manual_revision": job["manual_revision"],
            "instructions_version": job["instructions_version"],
        }
        sig = signature(frame, "DISCOVERED", {**config, "assignments": merged})
        artifact = {
            "mode": mode,
            "engine": "llm",
            "prompt_version": job["instructions_version"],
            "model_version": None,
            "signature": sig,
            "keys": frame["_business_key"].tolist(),
            "config": config,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "lever": [row["lever"] for row in assignments],
            "sublever": [row["sublever"] for row in assignments],
            "provenance": ["llm"] * len(assignments),
            "secondary_classifications": {
                key: row["secondary_classifications"]
                for key, row in merged.items()
                if row["secondary_classifications"]
            },
            "nodes": [],
            "taxonomy_fingerprint": taxonomy_fingerprint(job["taxonomy"]),
            "taxonomy": job["taxonomy"],
            "canonical_representatives": {
                digest(canonical_comment_key(comment)): key
                for key, comment in zip(
                    frame["_business_key"], frame["Comment"].fillna(""), strict=False
                )
                if key in merged
            },
            "comment_hashes": {
                key: comment_classification_fingerprint(comment)
                for key, comment in zip(
                    frame["_business_key"], frame["Comment"].fillna(""), strict=False
                )
            },
            "equivalences": {},
        }
        state = self.taxonomy.state(context)
        active_matches = state.get("active") == mode and taxonomy_fingerprint(
            self.taxonomy.catalog(context, mode)
        ) == taxonomy_fingerprint(job["taxonomy"])
        if active_matches:
            state.setdefault("artifacts" if mode == "DISCOVERED" else "llm_artifacts", {})[
                mode
            ] = sig
        db.execute(
            "INSERT OR IGNORE INTO taxonomy_artifacts VALUES (?, ?, ?, ?)",
            (sig, context_key(context), mode, encode(artifact).decode()),
        )
        db.execute(
            "INSERT OR REPLACE INTO taxonomy_state VALUES (?, ?)",
            (context_key(context), encode(state).decode()),
        )
        return sig

    def _clear_caches(self) -> None:
        self.taxonomy.clear_artifact_caches()
