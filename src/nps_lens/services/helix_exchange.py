"""Helix classifications per taxonomy, independent of causal presentation methods."""

from __future__ import annotations

import logging
import uuid
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from itertools import chain
from pathlib import Path
from typing import Any, Iterator, cast

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field

from nps_lens.analytics.linking_policy import (
    LINK_MAX_DAYS_APART,
    LINK_TOP_K_PER_INCIDENT,
    evaluation_diagnostic,
    pairable_comment_mask,
    temporal_mask,
)
from nps_lens.analytics.nps_helix_link import (
    build_incident_text,
    build_nps_topic,
    missing_link_classification,
    nps_matchable_mask,
    nps_narrative_mask,
    retrieve_incident_candidates,
)
from nps_lens.analytics.taxonomy import MODES
from nps_lens.domain.models import UploadContext
from nps_lens.domain.record_identity import analytical_response_ids
from nps_lens.domain.survey_scope import canonical_channels, filter_channels
from nps_lens.ingest.helix_dates import incident_creation_dates
from nps_lens.ingest.helix_incidents import deduplicate_helix_incidents, incident_number_series
from nps_lens.repositories.analysis_revision import ensure_analysis_revisions
from nps_lens.services.analysis_horizon import (
    AnalysisHorizon,
    analysis_horizon,
    calendar_months,
    classification_month,
    classification_month_horizon,
    eligible_helix,
    monthly_coverage,
)
from nps_lens.services.classification_protocol import (
    CLASSIFICATION_TARGET_BYTES,
    HELIX_BATCH_CANDIDATES,
    HELIX_CLASSIFICATION_BATCH_ROWS,
    HELIX_SCHEMA,
    CompactClassification,
    category_catalog,
    digest,
    encode,
    incident_classification_fingerprint,
    taxonomy_fingerprint,
)
from nps_lens.services.semantic_validation import validate_quote
from nps_lens.services.taxonomy_exchange import (
    TaxonomyExchange,
    bounded_batches,
    read_response,
    strict_json,
    validate_manifest,
    validate_payload,
    write_classification_zips,
)
from nps_lens.services.taxonomy_prompts import (
    FALLBACK_LEVER,
    HELIX_INSTRUCTIONS_VERSION,
)
from nps_lens.services.taxonomy_service import TaxonomyService, context_key

logger = logging.getLogger(__name__)


class EvidenceLink(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    nps_id: str
    confidence: float = Field(ge=0, le=1)
    incident_quote: str = Field(min_length=1, max_length=2000)
    comment_quote: str = Field(min_length=1, max_length=2000)
    same_task: bool = False
    same_symptom: bool = False
    affected_task: str = Field(default="", max_length=160)
    observed_symptom: str = Field(default="", max_length=160)


class IncidentClassification(CompactClassification):
    links: list[EvidenceLink] = Field(max_length=LINK_TOP_K_PER_INCIDENT)


class IncidentResponse(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    classifications: list[IncidentClassification]


_HELIX_IGNORABLE_ANNOTATIONS = frozenset({"evidence", "reason", "rationale"})


def normalize_helix_payload(payload: Any) -> Any:
    """Drop only known non-semantic LLM annotations at the Helix boundary.

    Some LLMs add explanatory ``evidence``/``reason``/``rationale`` fields despite
    the explicit ZIP contract.  Those fields never participate in classification or
    linking decisions, so accepting them as annotations is safe.  Unknown extras are
    deliberately left untouched and are still rejected by the strict Pydantic models,
    preserving schema-drift detection.
    """
    if not isinstance(payload, dict):
        return payload
    rows = payload.get("classifications")
    if not isinstance(rows, list):
        return payload

    row_fields = frozenset(IncidentClassification.model_fields)
    link_fields = frozenset(EvidenceLink.model_fields)
    normalized_rows: list[Any] = []
    changed = False
    for row in rows:
        if not isinstance(row, dict):
            normalized_rows.append(row)
            continue

        normalized_row = row
        extras = set(row) - row_fields
        if extras and extras <= _HELIX_IGNORABLE_ANNOTATIONS:
            normalized_row = {key: value for key, value in row.items() if key in row_fields}
            changed = True

        links = normalized_row.get("links")
        if isinstance(links, list):
            normalized_links: list[Any] = []
            links_changed = False
            for link in links:
                if not isinstance(link, dict):
                    normalized_links.append(link)
                    continue
                link_extras = set(link) - link_fields
                if link_extras and link_extras <= _HELIX_IGNORABLE_ANNOTATIONS:
                    normalized_links.append(
                        {key: value for key, value in link.items() if key in link_fields}
                    )
                    links_changed = True
                else:
                    normalized_links.append(link)
            if links_changed:
                normalized_row = {**normalized_row, "links": normalized_links}
                changed = True

        normalized_rows.append(normalized_row)

    if not changed:
        return payload
    return {**payload, "classifications": normalized_rows}


class HelixExchange:
    def __init__(self, taxonomy: TaxonomyService, downloads: Path):
        self.taxonomy = taxonomy
        self.repository = taxonomy.repository
        self.downloads = downloads
        with self.repository._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "CREATE TABLE IF NOT EXISTS helix_exchange (id TEXT PRIMARY KEY, context TEXT NOT NULL, payload TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS helix_incident_categories (context TEXT NOT NULL, scope TEXT NOT NULL, incident TEXT NOT NULL, fingerprint TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(context, scope, incident))"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS helix_incident_links (context TEXT NOT NULL, scope TEXT NOT NULL, incident TEXT NOT NULL, fingerprint TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(context, scope, incident))"
            )
            ensure_analysis_revisions(db)
            if db.execute(
                "SELECT 1 FROM sqlite_master WHERE name='helix_classifications'"
            ).fetchone():
                # One transactional migration. Recover the original narrative from
                # retained requests; never guess a semantic identity from a quote.
                legacy = db.execute(
                    "SELECT context, scope, incident, fingerprint, payload "
                    "FROM helix_classifications ORDER BY rowid"
                ).fetchall()
                legacy_scopes = {(row[0], row[1]) for row in legacy}
                narratives = {}
                modes = {}
                migrated_exchange_ids: set[str] = set()
                for exchange_id, ctx, payload in db.execute(
                    "SELECT id, context, payload FROM helix_exchange"
                ):
                    try:
                        job = strict_json(payload.encode())
                        taxonomy_scopes = job["manifest"]["taxonomy_scopes"]
                        batches = job["batches"]
                    except (AttributeError, KeyError, TypeError, ValueError):
                        continue
                    if not isinstance(taxonomy_scopes, dict) or not isinstance(batches, dict):
                        continue
                    for mode, scope in taxonomy_scopes.items():
                        if isinstance(mode, str) and isinstance(scope, str):
                            modes[(ctx, scope)] = mode
                            if (ctx, scope) in legacy_scopes:
                                migrated_exchange_ids.add(exchange_id)
                    for batch in batches.values():
                        if not isinstance(batch, list):
                            continue
                        for row in batch:
                            if (
                                not isinstance(row, dict)
                                or not isinstance(row.get("id"), str)
                                or not isinstance(row.get("description"), str)
                            ):
                                continue
                            narratives[
                                (
                                    ctx,
                                    row["id"],
                                    digest([row.get("description", ""), row.get("date", "")]),
                                )
                            ] = row
                migrated = 0
                for ctx, scope, key, fingerprint, payload in legacy:
                    try:
                        item = strict_json(payload.encode())
                    except (AttributeError, TypeError, ValueError):
                        continue
                    original = narratives.get((ctx, key, fingerprint))
                    mode = modes.get((ctx, scope))
                    if (
                        original is None
                        or mode is None
                        or not isinstance(item, dict)
                        or not isinstance(item.get("taxonomy_fingerprint"), str)
                        or not isinstance(item.get("lever"), str)
                        or not isinstance(item.get("sublever"), str)
                        or not isinstance(item.get("secondary_classifications"), list)
                    ):
                        continue
                    category = {
                        k: v
                        for k, v in item.items()
                        if k not in {"links", "candidates", "evidence_hashes", "linking_version"}
                    }
                    category["instructions_version"] = HELIX_INSTRUCTIONS_VERSION
                    category_scope = self.category_scope(mode, item["taxonomy_fingerprint"])
                    db.execute(
                        "INSERT OR REPLACE INTO helix_incident_categories VALUES (?, ?, ?, ?, ?)",
                        (
                            ctx,
                            category_scope,
                            key,
                            incident_classification_fingerprint(original),
                            encode(category).decode(),
                        ),
                    )
                    migrated += 1
                # Old links used ID-based candidate padding and must be reevaluated.
                db.execute("DROP TABLE helix_classifications")
                if migrated_exchange_ids:
                    db.executemany(
                        "DELETE FROM helix_exchange WHERE id=?",
                        [(exchange_id,) for exchange_id in migrated_exchange_ids],
                    )
                logger.info(
                    "Migración Helix completada: migrated=%d discarded=%d",
                    migrated,
                    len(legacy) - migrated,
                )

    @staticmethod
    def category_scope(mode: str, fingerprint: str) -> str:
        return digest([mode, fingerprint, HELIX_INSTRUCTIONS_VERSION])

    @staticmethod
    def _link_scope(
        category_scope: str,
        classification_signature: str,
        days: int,
        comments: list[dict[str, Any]],
        *,
        legacy: bool = False,
    ) -> str:
        # Historical v1 keys predate the bounded export protocol.
        return digest(
            [
                category_scope,
                classification_signature,
                "llm",
                "contextual-retrieval/1",
                days,
                LINK_TOP_K_PER_INCIDENT,
                *(
                    []
                    if legacy
                    else [
                        CLASSIFICATION_TARGET_BYTES,
                        HELIX_BATCH_CANDIDATES,
                        HELIX_CLASSIFICATION_BATCH_ROWS,
                    ]
                ),
                HELIX_SCHEMA,
                HELIX_INSTRUCTIONS_VERSION,
                comments,
            ]
        )

    def _period_classification(
        self, mode: str, signature: str
    ) -> tuple[dict[str, Any], str] | None:
        """The analytical artifact is scoped; its parent LLM ZIP may cover all history.

        Keep the effective assignments, input identity, engine and prompt/model versions.
        Manual revisions are intentional invalidations even when their labels are equal.
        Unknown/non-LLM artifacts retain their original strict identity.
        """
        artifact = self.taxonomy.artifact(signature) or {}
        if artifact.get("engine") != "llm" or not artifact.get("input_signature"):
            return None
        parent = self.taxonomy.artifact(artifact.get("taxonomy_signature", "")) or {}
        config = parent.get("config", {})
        if config.get("method") != "chatgpt_zip":
            return None
        payload = {key: value for key, value in artifact.items() if key != "signature"}
        if digest(payload) != signature:
            return None
        return payload, str(config.get("manual_revision", "")) if mode == "COMPLETED" else ""

    def _effective_link_scopes(
        self,
        mode: str,
        frame: pd.DataFrame,
        category_scope: str,
        days: int,
        comments: list[dict[str, Any]],
        incidents: list[dict[str, Any]],
    ) -> dict[str, str]:
        """Versioned per-incident evidence identity, independent of other periods.

        Only comments that can be candidates on the incident's calendar-day
        interval participate. Day hashes are shared between incidents; no
        incident×comment Cartesian product or redundant serialisation.
        The retrieval method is heuristic; a frozen evaluated candidate set is
        retained until its eligible evidence or classification contract changes.
        """
        artifact = self.taxonomy.artifact(frame.attrs["classification_signature"]) or {}
        parent = self.taxonomy.artifact(artifact.get("taxonomy_signature", "")) or {}
        config = parent.get("config", {})
        contract = digest(
            [
                "effective-link-cohort/1",
                category_scope,
                days,
                LINK_TOP_K_PER_INCIDENT,
                CLASSIFICATION_TARGET_BYTES,
                HELIX_BATCH_CANDIDATES,
                HELIX_CLASSIFICATION_BATCH_ROWS,
                HELIX_SCHEMA,
                HELIX_INSTRUCTIONS_VERSION,
                "contextual-retrieval/1",
                artifact.get("engine"),
                artifact.get("provenance"),
                artifact.get("prompt_version"),
                artifact.get("model_version"),
                (
                    config.get("manual_revision", config.get("revision", ""))
                    if mode == "COMPLETED"
                    else ""
                ),
            ]
        )
        # Exclude placeholders, reserve topics and rows that cannot be retrieved.
        # Do not let a global pending flag hide otherwise valid local evidence.
        candidate_frame = frame.copy(deep=False)
        candidate_frame.attrs["classification_pending"] = False
        candidate_mask = nps_matchable_mask(candidate_frame) & ~missing_link_classification(
            candidate_frame
        )
        per_day: dict[str, list[dict[str, Any]]] = defaultdict(list)
        comment_days = pd.to_datetime(
            frame.get("Fecha", pd.Series(pd.NaT, index=frame.index)), errors="coerce", utc=True
        ).dt.strftime("%Y-%m-%d")
        for row, matchable, day in zip(comments, candidate_mask, comment_days, strict=True):
            if matchable and pd.notna(day):
                per_day[day].append(row)
        dates = sorted(per_day)
        hashes = [digest(per_day[day]) for day in dates]
        memo: dict[str, str] = {}
        scopes = {}
        for incident in incidents:
            day = incident["date"][:10]
            if day not in memo:
                end = (datetime.fromisoformat(day).date() + timedelta(days=days)).isoformat()
                first, last = bisect_left(dates, day), bisect_right(dates, end)
                memo[day] = digest(
                    [contract, list(zip(dates[first:last], hashes[first:last], strict=True))]
                )
            scopes[incident["id"]] = memo[day]
        return scopes

    def _compatible_legacy_scopes(
        self, context: UploadContext, inputs: dict[str, Any], mode: str, db: Any
    ) -> Iterator[str]:
        """Recover only exact v1 scopes proven by immutable analytical artifacts.

        No incident, quote or partial candidate match is sufficient to prove that a
        whole period was evaluated. This also preserves explicit empty decisions.
        Frozen import jobs deliberately use their original scope, not this projection.
        """
        if "period_classification" not in inputs or inputs["period_classification"] is None:
            return
        payload, manual_revision = inputs["period_classification"]
        signature = inputs["frame"].attrs["classification_signature"]
        category_scope = inputs["classification_scopes"][mode]
        days = inputs["analysis_horizon"]["max_days_apart"]
        comments = inputs["comments"]
        direct_scopes = {
            self._link_scope(category_scope, signature, days, comments, legacy=legacy)
            for legacy in (False, True)
        }
        yield from sorted(direct_scopes)
        # Only the parent pointer may differ. Reconstruct the original signature
        # in its original field order; compare its digest, never just the labels.
        # Select metadata only, not the potentially large historical JSON payloads.
        for old_signature, old_parent in db.execute(
            "SELECT signature, json_extract(payload, '$.taxonomy_signature') "
            "FROM taxonomy_artifacts WHERE context=? AND mode=? "
            "AND json_extract(payload, '$.input_signature')=? "
            "AND json_extract(payload, '$.engine')='llm' ORDER BY rowid DESC",
            (context_key(context), mode, payload["input_signature"]),
        ):
            if old_signature == signature or not isinstance(old_parent, str):
                continue
            if digest({**payload, "taxonomy_signature": old_parent}) != old_signature:
                continue
            if mode == "COMPLETED":
                # Manual revisions have an explicit replacement contract.
                parent = self.taxonomy.artifact(old_parent) or {}
                if parent.get("config", {}).get("manual_revision", "") != manual_revision:
                    continue
            for legacy in (False, True):
                legacy_scope = self._link_scope(
                    category_scope, old_signature, days, comments, legacy=legacy
                )
                if (
                    legacy_scope not in direct_scopes
                    and legacy_scope != inputs["scopes"][mode]
                    and db.execute(
                        "SELECT 1 FROM helix_incident_links WHERE context=? AND scope=? LIMIT 1",
                        (context_key(context), legacy_scope),
                    ).fetchone()
                ):
                    yield legacy_scope

    def inputs(
        self,
        context: UploadContext,
        incidents: pd.DataFrame,
        mode: str,
        *,
        channel_assignments: list[str] | None = None,
        **scope: Any,
    ) -> dict[str, Any]:
        if self.taxonomy.state(context).get("restored"):
            raise ValueError("Vuelve al dataset local para usar el intercambio Helix.")
        if mode not in MODES:
            raise ValueError("Selecciona una lente disponible.")
        source = self.taxonomy.source(context).sort_values("_business_key")
        horizon = analysis_horizon(source, **scope)
        if "Fecha" in source:
            source = source.loc[horizon.link_comment_mask(source["Fecha"])]
        # The VoC selection is independent of whether Helix has an explicit N1/N2 mapping.
        source = source.copy()
        source["Canal"] = canonical_channels(
            self.taxonomy.registry(context).normalize_series(
                "nps.Canal",
                source.get(
                    "source_channel", source.get("Canal", pd.Series("", index=source.index))
                ),
            )
        )
        source = filter_channels(source, scope.get("score_channel"))
        all_incidents = deduplicate_helix_incidents(incidents)
        _, incidents = eligible_helix(
            all_incidents,
            horizon,
            channel_assignments or [],
            comments=source,
            require_channel_mapping=bool(
                scope.get("score_channel")
                and str(scope["score_channel"]).casefold() not in {"todos", "all"}
            ),
        )
        available = self.taxonomy.available(context, source, self.taxonomy.registry(context))
        frame = (
            self.taxonomy.resolve(context, source, mode)
            if mode in available
            else source.assign(Palanca="", Subpalanca="")
        )
        frame.attrs["classification_signature"] = frame.attrs.get(
            "classification_signature", digest([mode, "classification_pending"])
        )
        incident_dates = incident_creation_dates(incidents)
        pairable = pairable_comment_mask(
            frame.get("Fecha", pd.Series(pd.NaT, index=frame.index)),
            incident_dates,
            horizon.max_days_apart,
        )
        relevant = pairable & nps_narrative_mask(frame)
        comment_total = int(relevant.sum())
        comment_pending = (
            comment_total
            if mode not in available
            else int((relevant & missing_link_classification(frame)).sum())
        )
        frame.attrs["classification_pending"] = bool(comment_pending)
        exchange = TaxonomyExchange(self.taxonomy, self.downloads)
        classified = exchange.assignments(context, source, mode)
        resolved = {mode: frame}
        catalogs = {mode: self.taxonomy.catalog(context, mode) for mode in resolved}
        if any(not catalog["taxonomy"] for catalog in catalogs.values()):
            raise ValueError("La lente activa no contiene Palancas/Subpalancas.")
        ids = incidents.get("Incident Number", pd.Series(dtype=str)).astype(str)
        if len(ids) != len(incidents) or not ids.is_unique or ids.str.strip().eq("").any():
            raise ValueError("Las incidencias requieren IDs únicos y no vacíos.")
        rows = [
            {"id": key, "description": text}
            for key, text in zip(ids, incidents["_incident_semantic_text"], strict=False)
        ]
        for row, date in zip(rows, incident_creation_dates(incidents), strict=False):
            row["date"] = date.isoformat() if pd.notna(date) else ""
        labels = {
            mode: frame[["Palanca", "Subpalanca"]].to_numpy().tolist()
            for mode, frame in resolved.items()
        }
        comments = [
            {
                "id": key,
                "Comment": str(comment),
                "secondary_classifications": classified.get(key, {}).get(
                    "secondary_classifications", []
                ),
                "taxonomies": {
                    mode: {
                        "lever": str(pairs[i][0]),
                        "sublever": str(pairs[i][1]),
                    }
                    for mode, pairs in labels.items()
                },
            }
            for i, (key, comment) in enumerate(
                zip(analytical_response_ids(source), source["Comment"].fillna(""), strict=False)
            )
        ]
        for row, date in zip(
            comments,
            pd.to_datetime(
                source.get("Fecha", pd.Series(pd.NaT, index=source.index)), errors="coerce"
            ),
            strict=False,
        ):
            row["date"] = date.isoformat() if pd.notna(date) else ""
        classification_scopes = {
            mode: self.category_scope(mode, taxonomy_fingerprint(catalogs[mode]))
        }
        signature = frame.attrs["classification_signature"]
        period_classification = self._period_classification(mode, signature)
        if period_classification is not None:
            payload, manual_revision = period_classification
            signature = digest(
                [
                    "period-classification/1",
                    {key: value for key, value in payload.items() if key != "taxonomy_signature"},
                    manual_revision,
                ]
            )
        scopes = {
            mode: self._link_scope(
                classification_scopes[mode], signature, horizon.max_days_apart, comments
            )
        }
        # Legacy evaluations created with the former all-or-nothing comment gate
        # may be empty because retrieval was suppressed. Reuse those scopes only
        # when that original gate would also have allowed retrieval.
        legacy_compatible = mode in available and not bool(
            frame["Palanca"].fillna("").eq("").any() | frame["Subpalanca"].fillna("").eq("").any()
        )
        effective_scopes = self._effective_link_scopes(
            mode, frame, classification_scopes[mode], horizon.max_days_apart, comments, rows
        )
        return {
            "frame": frame,
            "all_incident_frame": all_incidents,
            "scope": scope,
            "analysis_horizon": horizon.payload(),
            "incident_frame": incidents,
            "modes": list(resolved),
            "taxonomies": catalogs,
            "scopes": scopes,
            "effective_scopes": effective_scopes,
            "legacy_compatible": legacy_compatible,
            "period_classification": period_classification,
            "classification_scopes": classification_scopes,
            "incidents": rows,
            "comments": comments,
            "comment_total": comment_total,
            "comment_pending": comment_pending,
            "excluded_without_temporal_pair": incidents.attrs["without_temporal_pair"],
            "link_frame": frame.loc[relevant],
        }

    def classification_inputs(
        self, context: UploadContext, incidents: pd.DataFrame, mode: str, month: str | None = None
    ) -> dict[str, Any]:
        """Classification inventory, independent of eligible linking pairs or channel."""
        if self.taxonomy.state(context).get("restored"):
            raise ValueError("Vuelve al dataset local para usar el intercambio Helix.")
        catalog = self.taxonomy.catalog(context, mode)
        fingerprint = taxonomy_fingerprint(catalog)
        scope = self.category_scope(mode, fingerprint)
        frame = deduplicate_helix_incidents(incidents)
        ids = incident_number_series(frame)
        unidentified = int(ids.eq("").sum())
        frame = frame.loc[ids.ne("")].copy()
        frame["Incident Number"] = ids.loc[ids.ne("")]
        if month is not None:
            frame = frame.loc[
                calendar_months(incident_creation_dates(frame)).eq(classification_month(month))
            ]
        rows = [
            {
                "id": str(key),
                "description": text,
                "date": stamp.isoformat() if pd.notna(stamp) else "",
            }
            for key, text, stamp in zip(
                frame["Incident Number"],
                build_incident_text(frame),
                incident_creation_dates(frame),
                strict=True,
            )
        ]
        return {
            "category_only": True,
            "scope": {"classification_month": month},
            "analysis_horizon": (
                classification_month_horizon(month)
                if month is not None
                else AnalysisHorizon(None, None, 0, None, None)
            ).payload(),
            "incident_frame": frame,
            "frame": pd.DataFrame(),
            "incidents": rows,
            "comments": [],
            "modes": [mode],
            "taxonomies": {mode: catalog},
            "classification_scopes": {mode: scope},
            "scopes": {mode: digest(["classification-only", scope])},
            "legacy_compatible": False,
            "unidentified": unidentified,
        }

    def monthly_coverage(
        self, context: UploadContext, inputs: dict[str, Any]
    ) -> dict[str, dict[str, int]]:
        mode = inputs["modes"][0]
        categories = self.classifications(context, inputs)[mode]
        frame = inputs["incident_frame"]
        return monthly_coverage(
            calendar_months(incident_creation_dates(frame)),
            frame["Incident Number"].isin(categories),
        )

    def classifications(
        self, context: UploadContext, inputs: dict[str, Any]
    ) -> dict[str, dict[str, Any]]:
        fingerprints = {
            row["id"]: incident_classification_fingerprint(row) for row in inputs["incidents"]
        }
        result: dict[str, dict[str, Any]] = {}
        with self.repository._connect() as db:
            for mode, scope in inputs["classification_scopes"].items():
                result[mode] = {}
                keys = list(fingerprints)
                for start in range(0, len(keys), 500):
                    chunk = keys[start : start + 500]
                    placeholders = ",".join("?" for _ in chunk)
                    for key, fingerprint, payload in db.execute(
                        "SELECT incident, fingerprint, payload FROM helix_incident_categories "
                        f"WHERE context=? AND scope=? AND incident IN ({placeholders})",
                        (context_key(context), scope, *chunk),
                    ):
                        if fingerprints[key] != fingerprint:
                            continue
                        item = strict_json(payload.encode())
                        if item.get("instructions_version") == HELIX_INSTRUCTIONS_VERSION:
                            result[mode][key] = item
        return result

    def _load_links(
        self,
        db: Any,
        context: UploadContext,
        scope: str,
        incidents: dict[str, Any],
        categories: dict[str, Any],
        current: dict[str, Any],
        allowed_comments: set[str] | None = None,
    ) -> None:
        keys = [key for key in categories if key not in current]
        for start in range(0, len(keys), 500):
            chunk = keys[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            for key, fingerprint, payload in db.execute(
                "SELECT incident, fingerprint, payload FROM helix_incident_links "
                f"WHERE context=? AND scope=? AND incident IN ({placeholders})",
                (context_key(context), scope, *chunk),
            ):
                category = categories[key]
                if fingerprint != digest([category, incidents[key]]):
                    continue
                linking = strict_json(payload.encode())
                if linking.get("linking_version") == HELIX_INSTRUCTIONS_VERSION and (
                    allowed_comments is None
                    or set(linking["candidates"]).issubset(allowed_comments)
                ):
                    current[key] = {**category, **linking}

    def _load_effective_links(
        self,
        db: Any,
        context: UploadContext,
        scopes: dict[str, str],
        incidents: dict[str, Any],
        categories: dict[str, Any],
        found: dict[str, Any],
    ) -> None:
        requested = [(scope, key) for key, scope in scopes.items() if key in categories]
        for start in range(0, len(requested), 250):
            chunk = requested[start : start + 250]
            placeholders = ",".join("(?, ?)" for _ in chunk)
            params = [value for pair in chunk for value in pair]
            for key, fingerprint, payload in db.execute(
                f"WITH requested(scope, incident) AS (VALUES {placeholders}) "
                "SELECT h.incident, h.fingerprint, h.payload FROM requested r "
                "JOIN helix_incident_links h ON h.scope=r.scope AND h.incident=r.incident "
                "WHERE h.context=?",
                (*params, context_key(context)),
            ):
                if key in found:
                    continue
                category = categories[key]
                if fingerprint != digest([category, incidents[key]]):
                    continue
                linking = strict_json(payload.encode())
                if linking.get("linking_version") == HELIX_INSTRUCTIONS_VERSION:
                    found[key] = {**category, **linking}

    def current(
        self,
        context: UploadContext,
        inputs: dict[str, Any],
        *,
        categories: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, dict[str, Any]]:
        categories = self.classifications(context, inputs) if categories is None else categories
        incidents = {row["id"]: row for row in inputs["incidents"]}
        current: dict[str, dict[str, Any]] = {}
        with self.repository._connect() as db:
            for mode, scope in inputs["scopes"].items():
                found: dict[str, Any] = {}
                current[mode] = found
                if not categories[mode]:
                    continue
                # The new per-incident canonical scope wins; historical v1
                # decisions are reused only when the exact original scope is proven.
                effective_scopes = inputs.get("effective_scopes", {})
                if effective_scopes:
                    self._load_effective_links(
                        db, context, effective_scopes, incidents, categories[mode], found
                    )
                if not inputs.get("legacy_compatible", True):
                    continue
                if len(found) < len(categories[mode]):
                    allowed_comments = (
                        set(
                            analytical_response_ids(
                                inputs["frame"].loc[nps_matchable_mask(inputs["frame"])]
                            )
                        )
                        if "frame" in inputs
                        else None
                    )
                    # Generator is lazy: do not enumerate old artifacts if the exact v1 key suffices.
                    for legacy_scope in chain(
                        [scope], self._compatible_legacy_scopes(context, inputs, mode, db)
                    ):
                        before = set(found)
                        self._load_links(
                            db,
                            context,
                            legacy_scope,
                            incidents,
                            categories[mode],
                            found,
                            allowed_comments,
                        )
                        if effective_scopes and "frame" in inputs and set(found) - before:
                            db.executemany(
                                "INSERT OR IGNORE INTO helix_incident_links "
                                "SELECT context, ?, incident, fingerprint, payload "
                                "FROM helix_incident_links WHERE context=? AND scope=? AND incident=?",
                                [
                                    (effective_scopes[key], context_key(context), legacy_scope, key)
                                    for key in set(found) - before
                                    if key in effective_scopes
                                ],
                            )
                        if len(found) == len(categories[mode]):
                            break
        return current

    def status(
        self,
        context: UploadContext,
        inputs: dict[str, Any],
        *,
        classifications: dict[str, dict[str, Any]] | None = None,
        current: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        if classifications is None:
            classifications = self.classifications(context, inputs)
        if current is None:
            current = self.current(context, inputs, categories=classifications)
        total = len(inputs["incidents"])
        counts = {
            mode: {"received": len(rows), "pending": total - len(rows)}
            for mode, rows in classifications.items()
        }
        mode = inputs["modes"][0]
        rows = classifications[mode]
        categories = Counter(
            (row["lever"], row["sublever"]) for row in rows.values() if row["lever"]
        )
        classified = sum(
            count for (lever, _), count in categories.items() if lever != FALLBACK_LEVER
        )
        pending_by_month: dict[str, dict[str, int]] = {}
        for incident in inputs["incidents"]:
            key = incident["id"]
            if key in current[mode]:
                continue
            month = incident["date"][:7]
            pending = pending_by_month.setdefault(month, {"classification": 0, "linking": 0})
            pending["linking" if key in rows else "classification"] += 1
        comment_total = inputs.get("comment_total")
        comment_pending = inputs.get("comment_pending", 0)
        ready = bool(
            total
            and not comment_pending
            and all(len(current[mode]) == total for mode in inputs["modes"])
        )
        reason = (
            f"Faltan {comment_pending} comentarios interpretables por clasificar en el ámbito de vinculación."
            if comment_pending
            else (
                "No hay incidencias Helix elegibles en el ámbito seleccionado."
                if not total
                else (
                    "Clasifica primero todas las incidencias Helix de la lente activa."
                    if len(rows) < total
                    else (
                        "Evalúa los vínculos pendientes desde Análisis con LLM."
                        if not ready
                        else ""
                    )
                )
            )
        )
        return {
            "analysis_horizon": inputs["analysis_horizon"],
            "comment_total": comment_total,
            "comment_pending": comment_pending,
            "excluded_without_temporal_pair": inputs.get("excluded_without_temporal_pair", 0),
            "reason": reason,
            "mode": mode,
            "taxonomy_fingerprint": taxonomy_fingerprint(inputs["taxonomies"][mode]),
            "total": total,
            "received": len(rows),
            "classified": classified,
            "multiple": sum(bool(row.get("secondary_classifications")) for row in rows.values()),
            "unassigned": len(rows) - classified,
            "coverage": classified / total if total else 0,
            "categories": [
                {"lever": lever, "sublever": sub, "count": count}
                for (lever, sub), count in categories.most_common()
            ],
            "taxonomies": counts,
            "pending": sum(item["pending"] for item in counts.values()),
            "link_received": len(current[mode]),
            "pending_by_month": [
                {"month": month, **counts} for month, counts in sorted(pending_by_month.items())
            ],
            "link_pending": sum(
                len(set(classifications[mode]) - set(current[mode])) for mode in inputs["modes"]
            ),
            "ready": ready,
        }

    def export(
        self,
        context: UploadContext,
        inputs: dict[str, Any],
        *,
        reevaluate: bool = False,
        categories_only: bool = False,
        links_only: bool = False,
    ) -> dict[str, Any]:
        for mode in inputs["modes"]:
            self.taxonomy.guard_export(context, mode)
        categories = self.classifications(context, inputs)
        category_only = bool(
            categories_only or inputs.get("category_only") or inputs.get("comment_pending")
        )
        if links_only and (
            category_only
            or any(len(categories[mode]) != len(inputs["incidents"]) for mode in inputs["modes"])
        ):
            raise ValueError(
                "Completa la clasificación de comentarios e incidencias del ámbito antes de vincular."
            )
        if category_only and reevaluate:
            raise ValueError("No se pueden reevaluar vínculos en una exportación de categorías.")
        known = self.current(context, inputs, categories=categories) if not category_only else {}
        pending = []
        for row in inputs["incidents"]:
            modes = [
                mode
                for mode in inputs["modes"]
                if (
                    row["id"] not in categories[mode]
                    if category_only
                    else (
                        row["id"] in categories[mode]
                        if reevaluate
                        else row["id"] not in known[mode]
                    )
                )
            ]
            if modes:
                pending.append({**row, "pending_taxonomies": modes})
        if not pending:
            return {"saved_paths": [], "saved_directory": None, "batches": 0, "pending": 0}
        job_id = uuid.uuid4().hex
        catalogs = {
            mode: category_catalog(catalog) for mode, catalog in inputs["taxonomies"].items()
        }
        category_ids = {
            mode: {(pair["lever"], pair["sublever"]): key for key, pair in catalog.items()}
            for mode, catalog in catalogs.items()
        }
        mode = inputs["modes"][0]
        comments = {row["id"]: row for row in inputs["comments"]}
        candidates: dict[str, list[dict[str, Any]]] = {}
        pending_ids = {row["id"] for row in pending}
        pending_frame = inputs["incident_frame"].loc[
            inputs["incident_frame"]["Incident Number"].astype(str).isin(pending_ids)
        ]
        if categories[mode]:
            pending_frame = pending_frame.assign(
                Palanca=pending_frame["Incident Number"].map(
                    lambda key: categories[mode].get(str(key), {}).get("lever", "")
                ),
                Subpalanca=pending_frame["Incident Number"].map(
                    lambda key: categories[mode].get(str(key), {}).get("sublever", "")
                ),
            )
        retrieved = (
            pd.DataFrame()
            if category_only
            else retrieve_incident_candidates(
                inputs.get("link_frame", inputs["frame"]),
                pending_frame,
                max_days_apart=inputs["analysis_horizon"]["max_days_apart"],
            )
        )
        for link in retrieved.itertuples(index=False):
            row = comments[link.nps_id]
            primary = category_ids[mode].get(
                (row["taxonomies"][mode]["lever"], row["taxonomies"][mode]["sublever"])
            )
            if primary is None or catalogs[mode][primary]["lever"] == FALLBACK_LEVER:
                continue
            candidates.setdefault(str(link.incident_id), []).append(
                {
                    "id": row["id"],
                    "Comment": row["Comment"],
                    "primary": primary,
                    "text_similarity": float(str(link.text_similarity)),
                    "secondary": [
                        category_ids[mode][(pair["lever"], pair["sublever"])]
                        for pair in row["secondary_classifications"]
                    ],
                }
            )
        for row in pending:
            row["candidates"] = candidates.get(row["id"], [])
            category = categories[mode].get(row["id"])
            if category is not None:
                row["classification"] = {
                    "primary": category_ids[mode].get((category["lever"], category["sublever"])),
                    "secondary": [
                        category_ids[mode][(pair["lever"], pair["sublever"])]
                        for pair in category["secondary_classifications"]
                    ],
                }
        diagnostic = {
            "classification_signature": inputs["frame"].attrs.get("classification_signature", ""),
            **evaluation_diagnostic(
                eligible=int(retrieved.attrs.get("eligible_incidents", len(pending))),
                candidate_count=sum(len(row["candidates"]) for row in pending),
                with_candidates=sum(bool(row["candidates"]) for row in pending),
                reason=(
                    "classification_pending"
                    if category_only or inputs["frame"].attrs.get("classification_pending")
                    else "evaluation_pending" if candidates else "no_candidates"
                ),
            ),
        }
        batches = bounded_batches(
            pending,
            "incidents",
            max_rows=HELIX_CLASSIFICATION_BATCH_ROWS,
            target_bytes=CLASSIFICATION_TARGET_BYTES,
            max_candidates=HELIX_BATCH_CANDIDATES,
        )
        manifest = {
            "scope": inputs["scope"],
            "analysis_horizon": inputs["analysis_horizon"],
            "schema_version": HELIX_SCHEMA,
            "instructions_version": HELIX_INSTRUCTIONS_VERSION,
            "reevaluate": reevaluate,
            "category_only": category_only,
            "taxonomies_sha256": digest(catalogs),
            "taxonomy_fingerprint": taxonomy_fingerprint(inputs["taxonomies"][mode]),
            "taxonomy_mode": mode,
            "job_id": job_id,
            "stage": "helix",
            "taxonomy_scopes": inputs["scopes"],
            "classification_scopes": inputs["classification_scopes"],
            "linking_diagnostics": diagnostic,
            "batches": [
                {"id": key, "count": len(rows), "sha256": digest({"incidents": rows})}
                for key, rows in batches.items()
            ],
        }
        shared: dict[str, Any] = {"taxonomies.json": catalogs}
        result = write_classification_zips(
            self.downloads,
            "incidencias_helix",
            manifest,
            batches,
            shared,
            "incidents",
        )
        candidate_ids = {candidate["id"] for row in pending for candidate in row["candidates"]}
        job = {
            "stage": "helix",
            "manifest": manifest,
            "batches": batches,
            "taxonomies": inputs["taxonomies"],
            "comments": {key: comments[key] for key in candidate_ids},
            "comment_total": inputs.get("comment_total"),
            "comment_pending": inputs.get("comment_pending", 0),
            "category_only": category_only,
            "effective_scopes": {
                row["id"]: inputs["effective_scopes"][row["id"]]
                for row in pending
                if row["id"] in inputs.get("effective_scopes", {})
            },
        }
        with self.repository._connect() as db:
            db.execute(
                "INSERT INTO helix_exchange VALUES (?, ?, ?)",
                (job_id, context_key(context), encode(job).decode()),
            )
            db.execute(
                "DELETE FROM helix_exchange WHERE context=? AND json_extract(payload, '$.stage')='complete' "
                "AND id NOT IN (SELECT id FROM helix_exchange WHERE context=? "
                "AND json_extract(payload, '$.stage')='complete' ORDER BY rowid DESC LIMIT 3)",
                (context_key(context), context_key(context)),
            )
        return {**result, "pending": len(pending), "diagnostics": diagnostic}

    def import_response(
        self, context: UploadContext, inputs: dict[str, Any], content: bytes
    ) -> dict[str, Any]:
        if self.taxonomy.state(context).get("restored"):
            raise ValueError("Vuelve al dataset local para usar el intercambio Helix.")
        manifest, files = read_response(content, "helix")
        with self.repository._connect() as db:
            found = db.execute(
                "SELECT payload FROM helix_exchange WHERE id=? AND context=?",
                (manifest.get("job_id"), context_key(context)),
            ).fetchone()
        if not found:
            raise ValueError("El intercambio no pertenece a este dataset.")
        job = strict_json(found[0].encode())
        allowed_batches = validate_manifest(manifest, job["manifest"])
        mode = manifest["taxonomy_mode"]
        if mode not in MODES or mode not in job["taxonomies"]:
            raise ValueError("El job Helix no conserva una lente válida.")
        frozen_taxonomy = job["taxonomies"][mode]
        if manifest["taxonomy_fingerprint"] != taxonomy_fingerprint(frozen_taxonomy):
            raise ValueError("taxonomy_fingerprint incompatible con el job exportado.")
        expected_rows = [row for batch in job["batches"].values() for row in batch]
        source = {
            row["id"]: {
                key: value
                for key, value in row.items()
                if key not in {"pending_taxonomies", "candidates", "classification"}
            }
            for row in expected_rows
        }
        # Validate original IDs even when the user has since changed the horizon.
        original_frame = deduplicate_helix_incidents(inputs["all_incident_frame"])
        if "Incident Number" not in original_frame:
            original_frame = original_frame.assign(**{"Incident Number": ""})
        original_frame = original_frame.loc[
            original_frame["Incident Number"].astype(str).isin(source)
        ]
        current_source = {
            str(key): {
                "id": str(key),
                "description": text,
                "date": stamp.isoformat() if pd.notna(stamp) else "",
            }
            for key, text, stamp in zip(
                original_frame["Incident Number"],
                build_incident_text(original_frame),
                incident_creation_dates(original_frame),
                strict=False,
            )
        }
        comments = job["comments"]
        catalogs = {mode: category_catalog(frozen_taxonomy)}
        frozen_inputs = {
            "taxonomies": job["taxonomies"],
            "analysis_horizon": manifest["analysis_horizon"],
            "incidents": list(source.values()),
            "modes": [mode],
            "classification_scopes": manifest["classification_scopes"],
            "scopes": manifest["taxonomy_scopes"],
            "comment_total": job.get("comment_total"),
            "comment_pending": job.get("comment_pending", 0),
            "effective_scopes": job.get("effective_scopes", {}),
            "legacy_compatible": not job.get("category_only", False),
        }
        validated: dict[tuple[str, str], dict[str, Any]] = {}
        if not files:
            raise ValueError("No hay lotes de respuesta.")
        for name, payload in files.items():
            key = name.removeprefix("results/").removesuffix(".json")
            if name != f"results/{key}.json" or key not in allowed_batches:
                raise ValueError("Lote de respuesta desconocido.")
            response = validate_payload(IncidentResponse, normalize_helix_payload(payload), name)
            expected = job["batches"][key]
            if [row.id for row in response.classifications] != [row["id"] for row in expected]:
                raise ValueError("IDs u orden de incidencias incorrectos.")
            for row, original in zip(response.classifications, expected, strict=False):
                if source.get(row.id) != {
                    k: v
                    for k, v in original.items()
                    if k not in {"pending_taxonomies", "candidates", "classification"}
                }:
                    raise ValueError("Las incidencias han cambiado; exporta de nuevo.")
                if "classification" in original and original["classification"] != {
                    "primary": row.primary,
                    "secondary": row.secondary,
                }:
                    raise ValueError(
                        "La clasificación de incidencia ya existe; conserva sus categorías y evalúa solo vínculos."
                    )
                expanded = row.expand(catalogs[mode])
                primary = expanded["primary_classification"]
                supplied = {candidate["id"] for candidate in original["candidates"]}
                if job.get("category_only", False) and row.links:
                    raise ValueError("El ZIP de solo clasificación no admite vínculos.")
                if len({link.nps_id for link in row.links}) != len(row.links):
                    raise ValueError("Vínculos NPS duplicados.")
                for link in row.links:
                    if link.same_task is not True or link.same_symptom is not True:
                        raise ValueError("Un vínculo requiere same_task=true y same_symptom=true.")
                    comment = comments.get(link.nps_id)
                    if not comment or link.nps_id not in supplied:
                        raise ValueError(
                            "Vínculo a comentario desconocido o no candidato de esta incidencia."
                        )
                    if row.primary is None:
                        raise ValueError("Una incidencia sin clasificación no admite vínculos.")
                    if not temporal_mask(
                        comment["date"],
                        original["date"],
                        manifest["analysis_horizon"]["max_days_apart"],
                    ):
                        raise ValueError("Vínculo fuera de la ventana temporal por pareja.")
                    validate_quote(link.incident_quote, original["description"])
                    validate_quote(link.comment_quote, comment["Comment"])
                    if primary["lever"] == "Sin clasificación temática":
                        raise ValueError("Las categorías de reserva no justifican vínculos NPS.")
                validated[(mode, row.id)] = {
                    "classified_at": datetime.now(timezone.utc).isoformat(),
                    "instructions_version": HELIX_INSTRUCTIONS_VERSION,
                    "taxonomy_fingerprint": manifest["taxonomy_fingerprint"],
                    **primary,
                    "secondary_classifications": expanded["secondary_classifications"],
                    "candidates": {
                        candidate["id"]: candidate["text_similarity"]
                        for candidate in original["candidates"]
                    },
                    "links": [link.model_dump() for link in row.links],
                }
        accepted = category_saved = stale = unchanged = 0
        with self.repository._connect() as db:
            # Concurrent imports must merge against the latest committed categories,
            # link decisions and set of already processed incident IDs.
            db.execute("BEGIN IMMEDIATE")
            live_job = db.execute(
                "SELECT payload FROM helix_exchange WHERE id=? AND context=?",
                (manifest["job_id"], context_key(context)),
            ).fetchone()
            if live_job is None:
                raise ValueError("El intercambio Helix ya no está disponible.")
            job = strict_json(live_job[0].encode())
            processed = set(job.get("processed", []))
            categories = self.classifications(context, frozen_inputs)
            existing = self.current(context, frozen_inputs, categories=categories)
            decisions: dict[tuple[str, str], tuple[Any, ...]] = {}
            for mode in frozen_inputs["modes"]:
                candidates = {
                    **categories[mode],
                    **{key: value for (lens, key), value in validated.items() if lens == mode},
                }
                for key, value in candidates.items():
                    incident = source[key]
                    identity = (mode, incident["description"])
                    decision = (
                        value["lever"],
                        value["sublever"],
                        tuple(
                            sorted(
                                (pair["lever"], pair["sublever"])
                                for pair in value["secondary_classifications"]
                            )
                        ),
                    )
                    if identity in decisions and decisions[identity] != decision:
                        raise ValueError(
                            "Narrativas idénticas tienen categorías diferentes entre lotes. Revisa el criterio; no se importó nada."
                        )
                    decisions[identity] = decision
            for (mode, key), value in validated.items():
                live = current_source.get(key)
                original = source[key]
                if live is None or live["description"] != original["description"]:
                    stale += 1
                    processed.add(key)
                    continue
                category = {k: v for k, v in value.items() if k not in {"links", "candidates"}}
                previous = categories[mode].get(key)
                if previous is not None:
                    category["classified_at"] = previous["classified_at"]
                    if category != previous:
                        raise ValueError(
                            "Una incidencia ya tiene una respuesta diferente para esa taxonomía."
                        )
                links = {k: value[k] for k in ("links", "candidates")}
                links["linking_version"] = HELIX_INSTRUCTIONS_VERSION
                combined = {**category, **links}
                link_applicable = live == original and not job.get("category_only", False)
                if (
                    link_applicable
                    and key in existing[mode]
                    and combined != existing[mode][key]
                    and not manifest.get("reevaluate")
                ):
                    raise ValueError(
                        "Una incidencia ya tiene una respuesta diferente para esa taxonomía."
                    )
                db.execute(
                    "INSERT OR REPLACE INTO helix_incident_categories VALUES (?, ?, ?, ?, ?)",
                    (
                        context_key(context),
                        manifest["classification_scopes"][mode],
                        key,
                        incident_classification_fingerprint(source[key]),
                        encode(category).decode(),
                    ),
                )
                if link_applicable:
                    if combined == existing[mode].get(key):
                        unchanged += 1
                    else:
                        db.execute(
                            "INSERT OR REPLACE INTO helix_incident_links VALUES (?, ?, ?, ?, ?)",
                            (
                                context_key(context),
                                job.get("effective_scopes", {}).get(
                                    key, manifest["taxonomy_scopes"][mode]
                                ),
                                key,
                                digest([category, source[key]]),
                                encode(links).decode(),
                            ),
                        )
                        accepted += 1
                else:
                    category_saved += 1
                processed.add(key)
            if set(source).issubset(set(existing[mode]) | processed):
                job["stage"] = "complete"
            job["processed"] = sorted(processed)
            db.execute(
                "UPDATE helix_exchange SET payload=? WHERE id=?",
                (encode(job).decode(), manifest["job_id"]),
            )
        return {
            **self.status(context, frozen_inputs),
            "import_summary": {
                "evaluations_saved": accepted,
                "categories_only": category_saved,
                "stale": stale,
                "unchanged": unchanged,
            },
        }

    def links(
        self,
        context: UploadContext,
        inputs: dict[str, Any],
        focus: pd.DataFrame,
        incidents: pd.DataFrame,
        *,
        max_days_apart: int = LINK_MAX_DAYS_APART,
        current: dict[str, Any] | None = None,
    ) -> pd.DataFrame:
        mode = inputs["modes"][0]
        current = self.current(context, inputs)[mode] if current is None else current
        incident_ids = set(incidents["Incident Number"].astype(str))
        if inputs.get("comment_pending") or not incident_ids or not incident_ids.issubset(current):
            raise ValueError(
                "Importa la respuesta Helix completa para la lente activa antes de usar vinculación semántica LLM."
            )
        response_ids = analytical_response_ids(focus)
        nps_topics = dict(zip(response_ids, build_nps_topic(focus), strict=False))
        nps_dates = dict(
            zip(
                response_ids,
                pd.to_datetime(
                    focus.get("Fecha", pd.Series(index=focus.index, dtype="datetime64[ns]")),
                    errors="coerce",
                    format="mixed",
                    utc=True,
                ),
                strict=False,
            )
        )
        incident_dates = dict(
            zip(
                incidents["Incident Number"].astype(str),
                incident_creation_dates(incidents),
                strict=False,
            )
        )
        # Evaluate the bounded candidate set once, not once per candidate and again
        # per accepted link. The common policy remains the only temporal predicate.
        candidate_pairs = pd.DataFrame.from_records(
            (
                (key, comment)
                for key in incident_ids
                for comment in current[key]["candidates"]
                if comment in nps_topics
            ),
            columns=["incident_id", "nps_id"],
        )
        temporal = temporal_mask(
            candidate_pairs["nps_id"].map(nps_dates),
            candidate_pairs["incident_id"].map(incident_dates),
            max_days_apart,
        )
        candidate_pairs = candidate_pairs.loc[temporal]
        eligible_pairs = set(candidate_pairs.itertuples(index=False, name=None))
        rows = [
            {
                "nps_id": link["nps_id"],
                "incident_id": key,
                "text_similarity": row["candidates"][link["nps_id"]],
                "semantic_confidence": link["confidence"],
                "comment_quote": link["comment_quote"],
                "incident_quote": link["incident_quote"],
                "same_task": link.get("same_task", False),
                "same_symptom": link.get("same_symptom", False),
                "affected_task": link.get("affected_task", ""),
                "observed_symptom": link.get("observed_symptom", ""),
                "causal_engine": "llm",
                "causal_window_days": max_days_apart,
                "nps_topic": nps_topics[link["nps_id"]],
                "incident_topic": " · ".join(
                    pair["lever"] + " > " + pair["sublever"]
                    for pair in [row, *row.get("secondary_classifications", [])]
                ),
            }
            for key, row in current.items()
            if key in incident_ids
            for link in row["links"]
            if (key, link["nps_id"]) in eligible_pairs
        ]
        result = pd.DataFrame(
            rows,
            columns=[
                "nps_id",
                "incident_id",
                "text_similarity",
                "nps_topic",
                "incident_topic",
                "semantic_confidence",
                "comment_quote",
                "incident_quote",
                "same_task",
                "same_symptom",
                "affected_task",
                "observed_symptom",
                "causal_engine",
                "causal_window_days",
            ],
        )

        result.attrs = cast(
            Any,
            {
                **result.attrs,
                **evaluation_diagnostic(
                    eligible=len(incident_ids),
                    candidate_count=len(eligible_pairs),
                    with_candidates=int(candidate_pairs["incident_id"].nunique()),
                    matches=len(result),
                    reason=(
                        "classification_pending"
                        if inputs["frame"].attrs.get("classification_pending")
                        else ""
                    ),
                ),
            },
        )
        return result
