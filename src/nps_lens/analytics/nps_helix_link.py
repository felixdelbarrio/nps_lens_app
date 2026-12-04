from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Callable, Tuple

import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer, strip_accents_unicode

from nps_lens.analytics.linking_policy import (
    LINK_CONTEXT_TERMS,
    LINK_EVIDENCE_CHUNK_SIZE,
    LINK_MAX_DAYS_APART,
    LINK_MAX_FEATURES,
    LINK_MIN_SHARED_TERMS,
    LINK_MIN_SIMILARITY,
    LINK_TOP_K_PER_INCIDENT,
    evaluation_diagnostic,
    normalize_text_similarity,
    temporal_mask,
    temporal_scope_mask,
)
from nps_lens.analytics.signal_quality import is_reserve_category
from nps_lens.analytics.text_mining import STOPWORDS_ES, preprocess_text
from nps_lens.core.nps_math import focus_mask, normalize_focus_group, valid_nps_scores
from nps_lens.domain.comment_text import is_content_placeholder
from nps_lens.domain.normalization import semantic_series
from nps_lens.domain.record_identity import analytical_response_ids
from nps_lens.ingest.helix_dates import incident_creation_dates


def build_nps_topic(df: pd.DataFrame) -> pd.Series:
    parts = [
        semantic_series(df.get(column, pd.Series("", index=df.index)))
        for column in ("Palanca", "Subpalanca")
    ]
    return (parts[0] + " > " + parts[1]).str.strip().str.replace(r"^>\s*|\s*>$", "", regex=True)


def _ordered_cols_ci(df: pd.DataFrame, candidates: list[str]) -> list[str]:
    lower_map = {str(c).strip().lower(): str(c) for c in df.columns}
    out: list[str] = []
    seen: set[str] = set()
    for cand in candidates:
        hit = lower_map.get(str(cand).strip().lower())
        if not hit:
            continue
        key = hit.strip().lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(hit)
    return out


def _txt_series(df: pd.DataFrame, col: str) -> pd.Series:
    if not col or col not in df.columns:
        return pd.Series([""] * len(df), index=df.index)
    return semantic_series(df[col])


def build_incident_display_text(df: pd.DataFrame) -> pd.Series:
    """Best descriptive text for a Helix incident (prefer detailed narrative)."""

    preferred = _ordered_cols_ci(
        df,
        [
            "Detailed Description",
            "Detailed Decription",  # common export typo
            "bbva_detaileddescription",
            "description",
            "Descripción",
            "Short Description",
            "bbva_shortdescription",
            "summary",
        ],
    )
    if not preferred:
        return pd.Series([""] * len(df), index=df.index)

    stacked = pd.concat([_txt_series(df, col) for col in preferred], axis=1)
    arr = stacked.to_numpy(dtype=object)
    if arr.size == 0:
        return pd.Series([""] * len(df), index=df.index)
    non_empty = arr != ""
    first_idx = non_empty.argmax(axis=1)
    has_any = non_empty.any(axis=1)
    vals = np.full(len(stacked), "", dtype=object)
    rows = np.arange(len(stacked))
    vals[has_any] = arr[rows[has_any], first_idx[has_any]]
    display = pd.Series(vals, index=df.index)
    return display.astype(str).str.replace(r"\s+", " ", regex=True).str.strip()


def build_incident_topic(df: pd.DataFrame) -> pd.Series:
    base = pd.Series("", index=df.index, dtype="string")
    for column in _ordered_cols_ci(
        df, [f"Product Categorization Tier {tier}" for tier in (1, 2, 3)]
    ):
        part = _txt_series(df, column)
        base = base + (" > " + part).where(base.ne("") & part.ne(""), part)
    for column in _ordered_cols_ci(
        df,
        [
            "BBVA_SourceServiceN2",
            "BBVA_SourceServiceN1",
            "SourceService",
            "service",
            "summary",
            "Description",
        ],
    ):
        base = base.mask(base.eq(""), _txt_series(df, column))
    return base.mask(base.eq(""), build_incident_display_text(df))


def build_nps_text(df: pd.DataFrame) -> pd.Series:
    # Taxonomy describes the response; it is not evidence supplied by the customer.
    return _txt_series(df, "Comment")


def nps_narrative_mask(df: pd.DataFrame) -> pd.Series:
    text = build_nps_text(df)
    return text.str.contains(r"[^\W\d_]", regex=True, na=False) & ~text.map(is_content_placeholder)


def missing_link_classification(df: pd.DataFrame) -> pd.Series:
    """Only interpretable observations can require a category for semantic linking."""
    return nps_narrative_mask(df) & (
        _txt_series(df, "Palanca").eq("") | _txt_series(df, "Subpalanca").eq("")
    )


def nps_matchable_mask(df: pd.DataFrame) -> pd.Series:
    if df.attrs.get("classification_pending"):
        return pd.Series(False, index=df.index)
    return nps_narrative_mask(df) & ~build_nps_topic(df).map(is_reserve_category)


_DETAIL_LABEL = re.compile(
    r"(?im)^[ \t]*(?:[-*•][ \t]*)?(?:\d+[.)][ \t]*)?([^:\n]{2,65})[ \t]*:[ \t]*"
)
_ADMIN_LABEL = re.compile(
    r"^(?:nombre|apellido|tel[eé]fono|email|e-mail|correo|dni|cuit|legajo|"
    r"contacto|adjuntos|canal|producto|categor[ií]a(?: de producto)?|routing|categorization|asignado a|assigned group|"
    r"owner support company|servicio origen|source service|prioridad|priority)$",
    re.IGNORECASE,
)

_NARRATIVE_LABEL = re.compile(
    r"^(?:s[ií]ntoma|impacto|error|causa|resoluci[oó]n|soluci[oó]n|descripci[oó]n|problema|symptom|impact|resolution|description|cause)$",
    re.IGNORECASE,
)


def _detail_signal(text: str) -> str:
    labels = list(_DETAIL_LABEL.finditer(text))
    if not labels:
        return text
    parts = [text[: labels[0].start()].strip()]
    for index, match in enumerate(labels):
        if not _ADMIN_LABEL.fullmatch(match.group(1).strip()):
            end = labels[index + 1].start() if index + 1 < len(labels) else len(text)
            # Unknown labels may themselves contain a negation or correction.
            start = (
                match.end() if _NARRATIVE_LABEL.fullmatch(match.group(1).strip()) else match.start()
            )
            parts.append(text[start:end].strip())
    return " ".join(part for part in parts if part)


def build_incident_text(df: pd.DataFrame) -> pd.Series:
    """Narrative evidence without administrative template fields or repeated values."""
    fields = [
        "Detailed Description",
        "Detailed Decription",
        "bbva_detaileddescription",
        "Descripción",
        "BBVA_ExecutiveDescription",
        "BBVA_FinalImpact",
        "BBVA_RootCauseMain",
        "BBVA_RootCause1",
        "BBVA_RootCauseExecutive",
        "Resolution",
        "Description",
        "Short Description",
        "summary",
    ]
    compact = pd.Series("", index=df.index, dtype="string")
    seen = []
    for name in fields:
        for column in _ordered_cols_ci(df, [name]):
            part = _txt_series(df, column)
            if name in {
                "Detailed Description",
                "Detailed Decription",
                "bbva_detaileddescription",
                "Descripción",
            }:
                # Parse each distinct template once, retaining labelled narrative only.
                lookup = {value: _detail_signal(value) for value in part.unique()}
                part = part.map(lookup).astype("string")
            part = (
                part.str.replace(r"<[^>]+>", " ", regex=True)
                .str.replace(r"https?://\S+|www\.\S+", " ", regex=True)
                .str.replace(r"\b(?:INC|WO|REQ)\d{5,}\b", " ", regex=True)
                .str.replace(r"\s+", " ", regex=True)
                .str.strip()
            )
            if name in {"Description", "Short Description", "summary"}:
                part = part.mask(compact.str.strip().ne(""), "")
            key = part.str.casefold()
            duplicate = pd.Series(False, index=df.index)
            for previous in seen:
                duplicate |= key.eq(previous)
            seen.append(key)
            compact = compact + " " + part.mask(duplicate, "")
    return compact.str.replace(r"\s+", " ", regex=True).str.strip()


_PLACEHOLDER_INCIDENT_RE = re.compile(
    r"\b(?:ejemplo|example|dummy|placeholder|lorem\s+ipsum)\b",
    flags=re.IGNORECASE,
)
_WORD_RE = re.compile(r"[a-záéíóúüñ]{3,}", flags=re.IGNORECASE)


def _incident_link_quality_columns(df: pd.DataFrame) -> tuple[pd.Series, pd.Series]:
    semantic_text = df.get("_incident_semantic_text")
    if semantic_text is None:
        semantic_text = build_incident_text(df)
    display_text = build_incident_display_text(df)
    title_columns = _ordered_cols_ci(df, ["Description", "summary", "Short Description"])
    description = _txt_series(df, title_columns[0] if title_columns else "")
    words = semantic_text.str.findall(_WORD_RE).str.join(" ")
    informative = words.str.count(r"\b[^\W\d_]*[aeiouáéíóúü][^\W\d_]*\b", flags=re.IGNORECASE)
    placeholder = (description + " " + display_text).str.contains(_PLACEHOLDER_INCIDENT_RE)
    empty = semantic_text.eq("") | informative.eq(0)
    synthetic = placeholder & informative.le(4)
    reasons = pd.Series("", index=df.index, dtype="string")
    reasons.loc[empty] = "Texto operativo vacío o no interpretable"
    reasons.loc[synthetic] = "Registro de ejemplo o placeholder"
    return ~(empty | synthetic), reasons


def annotate_incident_link_quality(df: pd.DataFrame) -> pd.DataFrame:
    """Annotate whether each incident has enough real narrative for causal matching.

    The source row remains available for audit in the Helix dataset. Only synthetic,
    placeholder or effectively empty narratives are kept out of semantic linking.
    """

    out = df.copy(deep=False)
    out["_incident_semantic_text"] = build_incident_text(df)
    eligible, reasons = _incident_link_quality_columns(out)
    out["Causal Match Eligible"] = eligible
    out["Causal Exclusion Reason"] = reasons
    return out


def filter_linkable_incidents(df: pd.DataFrame) -> pd.DataFrame:
    """Return only incidents suitable for semantic causal analysis."""

    if "Causal Match Eligible" in df.columns:
        eligible = df["Causal Match Eligible"].fillna(False).astype(bool)
        return df.loc[eligible].copy()
    annotated = annotate_incident_link_quality(df)
    return annotated.loc[annotated["Causal Match Eligible"]].copy()


@dataclass(frozen=True)
class EvidenceLink:
    nps_id: str
    incident_id: str
    text_similarity: float
    nps_topic: str
    incident_topic: str
    matched_terms: tuple[str, ...] = ()
    semantic_confidence: float | None = None


def _safe_id(series: pd.Series) -> pd.Series:
    return series.astype(str).fillna("").replace({"nan": ""})


def _link_corpus(
    nps_detractors: pd.DataFrame, helix_incidents: pd.DataFrame, max_days_apart: int
) -> tuple[pd.DataFrame, pd.DataFrame, list[str], pd.Series, int]:
    """Prepare the same eligible population and narratives for both engines."""
    nps_text = build_nps_text(nps_detractors)
    matchable = nps_matchable_mask(nps_detractors)
    nps = nps_detractors.loc[matchable].copy()
    nps_text = nps_text.loc[matchable].map(preprocess_text)
    helix = filter_linkable_incidents(helix_incidents)
    eligible = len(helix)

    nps["nps_id"] = analytical_response_ids(nps)
    helix["incident_id"] = _safe_id(
        helix.get(
            "Incident Number",
            helix.get("ID de la Incidencia", pd.Series(helix.index, index=helix.index)),
        )
    )
    nps["nps_date"] = (
        pd.to_datetime(
            nps.get("Fecha", pd.Series([pd.NaT] * len(nps), index=nps.index)),
            errors="coerce",
            format="mixed",
            utc=True,
        )
        .dt.normalize()
        .dt.tz_localize(None)
    )
    helix["incident_date"] = incident_creation_dates(helix).dt.normalize()

    # Restrict the semantic search space before vectorisation.  Previously every incident in the
    # historical export competed for a period even when it could never pass the temporal policy.
    helix = helix.loc[temporal_scope_mask(nps["nps_date"], helix["incident_date"], max_days_apart)]

    nps["nps_topic"] = build_nps_topic(nps)
    helix["incident_topic"] = build_incident_topic(helix)

    helix_text = helix.get("_incident_semantic_text")
    if helix_text is None:
        helix_text = build_incident_text(helix)
    helix_text = helix_text.map(preprocess_text)
    corpus = nps_text.tolist() + helix_text.tolist()
    return nps, helix, corpus, helix_text, eligible


def _link_vectorizer(max_features: int) -> TfidfVectorizer:
    # Literal narrative evidence only. Character fragments inflated text_similarity on
    # unrelated words and accounted for most of the vectorizer's memory footprint.
    stopwords = sorted(
        {strip_accents_unicode(word) for word in STOPWORDS_ES}
        | {
            "error",
            "falla",
            "fallo",
            "problema",
            "incidencia",
            "incidente",
            "cliente",
            "clientes",
            "usuario",
            "usuarios",
            "sistema",
            "servicio",
            "bbva",
            "app",
            "aplicacion",
            "empresas",
            "empresa",
            "banca",
            "banco",
            "web",
            "portal",
            "puedo",
            "puede",
            "hacer",
            "realizar",
            "funciona",
            "funcionar",
            "tengo",
            "tiene",
            "tener",
            "hoy",
            "datos",
            "titulo",
            "descripcion",
            "pyme",
        }
    )
    word_vec = TfidfVectorizer(
        lowercase=True,
        strip_accents="unicode",
        sublinear_tf=True,
        max_features=max_features,
        ngram_range=(1, 2),
        min_df=1,
        token_pattern=r"(?u)\b[^\W\d_]{3,}\b",
        stop_words=stopwords,
        dtype=np.float32,
    )
    return word_vec


def rescore_evidence_pairs(
    links: pd.DataFrame,
    comments: pd.DataFrame,
    incidents: pd.DataFrame,
    *,
    max_days_apart: int = LINK_MAX_DAYS_APART,
    max_features: int = LINK_MAX_FEATURES,
) -> pd.DataFrame:
    """Recompute only evaluated pairs against the active corpus, not the export batch.

    Cached candidate scores remain provenance for the LLM exchange. IDF and vocabulary
    must be shared with the rules engine at analysis time. Paired sparse products are
    bounded; this does not repeat the top-k search or ask the LLM to classify again.
    """
    if links.empty:
        return links
    result = links.copy()
    result["text_similarity"] = np.nan
    nps, helix, corpus, _, _ = _link_corpus(comments, incidents, max_days_apart)
    if nps.empty or helix.empty:
        return result

    def positions(ids: pd.Series) -> pd.Series:
        valid = ids.ne("") & ~ids.duplicated(keep=False)
        return pd.Series(np.flatnonzero(valid), index=ids.loc[valid])

    comment_positions = result["nps_id"].map(positions(nps["nps_id"]))
    incident_positions = result["incident_id"].map(positions(helix["incident_id"]))
    valid = comment_positions.notna() & incident_positions.notna()
    if not valid.any():
        return result
    # No vocabulary is a measured absence of shared terms, not semantic confidence.
    vectorizer = _link_vectorizer(max_features)
    try:
        matrix = vectorizer.fit_transform(corpus).tocsr()
    except ValueError:
        result.loc[valid, "text_similarity"] = 0.0
        return result
    nps_rows = comment_positions.loc[valid].to_numpy(dtype=int)
    inc_rows = incident_positions.loc[valid].to_numpy(dtype=int) + len(nps)
    scores = np.empty(len(nps_rows), dtype=np.float32)
    for start in range(0, len(scores), LINK_EVIDENCE_CHUNK_SIZE):
        block = slice(start, start + LINK_EVIDENCE_CHUNK_SIZE)
        scores[block] = np.asarray(
            matrix[nps_rows[block]].multiply(matrix[inc_rows[block]]).sum(axis=1)
        ).ravel()
    result.loc[valid, "text_similarity"] = normalize_text_similarity(scores)
    return result


def retrieve_incident_candidates(
    nps_detractors: pd.DataFrame,
    helix_incidents: pd.DataFrame,
    max_features: int = LINK_MAX_FEATURES,
    top_k_per_incident: int = LINK_TOP_K_PER_INCIDENT,
    evidence_chunk_size: int = LINK_EVIDENCE_CHUNK_SIZE,
    max_days_apart: int = LINK_MAX_DAYS_APART,
    acceptance: Callable[[np.ndarray, np.ndarray, np.ndarray], np.ndarray] | None = None,
) -> pd.DataFrame:
    """Shared batched retrieval; acceptance is optional and runs after candidate ordering."""

    empty = pd.DataFrame(columns=EvidenceLink.__dataclass_fields__)
    empty.attrs.update(
        evaluation_diagnostic(
            eligible=len(helix_incidents),
            reason=(
                "classification_pending"
                if nps_detractors.attrs.get("classification_pending")
                else "no_candidates"
            ),
        )
    )
    empty.attrs["classification_signature"] = nps_detractors.attrs.get(
        "classification_signature", ""
    )
    if nps_detractors.attrs.get("classification_pending"):
        return empty
    if nps_detractors.empty or helix_incidents.empty:
        return empty

    nps, helix, corpus, helix_text, eligible = _link_corpus(
        nps_detractors, helix_incidents, max_days_apart
    )
    empty.attrs.update(evaluation_diagnostic(eligible=eligible))
    if nps.empty or helix.empty:
        return empty
    word_vec = _link_vectorizer(max_features)
    try:
        word_matrix = word_vec.fit_transform(corpus)
    except ValueError:
        # Empty vocabulary after cleaning
        return empty

    split = len(nps)
    word_nps, word_inc = word_matrix[:split], word_matrix[split:]
    incident_ids = helix["incident_id"].to_numpy()
    incident_topics = helix["incident_topic"].to_numpy()
    incident_dates = helix["incident_date"].to_numpy(dtype="datetime64[ns]")
    # Evidence links: incident -> top detractor comments with sparse/chunked text_similarity.
    nps_ids = nps["nps_id"].to_numpy(dtype=str)
    nps_topics = nps["nps_topic"].to_numpy()
    nps_dates = nps["nps_date"].to_numpy(dtype="datetime64[ns]")

    if acceptance is None:
        # Context expansion shares the narrative vectorisation above. Taxonomy groups and
        # a date index are built once; each incident only visits its temporal window.
        topic_groups: dict[str, int] = {topic: i for i, topic in enumerate(sorted(set(nps_topics)))}
        topic_codes = np.array([topic_groups[topic] for topic in nps_topics])
        topic_terms = [set(preprocess_text(topic).split()) for topic in topic_groups]
        incident_context = (
            (
                build_nps_topic(helix).replace("", pd.NA).fillna(helix["incident_topic"])
                if {"Palanca", "Subpalanca"}.issubset(helix.columns)
                else helix["incident_topic"]
            )
            .map(preprocess_text)
            .tolist()
        )
        date_order = np.argsort(nps_dates)
        sorted_dates = nps_dates[date_order]

    word_features = word_vec.get_feature_names_out()
    if acceptance is not None:
        unigram_columns = np.flatnonzero(np.char.find(word_features.astype(str), " ") < 0)
        incidence = word_inc[:, unigram_columns].astype(bool).astype(np.int32)
        responses = word_nps[:, unigram_columns].astype(bool).astype(np.int32)
        specific_columns = [
            i
            for i, column in enumerate(unigram_columns)
            if word_features[column] not in LINK_CONTEXT_TERMS
        ]
        specific_incidence, specific_responses = (
            incidence[:, specific_columns],
            responses[:, specific_columns],
        )
    chunk = max(1, int(evidence_chunk_size))
    per_incident_k = max(1, int(top_k_per_incident))
    candidate_count = with_candidates = 0
    max_days = max(0, int(max_days_apart))
    delta = np.timedelta64(max_days, "D")
    # Fit the exact same global vocabulary/IDF above. Only restrict sparse products
    # to the union of possible comment days in a bounded chronological block.
    # Grouping by date avoids a whole-history union when incidents arrive unsorted.
    comment_days = nps_dates.astype("datetime64[D]")
    incident_days = incident_dates.astype("datetime64[D]")
    day_order = np.argsort(comment_days, kind="stable")
    sorted_days = comment_days[day_order]
    valid_incidents = np.flatnonzero(~np.isnat(incident_days))
    incident_order = valid_incidents[np.argsort(incident_days[valid_incidents], kind="stable")]
    by_incident: dict[int, list[EvidenceLink]] = {}
    for start in range(0, len(incident_order), chunk):
        incident_rows = incident_order[start : start + chunk]
        block_days = incident_days[incident_rows]
        first = np.searchsorted(sorted_days, block_days[0], side="left")
        last = np.searchsorted(sorted_days, block_days[-1] + delta, side="right")
        if first == last:
            continue
        full = last - first == len(nps)
        columns = day_order[first:last] if full else np.sort(day_order[first:last])
        nps_block = word_nps if full else word_nps[columns]
        sim_block = (word_inc[incident_rows] @ nps_block.T).tocsr()
        if acceptance is not None:
            response_block = responses if full else responses[columns]
            specific_block = specific_responses if full else specific_responses[columns]
            shared = (incidence[incident_rows] @ response_block.T).tocsr()
            specific = (specific_incidence[incident_rows] @ specific_block.T).tocsr()
        sim_block.eliminate_zeros()
        for bi, original_row in enumerate(incident_rows):
            inc_row = int(original_row)
            inc_id = str(incident_ids[inc_row])
            inc_topic = str(incident_topics[inc_row])
            inc_date = incident_dates[inc_row]
            row = sim_block.getrow(bi)
            candidate_idx = row.indices if full else columns[row.indices]
            candidate_vals = normalize_text_similarity(row.data)
            if acceptance is None:
                if np.isnat(inc_date):
                    eligible_idx = np.array([], dtype=int)
                else:
                    lo = np.searchsorted(sorted_dates, inc_date, side="left")
                    hi = np.searchsorted(sorted_dates, inc_date + delta, side="right")
                    eligible_idx = date_order[lo:hi]
                    eligible_idx = eligible_idx[
                        temporal_mask(nps_dates[eligible_idx], inc_date, max_days)
                    ]
                # Category compatibility is context, never an acceptance gate. For
                # unclassified incidents use explicit taxonomy terms in their narrative.
                context_terms = set(incident_context[inc_row].split()) | set(
                    helix_text.iloc[inc_row].split()
                )
                compatibility = np.array([len(terms & context_terms) for terms in topic_terms])
                distances = (
                    np.abs(nps_dates[eligible_idx] - inc_date)
                    .astype("timedelta64[D]")
                    .astype(float)
                )
                distances = np.nan_to_num(distances, nan=np.inf)
                contextual_order = np.lexsort(
                    (
                        nps_ids[eligible_idx],
                        distances,
                        -compatibility[topic_codes[eligible_idx]],
                    )
                )
                contextual = eligible_idx[contextual_order]
                # Reserve half the budget for contextual recall; lexical retrieval
                # cannot crowd out a compatible zero-overlap comment.
                lexical_valid = np.isin(candidate_idx, eligible_idx)
                lexical_idx, lexical_vals = (
                    candidate_idx[lexical_valid],
                    candidate_vals[lexical_valid],
                )
                lexical_order = np.lexsort((nps_ids[lexical_idx], -lexical_vals))
                chosen: list[int] = []
                chosen_set: set[int] = set()
                seen_text: set[str] = set()
                # Repeated verbatims cannot consume the entire semantic budget.
                for pool, limit in (
                    (lexical_idx[lexical_order], per_incident_k // 2),
                    (contextual, per_incident_k),
                ):
                    for candidate in pool:
                        if len(chosen) >= limit:
                            break
                        text = corpus[int(candidate)]
                        if candidate not in chosen_set and text not in seen_text:
                            chosen.append(int(candidate))
                            chosen_set.add(int(candidate))
                            seen_text.add(text)
                for candidate in contextual:
                    if len(chosen) >= per_incident_k:
                        break
                    if candidate not in chosen_set:
                        chosen.append(int(candidate))
                        chosen_set.add(int(candidate))
                scores = dict(zip(candidate_idx, candidate_vals, strict=False))
                candidate_idx = np.asarray(chosen, dtype=int)
                candidate_vals = np.array([scores.get(i, 0.0) for i in chosen], dtype=np.float32)
            valid = temporal_mask(nps_dates[candidate_idx], inc_date, max_days)
            candidate_idx, candidate_vals = candidate_idx[valid], candidate_vals[valid]
            if not len(candidate_idx):
                continue
            candidate_count += (
                len(candidate_idx) if acceptance else min(per_incident_k, len(candidate_idx))
            )
            with_candidates += 1
            order = np.lexsort((nps_ids[candidate_idx], -candidate_vals))
            idx, vals = candidate_idx[order], candidate_vals[order]
            if acceptance is not None:
                local_idx = idx if full else np.searchsorted(columns, idx)
                keep = acceptance(
                    vals,
                    shared.getrow(bi)[:, local_idx].toarray().ravel(),
                    specific.getrow(bi)[:, local_idx].toarray().ravel(),
                )
                idx, vals = idx[keep], vals[keep]
            idx, vals = idx[:per_incident_k], vals[:per_incident_k]
            for j, sim in zip(idx.tolist(), vals.tolist(), strict=False):
                s = float(sim)
                matched_terms = tuple(
                    sorted(
                        feature
                        for feature in word_features[
                            word_inc.getrow(inc_row).multiply(word_nps.getrow(int(j))).indices
                        ]
                        if " " not in feature
                    )
                )
                by_incident.setdefault(inc_row, []).append(
                    EvidenceLink(
                        nps_id=str(nps_ids[j]),
                        incident_id=inc_id,
                        text_similarity=s,
                        nps_topic=str(nps_topics[j]),
                        incident_topic=inc_topic,
                        matched_terms=matched_terms,
                    )
                )

    # Restore the original emission order before the existing global sort. This
    # preserves tie ordering/deduplication even when incidents were out of order.
    links_df = pd.DataFrame(
        [e.__dict__ for i in sorted(by_incident) for e in by_incident[i]],
        columns=EvidenceLink.__dataclass_fields__,
    )
    links_df = (
        links_df.sort_values("text_similarity", ascending=False)
        .drop_duplicates(["incident_id", "nps_id"])
        .reset_index(drop=True)
    )
    links_df.attrs.update(
        evaluation_diagnostic(
            eligible=len(helix),
            candidate_count=candidate_count,
            with_candidates=with_candidates,
            matches=len(links_df) if acceptance else 0,
            reason="evaluation_pending" if acceptance is None and candidate_count else "",
        )
    )
    links_df.attrs["classification_signature"] = nps_detractors.attrs.get(
        "classification_signature", ""
    )
    return links_df


def link_incidents_to_nps_topics(
    nps_detractors: pd.DataFrame,
    helix_incidents: pd.DataFrame,
    min_similarity: float = LINK_MIN_SIMILARITY,
    max_features: int = LINK_MAX_FEATURES,
    top_k_per_incident: int = LINK_TOP_K_PER_INCIDENT,
    evidence_chunk_size: int = LINK_EVIDENCE_CHUNK_SIZE,
    max_days_apart: int = LINK_MAX_DAYS_APART,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    def accept(similarities: np.ndarray, shared: np.ndarray, specific: np.ndarray) -> np.ndarray:
        return (similarities >= min_similarity) & (shared >= LINK_MIN_SHARED_TERMS) & (specific > 0)

    links = retrieve_incident_candidates(
        nps_detractors,
        helix_incidents,
        max_features=max_features,
        top_k_per_incident=top_k_per_incident,
        evidence_chunk_size=evidence_chunk_size,
        max_days_apart=max_days_apart,
        acceptance=accept,
    )
    assignments = links.drop_duplicates(["incident_id", "nps_topic"])[
        ["incident_id", "nps_topic", "text_similarity", "incident_topic"]
    ].reset_index(drop=True)
    return assignments, links


def _period_aggregates(
    nps_df: pd.DataFrame,
    helix_df: pd.DataFrame,
    incident_assignments: pd.DataFrame,
    date_col_nps: str = "Fecha",
    date_col_helix: str = "Fecha",
    focus_group: str = "detractor",
    *,
    frequency: str,
    include_topics: bool = True,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    nps = nps_df.copy()
    helix = helix_df.copy()

    nps[date_col_nps] = pd.to_datetime(nps[date_col_nps], errors="coerce")
    helix[date_col_helix] = (
        incident_creation_dates(helix)
        if date_col_helix == "Fecha"
        else pd.to_datetime(helix[date_col_helix], errors="coerce")
    )

    nps["NPS"] = valid_nps_scores(nps["NPS"])
    nps = nps.dropna(subset=[date_col_nps, "NPS"])
    helix = helix.dropna(subset=[date_col_helix])

    bucket = "week" if frequency == "W" else "date"
    for frame, column in ((nps, date_col_nps), (helix, date_col_helix)):
        frame[bucket] = frame[column].dt.to_period(frequency).dt.start_time

    group = normalize_focus_group(focus_group)
    nps["is_focus"] = focus_mask(nps, focus_group=group)

    overall_voc = (
        nps.groupby(bucket)
        .agg(
            responses=("NPS", "size"),
            focus_count=("is_focus", "sum"),
            nps_mean=("NPS", "mean"),
        )
        .reset_index()
    )
    overall_voc["focus_rate"] = overall_voc["focus_count"] / overall_voc["responses"].replace(
        {0: np.nan}
    )

    overall_helix = (
        helix.groupby(bucket).agg(incidents=("Incident Number", "nunique")).reset_index()
    )
    overall = pd.merge(overall_voc, overall_helix, on=bucket, how="outer").sort_values(bucket)

    overall[["responses", "focus_count", "incidents"]] = overall[
        ["responses", "focus_count", "incidents"]
    ].fillna(0)

    if not include_topics:
        return overall, pd.DataFrame()

    # By topic (NPS topics)
    nps["nps_topic"] = build_nps_topic(nps)
    by_topic_nps = (
        nps.groupby([bucket, "nps_topic"])
        .agg(
            responses=("NPS", "size"),
            focus_count=("is_focus", "sum"),
            nps_mean=("NPS", "mean"),
        )
        .reset_index()
    )
    by_topic_nps["focus_rate"] = by_topic_nps["focus_count"] / by_topic_nps["responses"].replace(
        {0: np.nan}
    )

    by_topic = by_topic_nps.copy()
    if not incident_assignments.empty:
        ia = incident_assignments.copy()
        # merge incident dates
        ia = ia.merge(
            helix[["Incident Number", bucket]]
            .drop_duplicates("Incident Number")
            .astype({"Incident Number": str}),
            left_on="incident_id",
            right_on="Incident Number",
            how="left",
        )
        by_topic_inc = (
            ia.groupby([bucket, "nps_topic"])
            .agg(incidents=("incident_id", "nunique"))
            .reset_index()
        )
        by_topic = by_topic.merge(by_topic_inc, on=[bucket, "nps_topic"], how="left")
    # Ensure incidents column exists even when there are no incident assignments.
    # NOTE: DataFrame.get("incidents", 0) returns an int when missing, which does not
    # support .fillna; hence this explicit branch.
    if "incidents" not in by_topic.columns:
        by_topic["incidents"] = 0
    else:
        by_topic["incidents"] = by_topic["incidents"].fillna(0)
    return overall, by_topic


def weekly_aggregates(
    nps_df: pd.DataFrame,
    helix_df: pd.DataFrame,
    incident_assignments: pd.DataFrame,
    date_col_nps: str = "Fecha",
    date_col_helix: str = "Fecha",
    focus_group: str = "detractor",
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    return _period_aggregates(
        nps_df,
        helix_df,
        incident_assignments,
        date_col_nps,
        date_col_helix,
        focus_group,
        frequency="W",
    )


def daily_aggregates(
    nps_df: pd.DataFrame,
    helix_df: pd.DataFrame,
    incident_assignments: pd.DataFrame,
    date_col_nps: str = "Fecha",
    date_col_helix: str = "Fecha",
    focus_group: str = "detractor",
    *,
    include_topics: bool = True,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    return _period_aggregates(
        nps_df,
        helix_df,
        incident_assignments,
        date_col_nps,
        date_col_helix,
        focus_group,
        frequency="D",
        include_topics=include_topics,
    )
