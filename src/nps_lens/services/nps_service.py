from __future__ import annotations

import hashlib
import logging
import re
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from uuid import uuid4

import pandas as pd

from nps_lens.domain.models import UploadAttempt, UploadContext
from nps_lens.domain.survey_scope import deletion_channel, ingest_scope_channel, survey_type
from nps_lens.ingest.base import ValidationIssue
from nps_lens.ingest.nps_thermal import PARSER_VERSION, read_nps_thermal_excel
from nps_lens.repositories.sqlite_repository import SqliteNpsRepository
from nps_lens.settings import Settings

_FILENAME_SANITIZER_RE = re.compile(r"[^A-Za-z0-9._-]+")


class NpsService:
    def __init__(self, repository: SqliteNpsRepository, settings: Settings) -> None:
        self.repository = repository
        self.settings = settings
        self.repository.migrate_source_identity(
            settings.data_dir / "uploads", settings.column_aliases_path
        )
        self.repository.migrate_owner_support_company_context()
        self.repository.migrate_survey_types()
        self.logger = logging.getLogger(__name__)
        repaired = self.repository.reconcile_processing_uploads()
        if repaired:
            self.logger.warning("Recovered stale processing uploads", extra={"count": repaired})

    def ingest_excel(
        self,
        *,
        filename: str,
        payload: bytes,
        context: UploadContext,
        sheet_name: Optional[str] = None,
        validate_company: bool = False,
        country_attested: bool = False,
    ) -> dict[str, object]:
        survey_type(context.survey_type)
        if context.survey_channel:
            context = replace(context, survey_channel=ingest_scope_channel(context.survey_type, context.survey_channel))
        upload_id = uuid4().hex
        uploaded_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        file_hash = hashlib.sha256(payload).hexdigest()
        completed_upload = self.repository.find_completed_upload(file_hash, context, sheet_name or "")
        if completed_upload is not None:
            previous_channel = str(completed_upload.get("load_channel", ""))
            if context.survey_type == "canal" and previous_channel and context.survey_channel and previous_channel != context.survey_channel:
                raise ValueError("El fichero ya está registrado en otro canal. No se puede reasignar mediante una carga duplicada.")
        stored_path = self._persist_upload_file(
            upload_id=upload_id, filename=filename, payload=payload
        )
        if completed_upload is not None:
            issue = ValidationIssue(
                level="WARN",
                code="duplicate_upload",
                message="El fichero ya había sido cargado previamente para este contexto. Se registra el intento, pero no se reinyestan registros.",
                details={
                    "file_hash": file_hash,
                    "existing_upload_id": completed_upload["upload_id"],
                    "replace_available": True,
                },
            )
            attempt = UploadAttempt(
                upload_id=upload_id,
                filename=Path(filename).name,
                file_hash=file_hash,
                uploaded_at=uploaded_at,
                parser_version=PARSER_VERSION,
                sheet_name=sheet_name or "",
                context=context,
                status="duplicate_upload",
                total_rows=0,
                normalized_rows=0,
                inserted_rows=0,
                updated_rows=0,
                duplicate_in_file_rows=0,
                duplicate_historical_rows=0,
                issues=[issue],
            )
            self.repository.persist_upload_attempt(attempt)
            return self._serialize_attempt(attempt)

        return self._process_stored_upload(
            upload_id=upload_id,
            filename=filename,
            file_hash=file_hash,
            uploaded_at=uploaded_at,
            context=context,
            stored_path=stored_path,
            sheet_name=sheet_name,
            validate_company=validate_company,
            country_attested=country_attested,
        )

    def replace_duplicate_upload(self, upload_id: str) -> dict[str, object]:
        duplicate = self.repository.get_upload(upload_id)
        if duplicate is None or duplicate["status"] != "duplicate_upload":
            raise ValueError("La carga seleccionada ya no está disponible para reemplazo.")

        context = UploadContext(
            service_origin=str(duplicate["service_origin"]),
            service_origin_n1=str(duplicate["service_origin_n1"]),
            service_origin_n2=str(duplicate["service_origin_n2"]),
            survey_type=str(duplicate["survey_type"]),
            survey_channel=str(duplicate.get("survey_channel", "")),
        )
        completed = self.repository.find_completed_upload(str(duplicate["file_hash"]), context, str(duplicate.get("sheet_name", "")))
        if completed is None:
            raise ValueError("No se encontró la carga completada que se debe reemplazar.")

        stored_files = list((self.settings.data_dir / "uploads").glob(f"{upload_id}__*"))
        if len(stored_files) != 1:
            raise ValueError("No se encontró la copia local del fichero que se debe reingestar.")

        uploaded_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        return self._process_stored_upload(
            upload_id=upload_id,
            filename=str(duplicate["filename"]),
            file_hash=str(duplicate["file_hash"]),
            uploaded_at=uploaded_at,
            context=context,
            stored_path=stored_files[0],
            sheet_name=str(duplicate.get("sheet_name", "")) or None,
            replaced_upload_id=str(completed["upload_id"]),
            validate_company=True,
            country_attested=True,
        )

    def _process_stored_upload(
        self,
        *,
        upload_id: str,
        filename: str,
        file_hash: str,
        uploaded_at: str,
        context: UploadContext,
        stored_path: Path,
        sheet_name: Optional[str],
        replaced_upload_id: Optional[str] = None,
        validate_company: bool = False,
        country_attested: bool = False,
    ) -> dict[str, object]:
        result = read_nps_thermal_excel(
            str(stored_path),
            service_origin=context.service_origin,
            service_origin_n1=context.service_origin_n1,
            service_origin_n2=context.service_origin_n2,
            sheet_name=sheet_name or None,
            column_aliases_path=self.settings.column_aliases_path,
            survey_kind=context.survey_type,
            survey_channel=context.survey_channel,
            validate_company=validate_company,
            country_attested=country_attested,
        )
        raw_rows = self._meta_int(result.meta, "raw_rows", len(result.df))
        normalized_rows = self._meta_int(result.meta, "normalized_rows", len(result.df))
        duplicate_in_file_rows = self._meta_int(result.meta, "duplicate_rows_in_file", 0)
        extra_columns = self._meta_str_list(result.meta, "extra_columns")
        missing_optional_columns = self._meta_str_list(result.meta, "missing_optional_columns")

        if any(issue.level == "ERROR" for issue in result.issues):
            attempt = UploadAttempt(
                upload_id=upload_id,
                filename=Path(filename).name,
                file_hash=file_hash,
                uploaded_at=uploaded_at,
                parser_version=PARSER_VERSION,
                sheet_name=sheet_name or "",
                context=context,
                status="failed",
                total_rows=raw_rows,
                normalized_rows=normalized_rows,
                inserted_rows=0,
                updated_rows=0,
                duplicate_in_file_rows=duplicate_in_file_rows,
                duplicate_historical_rows=0,
                extra_columns=extra_columns,
                missing_optional_columns=missing_optional_columns,
                issues=result.issues,
            )
            self.repository.persist_upload_attempt(attempt)
            self.logger.warning(
                "Upload failed during parsing",
                extra={
                    "upload_id": upload_id,
                    "upload_filename": filename,
                    "file_hash": file_hash,
                },
            )
            return self._serialize_attempt(attempt)

        processing_attempt = UploadAttempt(
            upload_id=upload_id,
            filename=Path(filename).name,
            file_hash=file_hash,
            uploaded_at=uploaded_at,
            parser_version=PARSER_VERSION,
            sheet_name=sheet_name or "",
            context=context,
            status="processing",
            total_rows=raw_rows,
            normalized_rows=normalized_rows,
            inserted_rows=0,
            updated_rows=0,
            duplicate_in_file_rows=duplicate_in_file_rows,
            duplicate_historical_rows=0,
            extra_columns=extra_columns,
            missing_optional_columns=missing_optional_columns,
            issues=result.issues,
        )
        self.repository.persist_upload_attempt(processing_attempt)

        try:
            if replaced_upload_id is None:
                inserted_rows, updated_rows, duplicate_historical_rows = (
                    self.repository.upsert_records(
                        upload_id=upload_id,
                        uploaded_at=uploaded_at,
                        frame=result.df,
                    )
                )
            else:
                (
                    inserted_rows,
                    updated_rows,
                    duplicate_historical_rows,
                    removed_rows,
                ) = self.repository.replace_upload_records(
                    replaced_upload_id=replaced_upload_id,
                    replacement_upload_id=upload_id,
                    uploaded_at=uploaded_at,
                    frame=result.df,
                )
                result.issues.append(
                    ValidationIssue(
                        level="INFO",
                        code="previous_upload_replaced",
                        message="La carga anterior se sustituyó por el fichero reprocesado con las reglas actuales.",
                        details={
                            "replaced_upload_id": replaced_upload_id,
                            "removed_rows": removed_rows,
                        },
                    )
                )
        except Exception as exc:
            issues = list(result.issues) + [
                ValidationIssue(
                    level="ERROR",
                    code="storage_error",
                    message="La carga falló al persistir los registros en el repositorio local.",
                    details={"error_type": type(exc).__name__, "error": str(exc)},
                )
            ]
            attempt = UploadAttempt(
                upload_id=upload_id,
                filename=Path(filename).name,
                file_hash=file_hash,
                uploaded_at=uploaded_at,
                parser_version=PARSER_VERSION,
                sheet_name=sheet_name or "",
                context=context,
                status="failed",
                total_rows=raw_rows,
                normalized_rows=normalized_rows,
                inserted_rows=0,
                updated_rows=0,
                duplicate_in_file_rows=duplicate_in_file_rows,
                duplicate_historical_rows=0,
                extra_columns=extra_columns,
                missing_optional_columns=missing_optional_columns,
                issues=issues,
            )
            self.repository.persist_upload_attempt(attempt)
            self.logger.exception(
                "Upload failed during persistence",
                extra={
                    "upload_id": upload_id,
                    "upload_filename": filename,
                    "file_hash": file_hash,
                },
            )
            return self._serialize_attempt(attempt)

        if updated_rows:
            result.issues.append(
                ValidationIssue(
                    level="WARN",
                    code="historical_records_updated",
                    message=f"Se actualizaron {updated_rows} registros históricos porque la misma clave de negocio reapareció con payload distinto.",
                    details={"rows": updated_rows},
                )
            )

        attempt = UploadAttempt(
            upload_id=upload_id,
            filename=Path(filename).name,
            file_hash=file_hash,
            uploaded_at=uploaded_at,
            parser_version=PARSER_VERSION,
            sheet_name=sheet_name or "",
            context=context,
            status="completed",
            total_rows=raw_rows,
            normalized_rows=normalized_rows,
            inserted_rows=inserted_rows,
            updated_rows=updated_rows,
            duplicate_in_file_rows=duplicate_in_file_rows,
            duplicate_historical_rows=duplicate_historical_rows,
            extra_columns=extra_columns,
            missing_optional_columns=missing_optional_columns,
            issues=result.issues,
        )
        self.repository.persist_upload_attempt(attempt)
        self.logger.info(
            "Upload processed",
            extra={
                "upload_id": upload_id,
                "upload_filename": filename,
                "file_hash": file_hash,
                "inserted_rows": inserted_rows,
                "updated_rows": updated_rows,
                "duplicate_historical_rows": duplicate_historical_rows,
                "duplicate_in_file_rows": duplicate_in_file_rows,
            },
        )
        return self._serialize_attempt(attempt)

    def list_uploads(self) -> list[dict[str, object]]:
        return self.repository.list_uploads()

    def _load_retained_upload(self, upload: dict[str, Any]) -> pd.DataFrame:
        """Recover a historical response only from its intact original workbook."""
        retained_id = str(upload["upload_id"])
        paths = list((self.settings.data_dir / "uploads").glob(f"{retained_id}__*"))
        if len(paths) != 1:
            raise ValueError(
                "Falta el fichero original de una versión que debe conservarse. "
                "No se ha borrado ningún dato."
            )
        try:
            with paths[0].open("rb") as source:
                if hashlib.file_digest(source, "sha256").hexdigest() != upload["file_hash"]:
                    raise ValueError("El fichero histórico necesario ha cambiado. No se ha borrado ningún dato.")
        except OSError as exc:
            raise ValueError("No se puede leer el fichero histórico. No se ha borrado ningún dato.") from exc
        parsed = read_nps_thermal_excel(
            str(paths[0]),
            service_origin=str(upload["service_origin"]),
            service_origin_n1="",
            service_origin_n2="",
            column_aliases_path=self.settings.column_aliases_path,
            survey_kind=str(upload["survey_type"]),
            # Never feed an inferred legacy label back into the original parser.
            survey_channel=str(upload.get("survey_channel", "")),
            sheet_name=str(upload.get("sheet_name", "")) or None,
        )
        if any(issue.level == "ERROR" for issue in parsed.issues):
            raise ValueError("No se puede recuperar la carga histórica. No se ha borrado ningún dato.")
        return parsed.df

    def delete_scoped_uploads(
        self, owner: str, kind: str, channel: str = "Todos", *, upload_id: str | None = None, expected_uploads: int | None = None
    ) -> dict[str, int]:
        kind = survey_type(kind)
        channel = deletion_channel(kind, channel)
        if owner not in self.settings.allowed_service_origins:
            raise ValueError("La compañía no está configurada.")
        result, ids = self.repository.delete_scoped_uploads(
            owner, kind, channel, upload_id=upload_id, load_history=self._load_retained_upload, expected_uploads=expected_uploads,
        )
        # Source files are removed only after the transaction succeeds. Report
        # filesystem errors separately; the database operation has committed.
        failures = 0
        for deleted_id in ids:
            for path in (self.settings.data_dir / "uploads").glob(f"{deleted_id}__*"):
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    failures += 1
        if failures:
            self.logger.warning("NPS source cleanup incomplete", extra={"count": failures})
        result["files_pending_cleanup"] = failures
        return result

    def delete_upload(
        self, upload_id: str, owner_support_company: str, *, kind: str | None = None,
        channel: str = "Todos",
    ) -> dict[str, int]:
        target = self.repository.get_upload(upload_id)
        if target is None or str(target["service_origin"]) != owner_support_company:
            raise ValueError("La ingesta no pertenece a la geografía seleccionada.")
        selected = survey_type(kind or str(target["survey_type"]))
        return self.delete_scoped_uploads(owner_support_company, selected, channel, upload_id=upload_id)

    def delete_owner_data(self, owner_support_company: str) -> dict[str, int]:
        upload_ids = [
            str(upload["upload_id"])
            for upload in self.repository.list_uploads(limit=100_000)
            if str(upload["service_origin"]) == owner_support_company
        ]
        result = self.repository.delete_owner_data(owner_support_company)
        for upload_id in upload_ids:
            for path in (self.settings.data_dir / "uploads").glob(f"{upload_id}__*"):
                path.unlink(missing_ok=True)
        return result

    def summary(self, context: Optional[UploadContext] = None) -> dict[str, object]:
        snapshot = self.repository.build_summary(context)
        return {
            "total_records": snapshot.total_records,
            "date_range": snapshot.date_range,
            "classic_nps": snapshot.classic_nps,
            "promoter_rate": snapshot.promoter_rate,
            "detractor_rate": snapshot.detractor_rate,
            "uploads": snapshot.uploads,
            "duplicates_prevented": snapshot.duplicates_prevented,
            "top_drivers": snapshot.top_drivers,
            "latest_uploads": snapshot.latest_uploads,
        }

    def context_options(self) -> dict[str, object]:
        return {
            "default_service_origin": self.settings.default_service_origin,
            "default_service_origin_n1": self.settings.default_service_origin_n1,
            "service_origins": self.settings.allowed_service_origins,
            "service_origin_n1_map": self.settings.allowed_service_origin_n1,
        }

    def _persist_upload_file(self, *, upload_id: str, filename: str, payload: bytes) -> Path:
        uploads_dir = self.settings.data_dir / "uploads"
        uploads_dir.mkdir(parents=True, exist_ok=True)
        safe_name = _FILENAME_SANITIZER_RE.sub("_", Path(filename).name)
        path = uploads_dir / f"{upload_id}__{safe_name}"
        path.write_bytes(payload)
        return path

    def _serialize_attempt(self, attempt: UploadAttempt) -> dict[str, object]:
        return {
            "upload_id": attempt.upload_id,
            "filename": attempt.filename,
            "file_hash": attempt.file_hash,
            "uploaded_at": attempt.uploaded_at,
            "parser_version": attempt.parser_version,
            "status": attempt.status,
            "service_origin": attempt.context.service_origin,
            "survey_type": attempt.context.survey_type,
            "survey_channel": attempt.context.survey_channel,
            "load_channel": "Todos" if attempt.context.survey_type == "termico" else attempt.context.survey_channel,
            "channel_inferred": False,
            "sheet_name": attempt.sheet_name,
            "service_origin_n1": attempt.context.service_origin_n1,
            "service_origin_n2": attempt.context.service_origin_n2,
            "total_rows": attempt.total_rows,
            "normalized_rows": attempt.normalized_rows,
            "inserted_rows": attempt.inserted_rows,
            "updated_rows": attempt.updated_rows,
            "duplicate_in_file_rows": attempt.duplicate_in_file_rows,
            "duplicate_historical_rows": attempt.duplicate_historical_rows,
            "extra_columns": attempt.extra_columns,
            "missing_optional_columns": attempt.missing_optional_columns,
            "issues": [issue.to_dict() for issue in attempt.issues],
        }

    @staticmethod
    def _meta_int(meta: dict[str, object], key: str, default: int) -> int:
        value = meta.get(key, default)
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, (int, float, str)):
            return int(value)
        return default

    @staticmethod
    def _meta_str_list(meta: dict[str, object], key: str) -> list[str]:
        value = meta.get(key, [])
        if not isinstance(value, list):
            return []
        return [str(item) for item in value]
