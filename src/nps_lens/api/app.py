from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional, cast
from urllib.parse import quote

import pandas as pd
from fastapi import (
    Depends,
    FastAPI,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    Response,
    UploadFile,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from nps_lens.analytics.linking_policy import LINK_MAX_DAYS_APART, LINK_MIN_SIMILARITY
from nps_lens.analytics.nps_helix_link import missing_link_classification
from nps_lens.api.schemas import (
    ColumnAliasRegistryRequest,
    ContextOptionsResponse,
    DashboardResponse,
    DatasetTableResponse,
    EquivalenceRegistryRequest,
    HelixUploadResponse,
    LinkingResponse,
    PreferencesResponse,
    PreferencesUpdateRequest,
    ServiceOriginHierarchyRequest,
    SummaryResponse,
    TaxonomyDiscoverySettingsRequest,
    TaxonomySettingsRequest,
    UploadResponse,
)
from nps_lens.core.store import DatasetContext
from nps_lens.core.telemetry import RequestTimer, TelemetryCollector
from nps_lens.domain.column_aliases import ColumnAliasRegistry
from nps_lens.domain.models import UploadContext
from nps_lens.domain.normalization import CATEGORICAL_DIMENSIONS, EquivalenceRegistry
from nps_lens.domain.survey_scope import deletion_channel, ingest_scope_channel, survey_type
from nps_lens.platform.downloads import persist_download
from nps_lens.reports.taxonomy_excel import taxonomy_excel
from nps_lens.repositories.sqlite_repository import SqliteNpsRepository
from nps_lens.services.analysis_horizon import classification_month
from nps_lens.services.classification_protocol import taxonomy_fingerprint
from nps_lens.services.dashboard_service import DashboardService
from nps_lens.services.equivalence_exchange import EquivalenceExchange
from nps_lens.services.helix_exchange import HelixExchange
from nps_lens.services.nps_service import NpsService
from nps_lens.services.taxonomy_discovery import TaxonomyDiscoveryError
from nps_lens.services.taxonomy_exchange import MAX_ZIP_BYTES, TaxonomyExchange
from nps_lens.services.taxonomy_prompts import INSTRUCTIONS_VERSIONS, PROJECT_INSTRUCTIONS
from nps_lens.services.taxonomy_service import TaxonomyService
from nps_lens.settings import (
    Settings,
    load_runtime_dotenv,
    normalize_chatgpt_project_url,
    normalize_downloads_path,
    normalize_helix_base_url,
    persist_service_origin_hierarchy,
    persist_ui_prefs,
    safe_normalize_downloads_path,
)


def _resolve_context(
    settings: Settings,
    service_origin: Optional[str],
    service_origin_n1: Optional[str],
    service_origin_n2: Optional[str],
    kind: str = "canal",
    taxonomy_channel: str = "Todos",
) -> UploadContext:
    preferences = settings.ui_defaults()
    try:
        kind = survey_type(kind)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    return UploadContext(
        service_origin=str(
            service_origin or preferences["service_origin"] or settings.default_service_origin
        ),
        service_origin_n1="",
        service_origin_n2="",
        survey_type=kind,
        taxonomy_channel="Todos",
    )


def _authenticated_email(request: Request) -> str:
    value = request.headers.get("X-Goog-Authenticated-User-Email", "").strip()
    if ":" in value:
        value = value.rsplit(":", 1)[-1]
    return value.casefold()


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    if settings is None:
        load_runtime_dotenv()
    app_settings = settings or Settings.from_env()
    repository = SqliteNpsRepository(app_settings.database_path)
    service = NpsService(repository=repository, settings=app_settings)
    dashboard_service = DashboardService(repository=repository, settings=app_settings)

    app = FastAPI(title="EDC NPS Lens API", version="2.0.0")
    app.state.settings = app_settings
    app.state.repository = repository
    app.state.service = service
    app.state.dashboard_service = dashboard_service
    app.state.telemetry = TelemetryCollector()

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(pd.errors.MergeError)
    async def conflicting_analytical_identity(request: Request, _exc: Exception) -> JSONResponse:
        request.state.telemetry_error_type = "MergeError"
        return JSONResponse(
            status_code=409,
            content={
                "detail": (
                    "No se puede completar el análisis: hay identificadores con referencias "
                    "incompatibles en los datos NPS o Helix. Revisa los duplicados en Datos "
                    "y corrige o sustituye la carga afectada."
                )
            },
        )

    @app.middleware("http")
    async def enforce_domain_access(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        current = cast(Settings, request.app.state.settings)
        if current.auth_mode == "gcp_iap" and request.url.path.startswith("/api/"):
            email = _authenticated_email(request)
            if not email or not email.endswith("@" + current.allowed_email_domain):
                return Response(
                    content='{"detail":"Acceso restringido al dominio BBVA."}',
                    media_type="application/json",
                    status_code=403,
                )
            request.state.user_email = email
        return await call_next(request)

    @app.middleware("http")
    async def collect_telemetry(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        status = 500
        response_bytes = 0
        error_type = ""
        with RequestTimer() as timer:
            try:
                response = await call_next(request)
                status = int(response.status_code)
                response_bytes = int(response.headers.get("content-length", "0") or 0)
                return response
            except Exception as exc:
                error_type = type(exc).__name__
                raise
            finally:
                duration_ms, cpu_ms = timer.elapsed()
                route_object = request.scope.get("route")
                # Never retain user-controlled paths from unmatched requests.
                route = str(getattr(route_object, "path", "<unmatched>"))
                request.app.state.telemetry.record(
                    method=request.method,
                    route=route,
                    status=status,
                    duration_ms=duration_ms,
                    cpu_ms=cpu_ms,
                    response_bytes=response_bytes,
                    error_type=error_type or getattr(request.state, "telemetry_error_type", ""),
                )

    def get_service(request: Request) -> NpsService:
        return cast(NpsService, request.app.state.service)

    def get_dashboard_service(request: Request) -> DashboardService:
        return cast(DashboardService, request.app.state.dashboard_service)

    def require_admin(request: Request) -> None:
        current = cast(Settings, request.app.state.settings)
        if current.auth_mode != "gcp_iap":
            return
        if _authenticated_email(request) not in current.admin_emails:
            raise HTTPException(
                status_code=403, detail="Esta operación requiere rol administrador."
            )

    def access_payload(request: Request) -> dict[str, object]:
        current = cast(Settings, request.app.state.settings)
        email = _authenticated_email(request)
        is_admin = current.auth_mode != "gcp_iap" or email in current.admin_emails
        return {
            "local": current.auth_mode == "local",
            "email": email,
            "role": "admin" if is_admin else "viewer",
            "is_admin": is_admin,
            "allowed_domain": current.allowed_email_domain,
        }

    def refresh_settings(request: Request, *, invalidate_analytics: bool = True) -> Settings:
        reloaded = Settings.from_env()
        request.app.state.settings = reloaded
        request.app.state.service.settings = reloaded
        if invalidate_analytics:
            request.app.state.dashboard_service.clear_caches()
        request.app.state.dashboard_service.settings = reloaded
        request.app.state.dashboard_service.helix_store = (
            request.app.state.dashboard_service.helix_store.__class__(reloaded.data_dir / "helix")
        )
        return reloaded

    @app.get("/api/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/access")
    def access(request: Request) -> dict[str, object]:
        return access_payload(request)

    @app.get("/api/telemetry")
    def telemetry(request: Request) -> dict[str, object]:
        require_admin(request)
        collector = cast(TelemetryCollector, request.app.state.telemetry)
        return collector.snapshot()

    @app.get("/api/telemetry/export")
    def export_telemetry(request: Request) -> Response:
        require_admin(request)
        payload = request.app.state.telemetry.to_json_bytes()
        current_settings = cast(Settings, request.app.state.settings)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        file_name = f"nps-lens-telemetria-{stamp}.json"
        try:
            saved_path = persist_download(
                payload,
                file_name,
                Path(
                    safe_normalize_downloads_path(
                        current_settings.ui_defaults()["downloads_path"],
                        current_settings.default_downloads_path,
                    )
                ),
            )
        except (OSError, ValueError) as exc:
            raise HTTPException(
                status_code=500, detail="No se pudo guardar el fichero en la carpeta de descargas."
            ) from exc
        return Response(
            content=payload,
            media_type="application/json",
            headers={
                "Content-Disposition": f'attachment; filename="{file_name}"',
                "X-NPS-LENS-SAVED-PATH": str(saved_path),
                "Cache-Control": "no-store",
            },
        )

    @app.get("/api/config", response_model=ContextOptionsResponse)
    def config(
        request: Request,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        payload = dashboard_layer.context_options(
            _resolve_context(
                cast(Settings, request.app.state.settings),
                service_origin,
                service_origin_n1,
                service_origin_n2,
                request.query_params.get("survey_type", "canal"),
                request.query_params.get("taxonomy_channel", "Todos"),
            )
        )
        payload["access"] = access_payload(request)
        return payload

    @app.get("/api/uploads", response_model=list[UploadResponse])
    def list_uploads(
        service_origin: Optional[str] = None,
        survey_type: Optional[str] = None,
        service_layer: NpsService = Depends(get_service),
    ) -> list[dict[str, object]]:
        if service_origin:
            if survey_type is not None:
                from nps_lens.domain.survey_scope import survey_type as parse_survey_type

                try:
                    context = UploadContext(
                        service_origin, survey_type=parse_survey_type(survey_type)
                    )
                except ValueError as exc:
                    raise HTTPException(422, str(exc)) from exc
                return service_layer.repository.list_uploads(context=context)
            # Keep the older administration endpoint without a type for callers
            # explicitly asking for a company's complete ingestion audit.
            return [
                upload
                for upload in service_layer.repository.list_uploads(limit=100_000)
                if upload["service_origin"] == service_origin
            ][:50]
        return service_layer.list_uploads()

    @app.get("/api/uploads/helix")
    def list_helix_uploads(
        service_origin: str,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> list[dict[str, object]]:
        return dashboard_layer.list_helix_uploads(service_origin)

    def _after_nps_deletion(
        dashboard_layer: DashboardService, owner: str, kind: str, result: dict[str, int]
    ) -> None:
        if result["removed_uploads"] or result["removed_records"]:
            context = UploadContext(owner, survey_type=kind)
            if dashboard_layer.taxonomy.state(context).get("restored"):
                dashboard_layer.taxonomy.resume_local(context)
            dashboard_layer.clear_caches(context)

    @app.get("/api/data/nps")
    def nps_deletion_inventory(
        request: Request,
        service_origin: str,
        kind: str = Query(..., alias="survey_type"),
        channel: str = "Todos",
        offset: int = Query(0, ge=0),
        limit: int = Query(50, ge=1, le=100),
        service_layer: NpsService = Depends(get_service),
    ) -> dict[str, Any]:
        require_admin(request)
        if service_origin not in request.app.state.settings.allowed_service_origins:
            raise HTTPException(422, "La compañía no está configurada.")
        try:
            selected_type = survey_type(kind)
            return service_layer.repository.deletion_inventory(
                service_origin,
                selected_type,
                deletion_channel(selected_type, channel),
                offset=offset,
                limit=limit,
            )
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.delete("/api/data/nps")
    def delete_nps_scope(
        request: Request,
        service_origin: str,
        kind: str = Query(..., alias="survey_type"),
        channel: str = "Todos",
        upload_id: str | None = None,
        expected_uploads: int | None = Query(None, ge=0),
        service_layer: NpsService = Depends(get_service),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, int]:
        require_admin(request)
        try:
            selected_type = survey_type(kind)
            selected_channel = deletion_channel(selected_type, channel)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        try:
            result = service_layer.delete_scoped_uploads(
                service_origin,
                selected_type,
                selected_channel,
                upload_id=upload_id,
                expected_uploads=expected_uploads,
            )
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        _after_nps_deletion(dashboard_layer, service_origin, selected_type, result)
        return result

    @app.delete("/api/uploads/nps/{upload_id}")
    def delete_nps_upload(
        upload_id: str,
        service_origin: str,
        request: Request,
        service_layer: NpsService = Depends(get_service),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, int]:
        require_admin(request)
        target = service_layer.repository.get_upload(upload_id)
        if target is None or target["service_origin"] != service_origin:
            raise HTTPException(404, "La ingesta no pertenece a la geografía seleccionada.")
        try:
            kind = survey_type(
                request.query_params.get("survey_type") or str(target["survey_type"])
            )
            channel = deletion_channel(kind, request.query_params.get("channel", "Todos"))
            result = service_layer.delete_upload(
                upload_id, service_origin, kind=kind, channel=channel
            )
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        _after_nps_deletion(dashboard_layer, service_origin, kind, result)
        return result

    @app.delete("/api/uploads/helix/{upload_id}")
    def delete_helix_upload(
        upload_id: str,
        service_origin: str,
        request: Request,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, int]:
        require_admin(request)
        try:
            return dashboard_layer.delete_helix_upload(upload_id, service_origin)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.delete("/api/data")
    def delete_owner_data(service_origin: str, request: Request) -> None:
        require_admin(request)
        # Older clients must not silently erase all survey types and Helix.
        raise HTTPException(
            409,
            "El borrado global de la compañía ya no está disponible. Selecciona país, tipo y cargas en Ingesta > Borrado de datos.",
        )

    @app.get("/api/summary", response_model=SummaryResponse)
    def summary(
        request: Request,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        service_layer: NpsService = Depends(get_service),
    ) -> dict[str, object]:
        return service_layer.summary(
            _resolve_context(
                request.app.state.settings,
                service_origin,
                service_origin_n1,
                service_origin_n2,
                request.query_params.get("survey_type", "canal"),
                request.query_params.get("taxonomy_channel", "Todos"),
            )
        )

    @app.post("/api/reprocess", response_model=SummaryResponse)
    def reprocess(
        request: Request,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        service_layer: NpsService = Depends(get_service),
    ) -> dict[str, object]:
        require_admin(request)
        return service_layer.summary(
            _resolve_context(
                request.app.state.settings,
                service_origin,
                service_origin_n1,
                service_origin_n2,
                request.query_params.get("survey_type", "canal"),
                request.query_params.get("taxonomy_channel", "Todos"),
            )
        )

    @app.post("/api/uploads/nps", response_model=UploadResponse)
    def upload_nps(
        request: Request,
        file: UploadFile = File(...),
        service_origin: str = Form(...),
        service_origin_n1: str = Form(""),
        service_origin_n2: str = Form(""),
        sheet_name: str = Form(""),
        survey_kind: str = Form("canal", alias="survey_type"),
        country_attested: bool = Form(False),
        survey_channel: str = Form(""),
        service_layer: NpsService = Depends(get_service),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        require_admin(request)
        filename = file.filename or "upload.xlsx"
        suffix = Path(filename).suffix.lower()
        if suffix not in {".xlsx", ".xlsm", ".xls"}:
            raise HTTPException(status_code=400, detail="Solo se admiten ficheros Excel.")

        payload = file.file.read()
        if not payload:
            raise HTTPException(status_code=400, detail="El fichero está vacío.")

        if service_origin not in request.app.state.settings.allowed_service_origins:
            raise HTTPException(422, "La compañía no está configurada.")
        try:
            kind = survey_type(survey_kind or "canal")
            channel = ingest_scope_channel(kind, survey_channel)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        context = UploadContext(service_origin, survey_type=kind, survey_channel=channel)
        try:
            result = service_layer.ingest_excel(
                filename=filename,
                payload=payload,
                context=context,
                sheet_name=sheet_name,
                validate_company=True,
                country_attested=country_attested,
            )
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        if result["status"] == "completed":
            if dashboard_layer.taxonomy.state(context).get("restored"):
                dashboard_layer.taxonomy.resume_local(context)
            dashboard_layer.clear_caches(context)
        return result

    @app.post("/api/uploads/nps/{upload_id}/replace", response_model=UploadResponse)
    def replace_nps_upload(
        upload_id: str,
        request: Request,
        service_layer: NpsService = Depends(get_service),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        require_admin(request)
        try:
            result = service_layer.replace_duplicate_upload(upload_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if result["status"] == "completed":
            context = UploadContext(
                str(result["service_origin"]),
                str(result["service_origin_n1"]),
                str(result["service_origin_n2"]),
                survey_type=str(result["survey_type"]),
            )
            if dashboard_layer.taxonomy.state(context).get("restored"):
                dashboard_layer.taxonomy.resume_local(context)
            dashboard_layer.clear_caches(context)
        return result

    @app.post("/api/uploads/helix", response_model=HelixUploadResponse)
    def upload_helix(
        request: Request,
        file: UploadFile = File(...),
        service_origin: str = Form(...),
        service_origin_n1: str = Form(""),
        service_origin_n2: str = Form(""),
        sheet_name: str = Form(""),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        require_admin(request)
        filename = file.filename or "helix.xlsx"
        suffix = Path(filename).suffix.lower()
        if suffix not in {".xlsx", ".xlsm", ".xls"}:
            raise HTTPException(status_code=400, detail="Solo se admiten ficheros Excel.")

        payload = file.file.read()
        if not payload:
            raise HTTPException(status_code=400, detail="El fichero está vacío.")

        if service_origin not in request.app.state.settings.allowed_service_origins:
            raise HTTPException(422, "La compañía no está configurada.")
        result = dashboard_layer.ingest_helix_excel(
            filename=filename,
            payload=payload,
            context=UploadContext(
                service_origin=service_origin,
                service_origin_n1="",
                service_origin_n2="",
            ),
            sheet_name=sheet_name,
        )
        dashboard_layer.clear_caches(owner=service_origin)
        return result

    @app.get("/api/dashboard/context", response_model=ContextOptionsResponse)
    def dashboard_context(
        request: Request,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        payload = dashboard_layer.context_options(
            _resolve_context(
                cast(Settings, request.app.state.settings),
                service_origin,
                service_origin_n1,
                service_origin_n2,
                request.query_params.get("survey_type", "canal"),
                request.query_params.get("taxonomy_channel", "Todos"),
            )
        )
        payload["access"] = access_payload(request)
        return payload

    @app.get("/api/preferences", response_model=PreferencesResponse)
    def preferences(request: Request) -> dict[str, object]:
        current_settings = cast(Settings, request.app.state.settings)
        return current_settings.ui_defaults()

    @app.put("/api/preferences", response_model=PreferencesResponse)
    def update_preferences(
        payload: PreferencesUpdateRequest,
        request: Request,
    ) -> dict[str, object]:
        require_admin(request)
        current_settings = cast(Settings, request.app.state.settings)
        next_values = payload.model_dump()
        try:
            next_values["downloads_path"] = normalize_downloads_path(
                next_values.get("downloads_path")
            )
            next_values["helix_base_url"] = normalize_helix_base_url(
                next_values.get("helix_base_url")
            )
        except (OSError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        persist_ui_prefs(current_settings.dotenv_path, next_values)
        return refresh_settings(request, invalidate_analytics=False).ui_defaults()

    @app.put("/api/settings/service-origins", response_model=ContextOptionsResponse)
    def update_service_origins(
        payload: ServiceOriginHierarchyRequest,
        request: Request,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        require_admin(request)
        service_origins = [value.strip() for value in payload.service_origins if value.strip()]
        if not service_origins:
            raise HTTPException(
                status_code=400,
                detail="Debe existir al menos un Owner Support Company.",
            )

        service_origin_n1_map: dict[str, list[str]] = {}
        service_origin_n2_map: dict[str, dict[str, list[str]]] = {}
        for origin in service_origins:
            n1_values = [
                value.strip()
                for value in payload.service_origin_n1_map.get(origin, [])
                if value.strip()
            ]
            service_origin_n1_map[origin] = list(dict.fromkeys(n1_values))
            origin_n2_map = payload.service_origin_n2_map.get(origin, {})
            service_origin_n2_map[origin] = {
                n1: list(
                    dict.fromkeys(
                        [value.strip() for value in origin_n2_map.get(n1, []) if value.strip()]
                    )
                )
                for n1 in service_origin_n1_map[origin]
            }

        current_settings = cast(Settings, request.app.state.settings)
        current_preferences = current_settings.ui_defaults()
        default_service_origin = str(current_preferences["service_origin"])
        if default_service_origin not in service_origins:
            default_service_origin = service_origins[0]
        default_service_origin_n1 = ""

        persist_service_origin_hierarchy(
            current_settings.dotenv_path,
            service_origins=service_origins,
            service_origin_n1_map=service_origin_n1_map,
            service_origin_n2_map=service_origin_n2_map,
            default_service_origin=default_service_origin,
            default_service_origin_n1=default_service_origin_n1,
        )
        reloaded = refresh_settings(request)
        request.app.state.dashboard_service = DashboardService(
            repository=cast(SqliteNpsRepository, request.app.state.repository),
            settings=reloaded,
        )
        updated_dashboard_layer = request.app.state.dashboard_service
        return updated_dashboard_layer.context_options(updated_dashboard_layer.resolve_context())

    def taxonomy_context(request: Request) -> UploadContext:
        return _resolve_context(
            cast(Settings, request.app.state.settings),
            request.query_params.get("service_origin"),
            request.query_params.get("service_origin_n1"),
            request.query_params.get("service_origin_n2"),
            request.query_params.get("survey_type", "canal"),
            request.query_params.get("taxonomy_channel", "Todos"),
        )

    @app.get("/api/settings/equivalences")
    def equivalences(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> dict[str, object]:
        require_admin(request)
        context = taxonomy_context(request)
        registry = dashboard_layer.taxonomy.registry(context)
        nps = dashboard_layer.taxonomy.source(context)
        stored = dashboard_layer.helix_store.get(
            DatasetContext(
                context.service_origin, context.service_origin_n1, context.service_origin_n2
            )
        )
        helix = dashboard_layer.helix_store.load_df(stored) if stored else pd.DataFrame()
        statistics = {}
        for scope in sorted(CATEGORICAL_DIMENSIONS):
            domain, column = scope.split(".", 1)
            frame = nps if domain == "nps" else helix
            source_column = (
                {
                    "Canal": "source_channel",
                    "Palanca": "source_lever",
                    "Subpalanca": "source_sublever",
                }.get(column, column)
                if domain == "nps"
                else column
            )
            values = (
                frame[source_column] if source_column in frame else pd.Series([], dtype="string")
            )
            counts = values.astype("string").fillna("").value_counts()
            groups = registry.to_dict()["dimensions"].get(scope, [])
            statistics[scope] = {
                "groups": [
                    {
                        "canonical": group["canonical"],
                        "affected": int(
                            counts.reindex([group["canonical"], *group["aliases"]], fill_value=0)
                            .groupby(level=0)
                            .first()
                            .sum()
                        ),
                    }
                    for group in groups
                ],
                "suggestions": registry.collision_report(scope, counts.index.tolist())[:50],
            }
        return {
            **registry.to_dict(),
            "available_dimensions": sorted(CATEGORICAL_DIMENSIONS),
            "statistics": statistics,
        }

    @app.put("/api/settings/equivalences")
    def update_equivalences(
        payload: EquivalenceRegistryRequest,
        request: Request,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        require_admin(request)
        try:
            registry = EquivalenceRegistry.from_dict(payload.model_dump())
            context = taxonomy_context(request)
            dashboard_layer.taxonomy.save_equivalences(context, registry)
        except (OSError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        dashboard_layer.clear_caches(context)
        return equivalences(request, dashboard_layer)

    @app.get("/api/settings/nps-column-aliases")
    def nps_column_aliases(request: Request) -> dict[str, object]:
        require_admin(request)
        settings = cast(Settings, request.app.state.settings)
        context = taxonomy_context(request)
        return ColumnAliasRegistry.load(
            settings.column_aliases_path,
            context.service_origin,
            context.service_origin_n1,
        ).to_context_dict(context.service_origin, context.service_origin_n1)

    @app.put("/api/settings/nps-column-aliases")
    def update_nps_column_aliases(
        payload: ColumnAliasRegistryRequest,
        request: Request,
    ) -> dict[str, object]:
        require_admin(request)
        settings = cast(Settings, request.app.state.settings)
        context = taxonomy_context(request)
        try:
            if payload.service_origin and payload.service_origin != context.service_origin:
                raise ValueError(
                    "El Owner Support Company del payload no coincide con el contexto seleccionado."
                )
            if payload.service_origin_n1 and payload.service_origin_n1 != context.service_origin_n1:
                raise ValueError("El N1 del payload no coincide con el contexto seleccionado.")
            registry = ColumnAliasRegistry.from_dict(
                {"schema_version": "1.0", "fields": payload.model_dump()["fields"]}
            )
            registry.save_for_context(
                settings.column_aliases_path,
                context.service_origin,
                context.service_origin_n1,
            )
        except (OSError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return registry.to_context_dict(context.service_origin, context.service_origin_n1)

    @app.get("/api/taxonomy")
    def taxonomy_studio(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> dict[str, Any]:
        context = taxonomy_context(request)
        result = dashboard_layer.taxonomy_metadata(
            context, "taxonomy-studio", (), lambda: dashboard_layer.taxonomy.studio(context)
        )
        result["discovery_local_available"] = (
            cast(Settings, request.app.state.settings).auth_mode == "local"
        )
        return result

    @app.get("/api/taxonomy/explore")
    def taxonomy_explore(
        request: Request,
        mode: str,
        offset: int = 0,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        try:
            return dashboard_layer.taxonomy.explore(taxonomy_context(request), mode, max(offset, 0))
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc

    @app.get("/api/taxonomy/export")
    def export_taxonomy_excel(
        request: Request,
        mode: str,
        proposal: bool = False,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> Response:
        file_stem = {
            "SOURCE": "taxonomia-source",
            "COMPLETED": "taxonomia-completed",
            "DISCOVERED": "taxonomia-discovered",
        }.get(mode)
        if file_stem is None:
            raise HTTPException(409, "Taxonomía desconocida.")
        context = taxonomy_context(request)
        try:
            if proposal:
                if mode != "DISCOVERED":
                    raise ValueError("Solo DISCOVERED tiene propuestas de taxonomía.")
                catalog = dashboard_layer.taxonomy.state(context).get(
                    "proposed_discovered_taxonomy"
                )
                if not catalog:
                    raise ValueError("No hay una propuesta de taxonomía para descargar.")
            else:
                catalog = dashboard_layer.taxonomy.catalog(context, mode)
            content = taxonomy_excel(catalog)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        suffix = "-propuesta" if proposal else ""
        file_name = f"{file_stem}{suffix}.xlsx"
        headers = {
            "Content-Disposition": f'attachment; filename="{file_name}"',
            "Cache-Control": "no-store",
        }
        current = cast(Settings, request.app.state.settings)
        if current.auth_mode == "local":
            try:
                saved = persist_download(
                    content,
                    file_name,
                    Path(
                        safe_normalize_downloads_path(
                            current.ui_defaults()["downloads_path"], current.default_downloads_path
                        )
                    ),
                )
                headers["X-NPS-LENS-SAVED-PATH"] = str(saved)
            except (OSError, ValueError) as exc:
                raise HTTPException(
                    500, "No se pudo guardar el fichero en la carpeta de descargas."
                ) from exc
        return Response(
            content,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers=headers,
        )

    @app.get("/api/taxonomy/compare")
    def taxonomy_compare(
        request: Request,
        left: str,
        right: str,
        offset: int = 0,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        try:
            return dashboard_layer.taxonomy.compare(
                taxonomy_context(request), left, right, max(offset, 0)
            )
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc

    def require_local_taxonomy(request: Request) -> None:
        if cast(Settings, request.app.state.settings).auth_mode != "local":
            raise HTTPException(
                404, "El intercambio con los proyectos GPT solo existe en la app local."
            )

    @app.get("/api/taxonomy/discovery/instructions")
    def taxonomy_project_instructions(request: Request) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        return {"versions": INSTRUCTIONS_VERSIONS, **PROJECT_INSTRUCTIONS}

    @app.get("/api/taxonomy/discovery")
    def taxonomy_discovery_settings(
        request: Request,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        current = cast(Settings, request.app.state.settings)
        return {
            "semantic_url": current.taxonomy_semantic_url,
            "designer_url": current.taxonomy_designer_url,
            "classifier_url": current.taxonomy_classifier_url,
            "helix_classifier_url": current.helix_classifier_url,
            "normalizer_url": current.taxonomy_normalizer_url,
        }

    @app.put("/api/taxonomy/discovery")
    def update_taxonomy_discovery_settings(
        payload: TaxonomyDiscoverySettingsRequest,
        request: Request,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        current = cast(Settings, request.app.state.settings)
        try:
            fields = {
                "semantic_url": "taxonomy_semantic_url",
                "designer_url": "taxonomy_designer_url",
                "classifier_url": "taxonomy_classifier_url",
                "helix_classifier_url": "helix_classifier_url",
                "normalizer_url": "taxonomy_normalizer_url",
            }
            values = {
                fields[key]: normalize_chatgpt_project_url(value)
                for key, value in payload.model_dump(exclude_none=True).items()
            }
            persist_ui_prefs(current.dotenv_path, values)
            refresh_settings(request, invalidate_analytics=False)
            return taxonomy_discovery_settings(request, dashboard_layer)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    def exchange(request: Request, dashboard_layer: DashboardService) -> TaxonomyExchange:
        require_admin(request)
        require_local_taxonomy(request)
        current = cast(Settings, request.app.state.settings)
        downloads = Path(
            normalize_downloads_path(current.ui_defaults()["downloads_path"], create=True)
        )
        return TaxonomyExchange(dashboard_layer.taxonomy, downloads)

    def coverage_scope(
        request: Request, taxonomy: TaxonomyService, context: UploadContext
    ) -> tuple[str, str]:
        mode = str(taxonomy.state(context)["active"])
        catalog = taxonomy.catalog(context, mode)
        if not catalog["taxonomy"]:
            raise ValueError("Crea o selecciona primero una taxonomía.")
        fingerprint = taxonomy_fingerprint(catalog)
        expected = request.query_params.get("taxonomy_fingerprint")
        if expected is not None and expected != fingerprint:
            raise HTTPException(409, "La taxonomía ha cambiado. Actualiza el panel de cobertura.")
        return mode, fingerprint

    @app.get("/api/taxonomy/coverage")
    def taxonomy_coverage(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        try:
            with dashboard_layer._analytics_lock:
                context = taxonomy_context(request)
                taxonomy = dashboard_layer.taxonomy
                mode, fingerprint = coverage_scope(request, taxonomy, context)

                def build() -> dict[str, Any]:
                    comments = TaxonomyExchange(taxonomy, Path(".")).monthly_coverage(context, mode)
                    helix = HelixExchange(taxonomy, Path("."))
                    inputs = helix.classification_inputs(
                        context, dashboard_layer._load_helix_df(context), mode
                    )
                    incidents = helix.monthly_coverage(context, inputs)
                    empty = {"total": 0, "received": 0, "pending": 0}
                    return {
                        "mode": mode,
                        "taxonomy_fingerprint": fingerprint,
                        "months": [
                            {
                                "month": month,
                                "comments": comments.get(month, empty),
                                "incidents": incidents.get(month, empty),
                            }
                            for month in sorted(
                                (set(comments) | set(incidents)) - {""}, reverse=True
                            )
                        ],
                        "undated": {
                            "comments": comments.get("", empty),
                            "incidents": incidents.get("", empty),
                        },
                        "unidentified_incidents": inputs["unidentified"],
                    }

                # The inventory depends on Helix ingestion as well as NPS and taxonomy.
                return dashboard_layer.taxonomy_metadata(
                    context,
                    "taxonomy-coverage",
                    (fingerprint, dashboard_layer._data_revision(context)),
                    build,
                )
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/api/taxonomy/discovery/{stage}/export")
    def export_taxonomy_zip(
        request: Request,
        stage: str,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        try:
            with dashboard_layer._analytics_lock:
                handler = exchange(request, dashboard_layer)
                context = taxonomy_context(request)
                if stage == "normalizer":
                    return EquivalenceExchange(handler.taxonomy, handler.downloads).export_concepts(
                        context, dashboard_layer._load_helix_df(context)
                    )
                try:
                    scope = engine_scope(request)
                    month = request.query_params.get("classification_month")
                    if month is not None:
                        if stage != "classifier":
                            raise ValueError("El mes exacto solo se aplica a la clasificación.")
                        coverage_scope(request, handler.taxonomy, context)
                        scope["classification_month"] = classification_month(month)
                    if request.query_params.get("linking_only") == "true":
                        if stage != "classifier" or month is not None:
                            raise ValueError(
                                "El ámbito de vinculación requiere clasificación de comentarios."
                            )
                        coverage_scope(request, handler.taxonomy, context)
                        helix = HelixExchange(handler.taxonomy, handler.downloads)
                        inputs = dashboard_layer.helix_classification_inputs(
                            context, helix, **scope
                        )
                        relevant = inputs["link_frame"]
                        scope["linking_comment_keys"] = set(
                            relevant.loc[missing_link_classification(relevant), "_business_key"]
                            .astype(str)
                            .tolist()
                        )
                    if stage == "semantic":
                        scope["semantic_mode"] = request.query_params.get(
                            "mode", handler.taxonomy.state(context)["active"]
                        )
                    return handler.export(
                        context,
                        stage,
                        **scope,
                    )
                finally:
                    if stage == "classifier":
                        dashboard_layer.clear_caches(context)
        except (ValueError, OSError) as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/api/taxonomy/discovery/{stage}/import")
    def import_taxonomy_zip(
        request: Request,
        stage: str,
        file: UploadFile = File(...),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        handler = exchange(request, dashboard_layer)
        content = file.file.read(MAX_ZIP_BYTES + 1)
        try:
            with dashboard_layer._analytics_lock:
                context = taxonomy_context(request)
                result = (
                    EquivalenceExchange(handler.taxonomy, handler.downloads).import_concepts(
                        context, dashboard_layer._load_helix_df(context), content
                    )
                    if stage == "normalizer"
                    else handler.import_response(context, content, stage)
                )
                dashboard_layer.clear_caches(context)
                return result
        except (ValueError, OSError, TaxonomyDiscoveryError) as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.get("/api/taxonomy/discovery/progress")
    def classification_progress(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        context = taxonomy_context(request)
        scope = engine_scope(request)
        try:
            return dashboard_layer.taxonomy_metadata(
                context,
                "taxonomy-progress",
                tuple(scope.items()),
                lambda: TaxonomyExchange(dashboard_layer.taxonomy, Path(".")).progress(
                    context, **scope
                ),
            )
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.get("/api/taxonomy/manual")
    def manual_taxonomy(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        try:
            context = taxonomy_context(request)
            template = request.query_params.get("template", "CURRENT")
            return dashboard_layer.taxonomy_metadata(
                context,
                "taxonomy-manual",
                (template,),
                lambda: dashboard_layer.taxonomy.manual_info(context, template),
            )
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.put("/api/taxonomy/manual")
    def save_manual_taxonomy(
        payload: dict[str, Any],
        request: Request,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        try:
            with dashboard_layer._analytics_lock:
                branches = payload.get("taxonomy")
                if not isinstance(branches, list) or not all(
                    isinstance(branch, dict) for branch in branches
                ):
                    raise ValueError("Taxonomía inválida.")
                context = taxonomy_context(request)
                info = dashboard_layer.taxonomy.manual_info(context)
                if payload.get("revision") != info["revision"]:
                    raise HTTPException(409, "Manual ha cambiado. Vuelve a abrir el editor.")
                if info["revision"] and payload.get("confirmed") is not True:
                    raise HTTPException(
                        409,
                        "Confirma la sustitución: se recalcularán las relaciones con comentarios y deberás clasificar Helix de nuevo para Manual.",
                    )
                template = payload.get("template", "CURRENT")
                if template != "CURRENT" and template not in info["templates"]:
                    raise ValueError("La plantilla ya no está disponible.")
                result = dashboard_layer.taxonomy.save_manual(context, branches, template=template)
                dashboard_layer.clear_caches(context)
                return result
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    def helix_exchange(
        request: Request, dashboard_layer: DashboardService
    ) -> tuple[HelixExchange, UploadContext, dict[str, Any]]:
        handler = exchange(request, dashboard_layer)
        context = taxonomy_context(request)
        helix = HelixExchange(dashboard_layer.taxonomy, handler.downloads)
        month = request.query_params.get("classification_month")
        if month is not None or request.query_params.get("categories_only") == "true":
            mode, _ = coverage_scope(request, handler.taxonomy, context)
            return (
                helix,
                context,
                helix.classification_inputs(
                    context,
                    dashboard_layer._load_helix_df(context),
                    mode,
                    classification_month(month) if month is not None else None,
                ),
            )
        return (
            helix,
            context,
            dashboard_layer.helix_classification_inputs(context, helix, **engine_scope(request)),
        )

    @app.get("/api/taxonomy/helix")
    def helix_exchange_status(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        try:
            if request.query_params.get("categories_only") == "true":
                with dashboard_layer._analytics_lock:
                    handler, context, inputs = helix_exchange(request, dashboard_layer)
                    return handler.status(context, inputs)
            return dashboard_layer.helix_exchange_status(
                taxonomy_context(request), **engine_scope(request)
            )
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc

    @app.post("/api/taxonomy/helix/export")
    def export_helix_zip(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> dict[str, Any]:
        try:
            with dashboard_layer._analytics_lock:
                handler, context, inputs = helix_exchange(request, dashboard_layer)
                if request.query_params.get("links_only") == "true":
                    coverage_scope(request, handler.taxonomy, context)
                    if (
                        request.query_params.get("pop_year", "Todos") == "Todos"
                        or request.query_params.get("pop_month", "Todos") == "Todos"
                    ):
                        raise ValueError("Selecciona un mes concreto para vincular.")
                return handler.export(
                    context,
                    inputs,
                    reevaluate=request.query_params.get("reevaluate") == "true",
                    categories_only=request.query_params.get("categories_only") == "true",
                    links_only=request.query_params.get("links_only") == "true",
                )
        except (ValueError, OSError) as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/api/taxonomy/helix/import")
    def import_helix_zip(
        request: Request,
        file: UploadFile = File(...),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        try:
            with dashboard_layer._analytics_lock:
                exchange_handler = exchange(request, dashboard_layer)
                context = taxonomy_context(request)
                handler = HelixExchange(dashboard_layer.taxonomy, exchange_handler.downloads)
                inputs = {"all_incident_frame": dashboard_layer._load_helix_df(context)}
                result = handler.import_response(context, inputs, file.file.read(MAX_ZIP_BYTES + 1))
                dashboard_layer.clear_caches(context)
                return result
        except (ValueError, OSError) as exc:
            raise HTTPException(400, str(exc)) from exc

    def engine_scope(request: Request) -> dict[str, Any]:
        params = request.query_params
        try:
            days = int(params.get("max_days_apart", str(LINK_MAX_DAYS_APART)))
        except ValueError as exc:
            raise HTTPException(400, "Ventana temporal inválida.") from exc
        if not 0 <= days <= 365:
            raise HTTPException(400, "La ventana debe estar entre 0 y 365 días.")
        return {
            "pop_year": params.get("pop_year", "Todos"),
            "pop_month": params.get("pop_month", "Todos"),
            "score_channel": params.get("score_channel"),
            "nps_group": params.get("nps_group"),
            "max_days_apart": days,
        }

    @app.get("/api/taxonomy/{kind}/engine")
    def classification_engine(
        request: Request,
        kind: str,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        if kind not in ("comments", "helix"):
            raise HTTPException(404, "Motor desconocido.")
        with dashboard_layer._analytics_lock:
            return dashboard_layer.classification_status(
                kind, taxonomy_context(request), **engine_scope(request)
            )

    @app.put("/api/taxonomy/{kind}/engine")
    def set_classification_engine(
        request: Request,
        kind: str,
        engine: str,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        require_admin(request)
        require_local_taxonomy(request)
        if kind not in ("comments", "helix") or engine not in ("rules", "llm"):
            raise HTTPException(400, "Motor desconocido.")
        with dashboard_layer._analytics_lock:
            context = taxonomy_context(request)
            status = dashboard_layer.classification_status(kind, context, **engine_scope(request))
            if engine == "rules" and not status["base_available"]:
                raise HTTPException(409, "Este Marco requiere clasificación LLM.")
            if engine == "llm" and not status["linking_ready" if kind == "helix" else "ready"]:
                raise HTTPException(409, status["reason"])
            state = dashboard_layer.taxonomy.state(context)
            state["comment_engine" if kind == "comments" else "causal_engine"] = engine
            dashboard_layer.taxonomy.save_state(context, state)
            dashboard_layer.clear_caches(context)
            return {**status, "selected_engine": engine}

    @app.put("/api/taxonomy/settings")
    def taxonomy_settings(
        payload: TaxonomySettingsRequest,
        request: Request,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        require_admin(request)
        try:
            context = taxonomy_context(request)
            result = dashboard_layer.taxonomy.configure(
                context, payload.model_dump(exclude_none=True)
            )
            dashboard_layer.clear_caches(context)
            return result
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc

    @app.get("/api/taxonomy/snapshot")
    def taxonomy_snapshot(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> Response:
        require_admin(request)
        context = taxonomy_context(request)
        try:
            snapshot = dashboard_layer.taxonomy.snapshot(
                context,
                dashboard_layer._load_helix_df(context),
                dashboard_layer.settings.ui_defaults(),
            )
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc
        content = json.dumps(snapshot, ensure_ascii=False).encode("utf-8")
        if len(content) > 30 * 1024 * 1024:
            raise HTTPException(
                413, "El snapshot supera 30 MB; selecciona una política con menos lentes."
            )
        return Response(
            content,
            media_type="application/json",
            headers={"Content-Disposition": 'attachment; filename="nps-lens-taxonomy.json"'},
        )

    @app.post("/api/taxonomy/restore")
    def taxonomy_restore(
        request: Request,
        file: UploadFile = File(...),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, Any]:
        require_admin(request)
        try:
            content = file.file.read(30 * 1024 * 1024 + 1)
            if len(content) > 30 * 1024 * 1024:
                raise ValueError("El snapshot supera 30 MB.")
            snapshot = json.loads(content)
            context = taxonomy_context(request)
            dashboard_layer.taxonomy.restore(context, snapshot)
            dashboard_layer.clear_caches(context)
            return dashboard_layer.taxonomy.studio(context)
        except (ValueError, KeyError, TypeError) as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/api/taxonomy/resume")
    def taxonomy_resume(
        request: Request, dashboard_layer: DashboardService = Depends(get_dashboard_service)
    ) -> dict[str, Any]:
        require_admin(request)
        context = taxonomy_context(request)
        dashboard_layer.taxonomy.resume_local(context)
        dashboard_layer.clear_caches(context)
        return dashboard_layer.taxonomy.studio(context)

    @app.get("/api/dashboard/nps", response_model=DashboardResponse)
    def dashboard_nps(
        request: Request,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        pop_year: str = "Todos",
        pop_month: str = "Todos",
        nps_group: Optional[str] = None,
        score_channel: Optional[str] = None,
        gap_dimension: str = "Palanca",
        cohort_row: str = "Palanca",
        cohort_col: str = "Canal",
        min_n: Optional[int] = Query(default=None, ge=1),
        min_n_cross: int = 30,
        theme_mode: str = "light",
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        return dashboard_layer.nps_dashboard(
            context=_resolve_context(
                cast(Settings, request.app.state.settings),
                service_origin,
                service_origin_n1,
                service_origin_n2,
                request.query_params.get("survey_type", "canal"),
                request.query_params.get("taxonomy_channel", "Todos"),
            ),
            pop_year=pop_year,
            pop_month=pop_month,
            nps_group=nps_group,
            score_channel=score_channel,
            gap_dimension=gap_dimension,
            cohort_row=cohort_row,
            cohort_col=cohort_col,
            min_n=min_n,
            min_n_cross=min_n_cross,
            theme_mode=theme_mode,
        )

    @app.get("/api/dashboard/linking", response_model=LinkingResponse)
    def dashboard_linking(
        request: Request,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        pop_year: str = "Todos",
        pop_month: str = "Todos",
        nps_group: Optional[str] = None,
        score_channel: Optional[str] = None,
        min_similarity: float = LINK_MIN_SIMILARITY,
        max_days_apart: int = LINK_MAX_DAYS_APART,
        touchpoint_source: str = "",
        theme_mode: str = "light",
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        try:
            return dashboard_layer.linking_dashboard(
                context=_resolve_context(
                    cast(Settings, request.app.state.settings),
                    service_origin,
                    service_origin_n1,
                    service_origin_n2,
                    request.query_params.get("survey_type", "canal"),
                    request.query_params.get("taxonomy_channel", "Todos"),
                ),
                pop_year=pop_year,
                pop_month=pop_month,
                nps_group=nps_group,
                score_channel=score_channel,
                min_similarity=min_similarity,
                max_days_apart=max_days_apart,
                touchpoint_source=touchpoint_source,
                theme_mode=theme_mode,
            )
        except pd.errors.MergeError:
            raise
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc

    @app.get("/api/dashboard/report/pptx")
    def dashboard_report(
        request: Request,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        pop_year: str = "Todos",
        pop_month: str = "Todos",
        nps_group: Optional[str] = None,
        score_channel: Optional[str] = None,
        min_similarity: float = LINK_MIN_SIMILARITY,
        max_days_apart: int = LINK_MAX_DAYS_APART,
        touchpoint_source: str = "",
        report_dimension_analysis: str = "",
        min_n: Optional[int] = Query(default=None, ge=1),
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> Response:
        try:
            report = dashboard_layer.generate_ppt_report(
                context=_resolve_context(
                    cast(Settings, request.app.state.settings),
                    service_origin,
                    service_origin_n1,
                    service_origin_n2,
                    request.query_params.get("survey_type", "canal"),
                    request.query_params.get("taxonomy_channel", "Todos"),
                ),
                pop_year=pop_year,
                pop_month=pop_month,
                nps_group=nps_group,
                score_channel=score_channel,
                min_similarity=min_similarity,
                max_days_apart=max_days_apart,
                touchpoint_source=touchpoint_source,
                report_dimension_analysis=report_dimension_analysis,
                min_n=min_n,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except OSError as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

        headers = {
            "Content-Disposition": (
                f'attachment; filename="{report.file_name}"; '
                f"filename*=UTF-8''{quote(report.file_name)}"
            ),
            "X-NPS-LENS-SAVED-PATH": report.saved_path,
        }
        return Response(
            content=report.content,
            media_type="application/vnd.openxmlformats-officedocument.presentationml.presentation",
            headers=headers,
        )

    @app.get("/api/dashboard/publication.zip")
    def dashboard_publication(
        request: Request,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        pop_year: str = "Todos",
        pop_month: str = "Todos",
        nps_group: Optional[str] = None,
        score_channel: Optional[str] = None,
        min_n: Optional[int] = Query(default=None, ge=1),
        min_n_cross: int = 30,
        min_similarity: float = LINK_MIN_SIMILARITY,
        max_days_apart: int = LINK_MAX_DAYS_APART,
        touchpoint_source: str = "",
        report_dimension_analysis: str = "",
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> Response:
        require_admin(request)
        try:
            artifact = dashboard_layer.generate_publication(
                context=_resolve_context(
                    cast(Settings, request.app.state.settings),
                    service_origin,
                    service_origin_n1,
                    service_origin_n2,
                    request.query_params.get("survey_type", "canal"),
                    request.query_params.get("taxonomy_channel", "Todos"),
                ),
                pop_year=pop_year,
                pop_month=pop_month,
                nps_group=nps_group,
                score_channel=score_channel or request.query_params.get("taxonomy_channel"),
                min_n=min_n,
                min_n_cross=min_n_cross,
                min_similarity=min_similarity,
                max_days_apart=max_days_apart,
                touchpoint_source=touchpoint_source,
                report_dimension_analysis=report_dimension_analysis,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except OSError as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        return Response(
            content=artifact.content,
            media_type="application/zip",
            headers={
                "Content-Disposition": (
                    f'attachment; filename="{artifact.file_name}"; '
                    f"filename*=UTF-8''{quote(artifact.file_name)}"
                ),
                "X-NPS-LENS-PUBLICATION-BYTES": str(artifact.size_bytes),
                "X-NPS-LENS-SAVED-PATH": artifact.saved_path,
            },
        )

    @app.get("/api/dashboard/data/{dataset_kind}", response_model=DatasetTableResponse)
    def dashboard_table(
        request: Request,
        dataset_kind: str,
        service_origin: Optional[str] = None,
        service_origin_n1: Optional[str] = None,
        service_origin_n2: Optional[str] = None,
        pop_year: str = "Todos",
        pop_month: str = "Todos",
        nps_group: Optional[str] = None,
        score_channel: Optional[str] = None,
        offset: int = 0,
        limit: int = 100,
        dashboard_layer: DashboardService = Depends(get_dashboard_service),
    ) -> dict[str, object]:
        kind = dataset_kind.strip().lower()
        if kind not in {"nps", "helix"}:
            raise HTTPException(status_code=404, detail="Dataset no soportado.")
        return dashboard_layer.dataset_rows(
            dataset_kind=kind,
            context=_resolve_context(
                cast(Settings, request.app.state.settings),
                service_origin,
                service_origin_n1,
                service_origin_n2,
                request.query_params.get("survey_type", "canal"),
                request.query_params.get("taxonomy_channel", "Todos"),
            ),
            pop_year=pop_year,
            pop_month=pop_month,
            nps_group=nps_group,
            score_channel=score_channel,
            offset=max(offset, 0),
            limit=max(min(limit, 500), 1),
        )

    _configure_static_frontend(app, app_settings)
    return app


def _configure_static_frontend(app: FastAPI, settings: Settings) -> None:
    dist_dir = settings.frontend_dist_dir
    if not dist_dir.exists():
        return

    assets_dir = dist_dir / "assets"
    if assets_dir.exists():
        app.mount("/assets", StaticFiles(directory=assets_dir), name="frontend-assets")

    index_path = dist_dir / "index.html"
    if not index_path.exists():
        return

    @app.get("/", include_in_schema=False)
    def serve_frontend_index() -> FileResponse:
        return FileResponse(index_path)

    @app.get("/{full_path:path}", include_in_schema=False)
    def serve_frontend_spa(full_path: str) -> FileResponse:
        if full_path.startswith("api/"):
            raise HTTPException(status_code=404)
        candidate = dist_dir / full_path
        if candidate.exists() and candidate.is_file():
            return FileResponse(candidate)
        return FileResponse(index_path)
