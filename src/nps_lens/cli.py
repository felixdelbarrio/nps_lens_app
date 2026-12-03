from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer
import uvicorn
from rich import print as rprint

from nps_lens.domain.models import UploadContext
from nps_lens.domain.survey_scope import ingest_scope_channel, survey_type
from nps_lens.logging import setup_logging
from nps_lens.repositories.sqlite_repository import SqliteNpsRepository
from nps_lens.services.nps_service import NpsService
from nps_lens.settings import Settings, load_runtime_dotenv

app = typer.Typer(add_completion=False)


def _service() -> NpsService:
    load_runtime_dotenv()
    settings = Settings.from_env()
    setup_logging(settings.log_level)
    return NpsService(SqliteNpsRepository(settings.database_path), settings)


@app.command()
def serve(
    host: Annotated[str | None, typer.Option("--host", help="API host")] = None,
    port: Annotated[int | None, typer.Option("--port", help="API port")] = None,
) -> None:
    load_runtime_dotenv()
    settings = Settings.from_env()
    setup_logging(settings.log_level)
    uvicorn.run(
        "nps_lens.api.app:create_app",
        factory=True,
        host=host or settings.api_host,
        port=port or settings.api_port,
    )


@app.command()
def ingest(
    excel_path: Annotated[Path, typer.Argument(exists=True)],
    service_origin: Annotated[str | None, typer.Option("--service-origin")] = None,
    service_origin_n1: Annotated[str | None, typer.Option("--service-origin-n1")] = None,
    service_origin_n2: Annotated[str, typer.Option("--service-origin-n2")] = "",
    kind: Annotated[str, typer.Option("--survey-type", help="canal o termico")] = "canal",
    channel: Annotated[
        str, typer.Option("--channel", help="Web o App (Móvil) para Canal; Todos para Térmico")
    ] = "",
    country_attested: Annotated[
        bool, typer.Option("--country-attested", help="Confirmar país si no figura en el Excel")
    ] = False,
) -> None:
    service = _service()
    owner = service_origin or service.settings.default_service_origin
    if owner not in service.settings.allowed_service_origins:
        raise typer.BadParameter("La compañía no está configurada.")
    context = UploadContext(
        service_origin=owner,
        survey_type=survey_type(kind),
        survey_channel=ingest_scope_channel(kind, channel),
    )
    result = service.ingest_excel(
        filename=excel_path.name,
        payload=excel_path.read_bytes(),
        context=context,
        validate_company=True,
        country_attested=country_attested,
    )
    rprint(result)


@app.command()
def summary(
    service_origin: Annotated[str | None, typer.Option("--service-origin")] = None,
    service_origin_n1: Annotated[str | None, typer.Option("--service-origin-n1")] = None,
    service_origin_n2: Annotated[str, typer.Option("--service-origin-n2")] = "",
    kind: Annotated[str, typer.Option("--survey-type")] = "canal",
) -> None:
    service = _service()
    context = UploadContext(
        service_origin=service_origin or service.settings.default_service_origin,
        survey_type=survey_type(kind),
    )
    rprint(json.dumps(service.summary(context), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    app()
