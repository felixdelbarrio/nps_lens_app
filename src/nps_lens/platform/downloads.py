from __future__ import annotations

import contextlib
import os
import tempfile
from pathlib import Path
from typing import Optional


def persist_download(content: bytes, file_name: str, directory: Path) -> Path:
    """Persist an artifact atomically in the download directory authorized by the caller."""
    if (
        not file_name
        or file_name in (".", "..")
        or any(char in file_name for char in ("/", "\\", ":", "\x00"))
    ):
        raise ValueError("El nombre del fichero de descarga no es válido.")

    target_directory = Path(directory).expanduser().resolve()
    target_path = os.path.normpath(os.path.join(target_directory, file_name))
    if not target_path.startswith(os.path.join(str(target_directory), "")):
        raise ValueError("El nombre del fichero de descarga no es válido.")
    target = Path(target_path)
    temporary: Optional[Path] = None
    try:
        target_directory.mkdir(parents=True, exist_ok=True)
        if target.is_symlink():
            raise OSError("El destino de la descarga es un enlace simbólico.")
        descriptor, temporary_name = tempfile.mkstemp(
            dir=target_directory,
            prefix=".nps-lens-",
            suffix=".tmp",
        )
        temporary = Path(temporary_name)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
            handle.flush()
            with contextlib.suppress(OSError):
                os.fsync(handle.fileno())
        temporary.replace(target)
        temporary = None
        if not target.is_file() or target.stat().st_size != len(content):
            raise OSError("El fichero guardado está incompleto.")
        return target
    except OSError as exc:
        if temporary is not None:
            with contextlib.suppress(OSError):
                temporary.unlink()
        raise OSError("No se pudo guardar el fichero en la carpeta de descargas.") from exc
