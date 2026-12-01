from pathlib import Path

import pytest

from nps_lens.platform import downloads


def test_persist_download_writes_atomically_to_the_requested_directory(tmp_path: Path) -> None:
    target = downloads.persist_download(b"PPTX", "report.pptx", tmp_path / "downloads")

    assert target == (tmp_path / "downloads" / "report.pptx").resolve()
    assert target.read_bytes() == b"PPTX"
    assert list(target.parent.glob("*.tmp")) == []


def test_persist_download_does_not_hide_a_write_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_write(*args: object, **kwargs: object) -> tuple[int, str]:
        raise PermissionError("permission denied")

    monkeypatch.setattr(downloads.tempfile, "mkstemp", fail_write)

    with pytest.raises(OSError, match="carpeta de descargas"):
        downloads.persist_download(b"ZIP", "publication.zip", tmp_path / "downloads")


def test_persist_download_rejects_path_traversal(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="nombre del fichero"):
        downloads.persist_download(b"data", "../report.pptx", tmp_path)


@pytest.mark.parametrize(
    "file_name",
    ["", ".", "..", "/report.pptx", r"..\report.pptx", r"C:\report.pptx", "C:report.pptx", "a\x00"],
)
def test_persist_download_rejects_unsafe_names_before_creating_directory(
    tmp_path: Path, file_name: str
) -> None:
    directory = tmp_path / "downloads"
    with pytest.raises(ValueError, match="nombre del fichero"):
        downloads.persist_download(b"data", file_name, directory)
    assert not directory.exists()


def test_persist_download_keeps_valid_names_and_replaces_existing_file(tmp_path: Path) -> None:
    file_name = "Informe NPS - México.xlsx"
    target = tmp_path / file_name
    target.write_bytes(b"old")

    saved = downloads.persist_download(b"new", file_name, tmp_path)

    assert saved == target.resolve()
    assert saved.read_bytes() == b"new"
    assert list(tmp_path.glob("*.tmp")) == []


def test_persist_download_rejects_symlink_destination(tmp_path: Path) -> None:
    directory = tmp_path / "downloads"
    directory.mkdir()
    outside = tmp_path / "outside.xlsx"
    outside.write_bytes(b"unchanged")
    target = directory / "report.xlsx"
    try:
        target.symlink_to(outside)
    except (OSError, NotImplementedError):
        pytest.skip("El entorno no permite crear enlaces simbólicos.")

    with pytest.raises(OSError, match="carpeta de descargas"):
        downloads.persist_download(b"new", target.name, directory)

    assert outside.read_bytes() == b"unchanged"
    assert target.is_symlink()
    assert list(directory.glob("*.tmp")) == []


def test_persist_download_removes_temporary_after_replace_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path.resolve() / "report.xlsx"
    target.write_bytes(b"old")

    def fail_replace(self: Path, destination: Path) -> Path:
        assert self.name.startswith(".nps-lens-")
        assert self.parent == tmp_path.resolve()
        assert destination == target
        assert self.read_bytes() == b"new"
        raise OSError("private server path")

    monkeypatch.setattr(Path, "replace", fail_replace)
    with pytest.raises(OSError, match="carpeta de descargas") as error:
        downloads.persist_download(b"new", target.name, tmp_path)

    assert "private server path" not in str(error.value)
    assert target.read_bytes() == b"old"
    assert list(tmp_path.glob("*.tmp")) == []
