"""The zip EMR Serverless runs the package from (`--py-files`, ADR-0060).

It holds `hirestream/**/*.py` and, under `hirestream_home/`, the files that ship beside the
package (`contracts/`), which `hirestream.emr_main` unpacks on the cluster. The zip is built the
same way every time: members sorted, one fixed timestamp, one file mode. So equal code gives equal
bytes, and the zip is named by its SHA-256: a submit uploads a package only when the code changed,
and every job run names the exact code it ran.
"""

from __future__ import annotations

import hashlib
import io
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from hirestream import resources

SRC: Final = Path(__file__).resolve().parents[1]  # src/hirestream
HOME_IN_ZIP: Final = "hirestream_home"  # hirestream.emr_main.HOME_IN_ZIP without the slash
SHIPPED_BESIDE: Final = ("contracts",)  # what Spark code reads through resources.home()
REQUIREMENTS: Final = "requirements-spark.txt"
_TIMESTAMP: Final = (1980, 1, 1, 0, 0, 0)  # the earliest a zip can record
_MODE: Final = 0o100644 << 16  # a regular file, rw-r--r--


class PackagingError(RuntimeError):
    """The package can't be built as it stands."""


@dataclass(frozen=True)
class Package:
    data: bytes
    sha256: str
    members: tuple[str, ...]

    @property
    def name(self) -> str:
        return f"hirestream-{self.sha256[:16]}.zip"


def build(src: Path = SRC, home: Path | None = None) -> Package:
    """The package zip, in memory: a few hundred kilobytes."""
    home = resources.home() if home is None else home
    _refuse_dependencies(home / REQUIREMENTS)
    files = dict(_package_files(src))
    for folder in SHIPPED_BESIDE:
        root = home / folder
        if not root.is_dir():
            raise PackagingError(f"no {folder}/ at {root}: it ships beside the package")
        for path in sorted(p for p in root.rglob("*") if p.is_file()):
            files[f"{HOME_IN_ZIP}/{path.relative_to(home).as_posix()}"] = path
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name in sorted(files):
            info = zipfile.ZipInfo(name, date_time=_TIMESTAMP)
            info.external_attr = _MODE
            info.create_system = 3  # Unix, so the mode means the same on every host
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, files[name].read_bytes(), compresslevel=9)
    data = buffer.getvalue()
    return Package(data, hashlib.sha256(data).hexdigest(), tuple(sorted(files)))


def _package_files(src: Path) -> Iterator[tuple[str, Path]]:
    for path in sorted(src.rglob("*.py")):
        if "__pycache__" not in path.parts:
            yield f"hirestream/{path.relative_to(src).as_posix()}", path


def _refuse_dependencies(requirements: Path) -> None:
    """Spark code may use the packages in requirements-spark.txt (ADR-0018). None are listed,
    and the zip doesn't carry any yet; the first one listed has to be vendored here first."""
    try:
        text = requirements.read_text(encoding="utf-8")
    except OSError as exc:
        raise PackagingError(f"cannot read {requirements}: {exc}") from exc
    listed = [line.split("#", 1)[0].strip() for line in text.splitlines()]
    if wanted := [line for line in listed if line]:
        raise PackagingError(
            f"{REQUIREMENTS} lists {', '.join(wanted)}: the package zip doesn't vendor "
            "dependencies yet (ADR-0060)"
        )
