"""Reading a source's live version in tests, the way every reader must (ADR-0024)."""

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from hirestream.transforms.common import manifest, versions
from hirestream.transforms.common.lake import Lake


def table(lake: Lake, source: str, root: str, schema: StructType) -> DataFrame:
    """`root` (e.g. silver/scheduling_events) in the source's live version."""
    return versions.read_live(lake, source, root, schema)


def record_key(lake: Lake, source: str, run_id: str) -> str:
    """A run's record in the source's live version, which must exist."""
    folder = versions.live_key(lake, source, manifest.manifest_root(lake, source))
    assert folder is not None, f"{source} has no live version"
    return manifest.record_key(folder, run_id)
