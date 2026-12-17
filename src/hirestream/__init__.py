"""HireStream: recruiting and internal-mobility data platform for the simulated company Halcyon."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("hirestream")
except PackageNotFoundError:  # the zip EMR Serverless runs carries no metadata (ADR-0060)
    __version__ = "0+unknown"
