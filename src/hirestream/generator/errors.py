"""Errors shared by the generator's entry points."""

from __future__ import annotations


class OutputExistsError(RuntimeError):
    """Generated source data already exists and overwriting was not requested (ADR-0005 §7)."""


class StreamDeliveryError(RuntimeError):
    """A stream sink gave up on records after its retries (ADR-0013)."""


class LiveTailError(RuntimeError):
    """The live tail can't continue the lake's run as asked (ADR-0052)."""


class ReplayMismatchError(LiveTailError):
    """Replaying the run didn't reproduce what the lake or the ats-db holds: another config,
    seed or generator version wrote it (ADR-0052)."""


class OverlapError(LiveTailError):
    """A simulated day's ATS rows are older than the extract's overlap allows: committed, the
    extract could skip them (SPEC §8, ADR-0052)."""
