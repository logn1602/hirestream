"""The day loop that drives every generator subsystem (SPEC §6.1, ADR-0005 §1).

Each simulated day, subsystems advance in a fixed order (workforce, requisitions, job board, ATS,
scheduling) and the sinks write that day's output. The ATS's hires and transfers happen after the
workforce's own step, so requisitions and HRIS see them the same day. Stream events go through the
chaos layer into the delivery queue, flushed one day behind the simulation (ADR-0012).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from hirestream.generator.ats import ATS, ATSTruth
from hirestream.generator.ats_sink import AtsSnapshot
from hirestream.generator.calendar import CalendarEvent
from hirestream.generator.candidates import CandidateRegistry
from hirestream.generator.chaos import ChaosLayer, ChaosTruth
from hirestream.generator.config import GeneratorConfig
from hirestream.generator.delivery import DeliveryQueue, LineSink
from hirestream.generator.hris import HrisExport, HrisTruth
from hirestream.generator.jobboard import JobBoard, JobBoardTruth
from hirestream.generator.manifest import FileEntry
from hirestream.generator.requisitions import GrowthPlan, ReqEvent, Requisitions
from hirestream.generator.scheduling import Scheduler, SchedulingTruth
from hirestream.generator.seeds import SeedPlan
from hirestream.generator.sinks import FileSink
from hirestream.generator.workforce import EventKind, Workforce, WorkforceEvent
from hirestream.generator.world import World

ONE_DAY = timedelta(days=1)


@dataclass(frozen=True)
class SimulationResult:
    events: list[WorkforceEvent]
    event_counts: dict[EventKind, int]
    files: list[FileEntry]  # HRIS snapshots
    stream_files: list[FileEntry]  # bronze stream parts (ADR-0012)
    req_events: list[ReqEvent]
    req_summary: dict[str, int]
    jobboard_summary: dict[str, int]
    ats_summary: dict[str, int]
    ats_snapshot: AtsSnapshot  # the ATS's final state, for the Postgres sink
    scheduling_summary: dict[str, float]
    chaos_summary: dict[str, int]
    # The full truth, for ground_truth.json and the generation report (ADR-0015).
    jobboard_truth: JobBoardTruth
    ats_truth: ATSTruth
    scheduling_truth: SchedulingTruth
    feedback_latencies: list[tuple[float, bool]]  # (hours, overloaded by final weekly load)
    chaos_truth: ChaosTruth
    hris_truth: HrisTruth
    growth_plans: list[GrowthPlan]
    headcount: tuple[int, int]  # employed (not terminated) on sim_start and after sim_end


def simulate(
    config: GeneratorConfig,
    plan: SeedPlan,
    calendar: Mapping[str, CalendarEvent],
    world: World,
    lake_root: Path,
) -> SimulationResult:
    """Run the whole window. `world` is advanced in place and ends in its final state."""
    sim = Simulation(config, plan, calendar, world, lake_root)
    while sim.day <= config.window.sim_end:
        sim.step()
    sim.finish()
    return sim.result()


class Simulation:
    """The day loop, one day at a time: every subsystem, its sinks and the delivery queue.

    A backfill steps through the window and finishes; a backfill that holds days back stops
    early, and the live tail continues it (ADR-0052). Given the files a run already wrote
    (`existing`), the sinks replay: they check that each file they would write is there, with
    the same rows, and write nothing until `go_live`.
    """

    def __init__(
        self,
        config: GeneratorConfig,
        plan: SeedPlan,
        calendar: Mapping[str, CalendarEvent],
        world: World,
        lake_root: Path,
        *,
        existing: Mapping[str, FileEntry] | None = None,
    ) -> None:
        self._config = config
        self._world = world
        self.workforce = Workforce(
            world, config, plan.rng("workforce"), calendar["workforce.reorg"].start
        )
        self.requisitions = Requisitions(config, plan.rng("requisitions"), self.workforce)
        self.candidates = CandidateRegistry(config.ats.reapply_probability)
        self.jobboard = JobBoard(
            config, calendar, plan.rng("jobboard"), self.workforce, self.requisitions,
            self.candidates,
        )  # fmt: skip
        self.scheduler = Scheduler(
            config,
            calendar,
            plan.rng("scheduling"),
            plan.rng("scheduling_chaos"),
            self.workforce,
            self.requisitions,
        )
        self.ats = ATS(
            config,
            plan.rng("ats"),
            plan.faker_seed("ats"),
            self.workforce,
            self.requisitions,
            self.candidates,
            scheduler=self.scheduler,
        )
        self.stream_files = FileSink(
            lake_root, config.output.stream_file_max_events, plan.seed, existing=existing
        )
        self.queue = DeliveryQueue(self.stream_files)
        self.chaos = ChaosLayer(config, calendar, plan.rng("chaos"), self.queue)
        self.hris = HrisExport(
            config, calendar, lake_root, plan.rng("hris_chaos"), self.workforce, existing=existing
        )
        self.day = config.window.sim_start  # the next day to simulate
        self.finished = False
        self._headcount_start = _employed(world)

    def step(self) -> date:
        """Simulate the next day and write what it produced; return that day."""
        day = self.day
        if day > self._config.window.sim_end or self.finished:
            raise ValueError(f"the window ends on {self._config.window.sim_end}")
        changes = self.workforce.step(day)
        req_events = self.requisitions.step(day, changes)
        submissions = self.jobboard.step(day, self.chaos)
        mark = len(self.workforce.events)
        self.ats.step(day, submissions, self.jobboard.expected_views, changes, req_events)
        self.scheduler.step(day, self.chaos)
        starts = self.workforce.events[mark:]  # today's hires and transfers
        self.requisitions.follow(day, starts)
        self.hris.publish(day, [*changes, *starts])
        # One day behind: a later day's events can be stamped hours before its UTC midnight
        # (Bengaluru browses from 18:30 UTC the evening before), never a whole day before.
        self.queue.flush_until(_midnight_ms(day))
        self.day = day + ONE_DAY
        return day

    def go_live(self, transport: LineSink | None = None) -> None:
        """Stop replaying: from now on the sinks write what the steps produce, and `transport`,
        if there is one, gets every stream line that the files do (ADR-0065)."""
        self.stream_files.replaying = False
        self.hris.replaying = False
        if transport is not None:
            self.queue.also_to(transport)

    def finish(self) -> None:
        """After the last day: what the HRIS never exported, and the stream's lag tail."""
        if self.day <= self._config.window.sim_end:
            raise ValueError(f"{self.day} and later are still to simulate")
        self.hris.finish()
        self.queue.close()
        self.finished = True

    def result(self) -> SimulationResult:
        """Everything simulated so far, for the manifest, the ATS sink and the ground truth."""
        workforce, requisitions, scheduler, ats = (
            self.workforce, self.requisitions, self.scheduler, self.ats
        )  # fmt: skip
        return SimulationResult(
            events=workforce.events,
            event_counts=workforce.event_counts(),
            files=self.hris.files,
            stream_files=self.stream_files.files,
            req_events=requisitions.events,
            req_summary=requisitions.summary(),
            jobboard_summary=self.jobboard.truth.summary(),
            ats_summary=ats.truth.summary(),
            scheduling_summary=scheduler.summary(),
            chaos_summary=self.chaos.truth.summary(),
            jobboard_truth=self.jobboard.truth,
            ats_truth=ats.truth,
            scheduling_truth=scheduler.truth,
            feedback_latencies=scheduler.latencies(),
            chaos_truth=self.chaos.truth,
            hris_truth=self.hris.truth,
            growth_plans=requisitions.plans,
            headcount=(self._headcount_start, _employed(self._world)),
            ats_snapshot=AtsSnapshot(
                candidates=list(self.candidates.candidates.values()),
                requisitions=list(requisitions.reqs.values()),
                applications=list(ats.applications.values()),
                offers=list(ats.offers.values()),
                changes=ats.changes,
            ),
        )


def _employed(world: World) -> int:
    return sum(e.employment_status != "terminated" for e in world.employees)


def _midnight_ms(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp() * 1000)
