#!/usr/bin/env python3

"""
Python port of the core cluster scheduling simulator logic.

This file contains the primary classes for the simulation, including:
- Simulator (base discrete-event simulator)
- ClusterSimulator (the main simulation engine)
- Scheduler, SchedulerDesc (logic for schedulers)
- CellState, CellStateDesc, ClaimDelta (cluster resource state)
- Job, Workload, WorkloadDesc (job and workload definitions)
- WorkloadGenerators (for creating synthetic workloads from various sources)
"""

import heapq
import sys
import time
import math
import random
import copy
from threading import Lock, RLock
from abc import ABC, abstractmethod
from collections import deque, defaultdict
from dataclasses import dataclass, field
from typing import List, Dict, Sequence, Any, Optional, Tuple, Callable, Iterable
from threading import Lock

# This replaces org.apache.commons.math.distribution.ExponentialDistributionImpl
# You will need to install scipy: pip install scipy
from scipy.stats import expon

# We'll need to create a 'seed.py' file or object.
# For now, we can create a simple placeholder.
class Seed:
    _seed = 0
    
    @staticmethod
    def set(seed_val: int):
        Seed._seed = seed_val
        random.seed(seed_val)

    @staticmethod
    def get() -> int:
        return Seed._seed

# ==============================================================================
# --- DISCRETE EVENT SIMULATOR -------------------------------------------------
# ==============================================================================

class Simulator(ABC):
    """
    A simple, generic, discrete event simulator.
    """
    def __init__(self, logging: bool = False):
        self.logging = logging
        # self.agenda is a min-heap, storing (time, action_func) tuples
        self.agenda: List[Tuple[float, Callable]] = []
        self._curtime: float = 0.0
        self._event_counter: int = 0

    @property
    def agenda_size(self) -> int:
        return len(self.agenda)

    @property
    def current_time(self) -> float:
        return self._curtime

    def log(self, s: str):
        if self.logging:
            print(f"{self._curtime:.2f} {s}")

    def after_delay(self, delay: float, action: Callable):
        """
        Schedules an action to occur after a specified delay.
        """
        event_time = self.current_time + delay
        event_id = self._event_counter
        self._event_counter += 1
        heapq.heappush(self.agenda, (event_time, event_id, action))

    def _next(self):
        """
        Pops the next event from the agenda and executes it.
        """
        if not self.agenda:
            return

        event_time, event_id, action = heapq.heappop(self.agenda) # <--- UPDATED
        self._curtime = event_time
        action()

    def run(self, run_time: Optional[float] = None, 
            wall_clock_timeout: Optional[float] = None) -> bool:
        """
        Run the simulation.
        
        :param run_time: Stop simulation after this virtual time has passed.
        :param wall_clock_timeout: Stop simulation after this many real-world
                                   seconds have passed.
        :return: True if simulation completed (not timed out).
        """
        self.after_delay(0, 
            lambda: print(f"*** Simulation started, time = {self.current_time}. ***"))
        
        start_wall_time = time.time()

        def has_timed_out() -> bool:
            if wall_clock_timeout is None:
                return False
            
            elapsed = time.time() - start_wall_time
            if elapsed > wall_clock_timeout:
                print(f"Execution timed out after {elapsed:.2f} seconds, ending simulation.")
                return True
            return False

        if run_time is not None:
            while self.agenda and self.current_time <= run_time and not has_timed_out():
                self._next()
        else:
            while self.agenda and not has_timed_out():
                self._next()
                
        print(f"*** Simulation finished running, time = {self.current_time}. ***")
        return not has_timed_out()


# ==============================================================================
# --- JOB & WORKLOAD DEFINITIONS -----------------------------------------------
# ==============================================================================

@dataclass
class Job:
    id: int
    submitted: float
    num_tasks: int
    task_duration: float
    workload_name: str
    cpus_per_task: float
    mem_per_task: float
    is_rigid: bool = False
    
    # Internal simulation state
    unscheduled_tasks: int = field(init=False)
    time_in_queue_till_first_scheduled: float = 0.0
    time_in_queue_till_fully_scheduled: float = 0.0
    last_enqueued: float = 0.0
    last_scheduling_start_time: float = 0.0
    num_scheduling_attempts: int = 0
    num_task_scheduling_attempts: int = 0
    useful_time_scheduling: float = 0.0
    wasted_time_scheduling: float = 0.0

    def __post_init__(self):
        self.unscheduled_tasks = self.num_tasks

    @property
    def cpus_still_needed(self) -> float:
        return self.cpus_per_task * self.unscheduled_tasks

    @property
    def mem_still_needed(self) -> float:
        return self.mem_per_task * self.unscheduled_tasks

    def num_tasks_to_schedule(self, cpus_avail: float, mem_avail: float) -> int:
        if self.cpus_per_task == 0 or self.mem_per_task == 0:
            if cpus_avail > 0 and mem_avail > 0:
                 # Handle zero-resource tasks (e.g. for testing)
                 return self.unscheduled_tasks
            return 0
            
        if cpus_avail < self.cpus_per_task or mem_avail < self.mem_per_task:
            return 0

        max_tasks_by_cpu = math.floor(cpus_avail / self.cpus_per_task)
        max_tasks_by_mem = math.floor(mem_avail / self.mem_per_task)
        
        max_tasks_that_will_fit = min(max_tasks_by_cpu, max_tasks_by_mem)
        return min(self.unscheduled_tasks, int(max_tasks_that_will_fit))

    def update_time_in_queue_stats(self, current_time: float):
        self.time_in_queue_till_fully_scheduled += current_time - self.last_enqueued
        if self.num_scheduling_attempts == 0:
            self.time_in_queue_till_first_scheduled = self.time_in_queue_till_fully_scheduled


class Workload:
    def __init__(self, name: str, jobs: List[Job] = None):
        self.name = name
        self.jobs: List[Job] = jobs if jobs is not None else []

    def get_jobs(self) -> Sequence[Job]:
        return self.jobs

    def add_job(self, job: Job):
        assert job.workload_name == self.name
        self.jobs.append(job)

    def add_jobs(self, jobs: Sequence[Job]):
        for job in jobs:
            self.add_job(job)
    
    @property
    def num_jobs(self) -> int:
        return len(self.jobs)

    @property
    def cpus(self) -> float:
        return sum(j.num_tasks * j.cpus_per_task for j in self.jobs)

    @property
    def mem(self) -> float:
        return sum(j.num_tasks * j.mem_per_task for j in self.jobs)

    def copy(self) -> 'Workload':
        new_workload = Workload(self.name)
        new_workload.add_jobs([copy.copy(job) for job in self.jobs])
        return new_workload

    @property
    def total_job_useful_think_times(self) -> float:
        return sum(j.useful_time_scheduling for j in self.jobs)

    @property
    def total_job_wasted_think_times(self) -> float:
        return sum(j.wasted_time_scheduling for j in self.jobs)

    def _get_percentile(self, values: List[float], percentile: float) -> float:
        if not values:
            return -1.0
        values.sort()
        index = int((len(values) - 1) * percentile)
        return values[index]

    @property
    def avg_job_interarrival_time(self) -> float:
        if len(self.jobs) < 2:
            return 0.0
        
        submitted_times = sorted([j.submitted for j in self.jobs])
        interarrival_times = [submitted_times[i] - submitted_times[i-1] 
                              for i in range(1, len(submitted_times))]
        return sum(interarrival_times) / len(interarrival_times)

    def job_useful_think_times_percentile(self, percentile: float) -> float:
        scheduled_jobs = [j.useful_time_scheduling for j in self.jobs 
                          if j.num_scheduling_attempts > 0]
        return self._get_percentile(scheduled_jobs, percentile)

    def avg_job_queue_time_till_first_scheduled(self) -> float:
        scheduled_jobs = [j for j in self.jobs if j.num_scheduling_attempts > 0]
        if not scheduled_jobs:
            return -1.0
        return sum(j.time_in_queue_till_first_scheduled for j in scheduled_jobs) / len(scheduled_jobs)

    def avg_job_queue_time_till_fully_scheduled(self) -> float:
        scheduled_jobs = [j for j in self.jobs if j.num_scheduling_attempts > 0]
        if not scheduled_jobs:
            return -1.0
        return sum(j.time_in_queue_till_fully_scheduled for j in scheduled_jobs) / len(scheduled_jobs)

    def job_queue_time_till_first_scheduled_percentile(self, percentile: float) -> float:
        queue_times = [j.time_in_queue_till_first_scheduled for j in self.jobs 
                       if j.num_scheduling_attempts > 0]
        return self._get_percentile(queue_times, percentile)

    def job_queue_time_till_fully_scheduled_percentile(self, percentile: float) -> float:
        queue_times = [j.time_in_queue_till_fully_scheduled for j in self.jobs 
                       if j.num_scheduling_attempts > 0]
        return self._get_percentile(queue_times, percentile)

    def num_scheduling_attempts_percentile(self, percentile: float) -> float:
        attempts = [j.num_scheduling_attempts for j in self.jobs 
                    if j.num_scheduling_attempts > 0]
        return self._get_percentile(attempts, percentile)

    def num_task_scheduling_attempts_percentile(self, percentile: float) -> float:
        attempts = [j.num_task_scheduling_attempts for j in self.jobs 
                    if j.num_task_scheduling_attempts > 0]
        return self._get_percentile(attempts, percentile)


# ==============================================================================
# --- SCHEDULER & CELL STATE ---------------------------------------------------
# ==============================================================================

class SchedulerDesc:
    def __init__(self, name: str, 
                 constant_think_times: Dict[str, float], 
                 per_task_think_times: Dict[str, float]):
        self.name = name
        self.constant_think_times = constant_think_times
        self.per_task_think_times = per_task_think_times

@dataclass
class CellStateDesc:
    num_machines: int
    cpus_per_machine: float
    mem_per_machine: float

class Scheduler(ABC):
    def __init__(self, name: str,
                 constant_think_times: Dict[str, float],
                 per_task_think_times: Dict[str, float],
                 num_machines_to_black_list: float):
        assert num_machines_to_black_list >= 0
        self.name = name
        self.constant_think_times = constant_think_times
        self.per_task_think_times = per_task_think_times
        self.num_machines_to_black_list = num_machines_to_black_list
        
        self.pending_queue = deque[Job]()
        self.simulator: 'ClusterSimulator' = None
        self.scheduling: bool = False

        # Job transaction stat counters
        self.num_successful_transactions: int = 0
        self.num_failed_transactions: int = 0
        self.num_retried_transactions: int = 0
        self.daily_success_transactions = defaultdict(int)
        self.daily_failed_transactions = defaultdict(int)
        self.num_jobs_timed_out_scheduling: int = 0
        
        # Task transaction stat counters
        self.num_successful_task_transactions: int = 0
        self.num_failed_task_transactions: int = 0
        self.num_no_resources_found_scheduling_attempts: int = 0
        self.failed_find_victim_attempts: int = 0

        self.candidate_pool_cache: Dict[int, List[int]] = {}
        self.total_useful_time_scheduling: float = 0.0
        self.total_wasted_time_scheduling: float = 0.0
        self.first_attempt_useful_time_scheduling: float = 0.0
        self.first_attempt_wasted_time_scheduling: float = 0.0
        self.daily_useful_time_scheduling = defaultdict(float)
        self.daily_wasted_time_scheduling = defaultdict(float)

        self.per_workload_useful_time_scheduling = defaultdict(float)
        self.per_workload_wasted_time_scheduling = defaultdict(float)
        self.random_number_generator = random.Random(Seed.get())

    def __str__(self) -> str:
        return self.name

    def check_registered(self):
        assert self.simulator is not None, "Simulator must be assigned to Scheduler."

    def add_job(self, job: Job):
        # Ensure defaultdict keys exist
        self.per_workload_useful_time_scheduling[job.workload_name]
        self.per_workload_wasted_time_scheduling[job.workload_name]
        job.last_enqueued = self.simulator.current_time
        # This base class implementation just enqueues the job.
        # Subclasses (Monolithic, Omega) will override this.
        self.pending_queue.append(job)

    def schedule_all_available(self, cell_state: 'CellState', locked: bool) -> List['ClaimDelta']:
        claim_deltas = []
        for m_id in range(cell_state.num_machines):
            cpus_avail = cell_state.available_cpus_per_machine(m_id)
            mem_avail = cell_state.available_mem_per_machine(m_id)
            if cpus_avail > 0.0 or mem_avail > 0.0:
                claim_delta = ClaimDelta(scheduler=self,
                                         machine_id=m_id,
                                         machine_seq_num=cell_state.machine_seq_nums[m_id],
                                         duration=-1.0, # Duration doesn't matter for offers
                                         cpus=cpus_avail,
                                         mem=mem_avail)
                claim_delta.apply(cell_state, locked)
                claim_deltas.append(claim_delta)
        return claim_deltas

    def schedule_job(self, job: Job, cell_state: 'CellState') -> List['ClaimDelta']:
        assert self.simulator is not None
        assert cell_state is not None
        assert job.cpus_per_task <= cell_state.cpus_per_machine
        assert job.mem_per_task <= cell_state.mem_per_machine
        
        claim_deltas = []
        
        if cell_state.num_machines not in self.candidate_pool_cache:
            self.candidate_pool_cache[cell_state.num_machines] = list(range(cell_state.num_machines))
        
        candidate_pool = self.candidate_pool_cache[cell_state.num_machines]
        
        num_remaining_tasks = job.unscheduled_tasks
        remaining_candidates = max(0, int(cell_state.num_machines - self.num_machines_to_black_list))
        
        while num_remaining_tasks > 0 and remaining_candidates > 0:
            candidate_index = self.random_number_generator.randrange(remaining_candidates)
            curr_mach_id = candidate_pool[candidate_index]
            
            if (cell_state.available_cpus_per_machine(curr_mach_id) >= job.cpus_per_task and
                cell_state.available_mem_per_machine(curr_mach_id) >= job.mem_per_task):
                
                claim_delta = ClaimDelta(scheduler=self,
                                         machine_id=curr_mach_id,
                                         machine_seq_num=cell_state.machine_seq_nums[curr_mach_id],
                                         duration=job.task_duration,
                                         cpus=job.cpus_per_task,
                                         mem=job.mem_per_task)
                claim_delta.apply(cell_state, locked=False)
                claim_deltas.append(claim_delta)
                num_remaining_tasks -= 1
            else:
                self.failed_find_victim_attempts += 1
                # Swap candidate to the end of the line
                candidate_pool[candidate_index], candidate_pool[remaining_candidates - 1] = \
                    candidate_pool[remaining_candidates - 1], candidate_pool[candidate_index]
                remaining_candidates -= 1
                
        return claim_deltas

    @property
    def job_queue_size(self) -> int:
        return len(self.pending_queue)

    @property
    def is_multi_path(self) -> bool:
        return (len(set(self.constant_think_times.values())) > 1 or
                len(set(self.per_task_think_times.values())) > 1)

    def _add_daily_time_scheduling(self, counter: Dict[int, float], time_scheduling: float):
        index = int(math.floor(self.simulator.current_time / 86400))
        counter[index] = counter.get(index, 0.0) + time_scheduling

    def record_useful_time_scheduling(self, job: Job, time_scheduling: float, is_first_sched_attempt: bool):
        self.check_registered()
        
        self.total_useful_time_scheduling += time_scheduling
        self._add_daily_time_scheduling(self.daily_useful_time_scheduling, time_scheduling)
        if is_first_sched_attempt:
            self.first_attempt_useful_time_scheduling += time_scheduling
            
        self.simulator.log(f"Recorded {time_scheduling:.2f}s of {self.name} useful think time, total: {self.total_useful_time_scheduling:.2f}")
        
        job.useful_time_scheduling += time_scheduling
        self.per_workload_useful_time_scheduling[job.workload_name] += time_scheduling

    def record_wasted_time_scheduling(self, job: Job, time_scheduling: float, is_first_sched_attempt: bool):
        self.check_registered()
        
        self.total_wasted_time_scheduling += time_scheduling
        self._add_daily_time_scheduling(self.daily_wasted_time_scheduling, time_scheduling)
        if is_first_sched_attempt:
            self.first_attempt_wasted_time_scheduling += time_scheduling
            
        job.wasted_time_scheduling += time_scheduling
        self.per_workload_wasted_time_scheduling[job.workload_name] += time_scheduling

    def get_think_time(self, job: Job) -> float:
        assert job.workload_name in self.constant_think_times
        assert job.workload_name in self.per_task_think_times
        
        return (self.constant_think_times[job.workload_name] +
                self.per_task_think_times[job.workload_name] * job.unscheduled_tasks)


class ClaimDelta:
    def __init__(self, scheduler: Scheduler, machine_id: int, machine_seq_num: int, 
                 duration: float, cpus: float, mem: float):
        self.scheduler = scheduler
        self.machine_id = machine_id
        self.machine_seq_num = machine_seq_num
        self.duration = duration
        self.cpus = cpus
        self.mem = mem

    def apply(self, cell_state: 'CellState', locked: bool):
        cell_state.assign_resources(self.scheduler, self.machine_id, self.cpus, self.mem, locked)
        cell_state.machine_seq_nums[self.machine_id] += 1

    def unapply(self, cell_state: 'CellState', locked: bool = False):
        cell_state.free_resources(self.scheduler, self.machine_id, self.cpus, self.mem, locked)

@dataclass
class CommitResult:
    committed_deltas: Sequence[ClaimDelta]
    conflicted_deltas: Sequence[ClaimDelta]

class CellState:
    def __init__(self, num_machines: int, cpus_per_machine: float, mem_per_machine: float,
                 conflict_mode: str, transaction_mode: str):
        assert conflict_mode in ["resource-fit", "sequence-numbers"]
        assert transaction_mode in ["all-or-nothing", "incremental"]
        
        self.num_machines = num_machines
        self.cpus_per_machine = cpus_per_machine
        self.mem_per_machine = mem_per_machine
        self.conflict_mode = conflict_mode
        self.transaction_mode = transaction_mode
        self.simulator: 'ClusterSimulator' = None

        self.allocated_cpus_per_machine = [0.0] * num_machines
        self.allocated_mem_per_machine = [0.0] * num_machines
        self.machine_seq_nums = [0] * num_machines

        self.occupied_cpus = defaultdict(float)
        self.occupied_mem = defaultdict(float)
        self.locked_cpus = defaultdict(float)
        self.locked_mem = defaultdict(float)

        self.total_occupied_cpus: float = 0.0
        self.total_occupied_mem: float = 0.0
        self.total_locked_cpus: float = 0.0
        self.total_locked_mem: float = 0.0

    @property
    def total_cpus(self) -> float:
        return self.num_machines * self.cpus_per_machine

    @property
    def total_mem(self) -> float:
        return self.num_machines * self.mem_per_machine

    @property
    def available_cpus(self) -> float:
        return self.total_cpus - (self.total_occupied_cpus + self.total_locked_cpus)

    @property
    def available_mem(self) -> float:
        return self.total_mem - (self.total_occupied_mem + self.total_locked_mem)

    def available_cpus_per_machine(self, machine_id: int) -> float:
        return self.cpus_per_machine - self.allocated_cpus_per_machine[machine_id]

    def available_mem_per_machine(self, machine_id: int) -> float:
        return self.mem_per_machine - self.allocated_mem_per_machine[machine_id]

    def assign_resources(self, scheduler: Scheduler, machine_id: int, 
                         cpus: float, mem: float, locked: bool):
        
        if locked:
            self.locked_cpus[scheduler.name] += cpus
            self.locked_mem[scheduler.name] += mem
            self.total_locked_cpus += cpus
            self.total_locked_mem += mem
        else:
            self.occupied_cpus[scheduler.name] += cpus
            self.occupied_mem[scheduler.name] += mem
            self.total_occupied_cpus += cpus
            self.total_occupied_mem += mem

        assert self.available_cpus_per_machine(machine_id) >= cpus - 0.000001
        assert self.available_mem_per_machine(machine_id) >= mem - 0.000001
        
        self.allocated_cpus_per_machine[machine_id] += cpus
        self.allocated_mem_per_machine[machine_id] += mem

    def free_resources(self, scheduler: Scheduler, machine_id: int, 
                       cpus: float, mem: float, locked: bool):
        
        if locked:
            assert self.locked_cpus[scheduler.name] >= cpus - 0.000001
            assert self.locked_mem[scheduler.name] >= mem - 0.000001
            self.locked_cpus[scheduler.name] -= cpus
            self.locked_mem[scheduler.name] -= mem
            self.total_locked_cpus -= cpus
            self.total_locked_mem -= mem
        else:
            assert self.occupied_cpus[scheduler.name] >= cpus - 0.000001
            assert self.occupied_mem[scheduler.name] >= mem - 0.000001
            self.occupied_cpus[scheduler.name] -= cpus
            self.occupied_mem[scheduler.name] -= mem
            self.total_occupied_cpus -= cpus
            self.total_occupied_mem -= mem

        self.allocated_cpus_per_machine[machine_id] -= cpus
        self.allocated_mem_per_machine[machine_id] -= mem

    def copy(self) -> 'CellState':
        new_cell_state = CellState(self.num_machines, self.cpus_per_machine,
                                   self.mem_per_machine, self.conflict_mode,
                                   self.transaction_mode)
        
        new_cell_state.allocated_cpus_per_machine = list(self.allocated_cpus_per_machine)
        new_cell_state.allocated_mem_per_machine = list(self.allocated_mem_per_machine)
        new_cell_state.machine_seq_nums = list(self.machine_seq_nums)
        new_cell_state.occupied_cpus = self.occupied_cpus.copy()
        new_cell_state.occupied_mem = self.occupied_mem.copy()
        new_cell_state.locked_cpus = self.locked_cpus.copy()
        new_cell_state.locked_mem = self.locked_mem.copy()
        new_cell_state.total_occupied_cpus = self.total_occupied_cpus
        new_cell_state.total_occupied_mem = self.total_occupied_mem
        new_cell_state.total_locked_cpus = self.total_locked_cpus
        new_cell_state.total_locked_mem = self.total_locked_mem
        
        return new_cell_state

    def commit(self, deltas: Sequence[ClaimDelta], schedule_end_event: bool = False) -> CommitResult:
        rollback = False
        applied_deltas = []
        conflict_deltas = []

        for d in deltas:
            if self.causes_conflict(d):
                self.simulator.log(f"delta (sched-{d.scheduler} mach-{d.machine_id} seq-{d.machine_seq_num}) caused conflict.")
                conflict_deltas.append(d)
                if self.transaction_mode == "all-or-nothing":
                    rollback = True
                    break
                elif self.transaction_mode == "incremental":
                    pass # Just skip this delta
            else:
                d.apply(cell_state=self, locked=False)
                applied_deltas.append(d)
        
        if rollback:
            self.simulator.log(f"Rolling back {len(applied_deltas)} deltas.")
            for d in applied_deltas:
                d.unapply(cell_state=self, locked=False)
            # All deltas are considered conflicted
            conflict_deltas.extend(applied_deltas)
            applied_deltas = []
            
        if schedule_end_event:
            self.schedule_end_events(applied_deltas)
            
        return CommitResult(applied_deltas, conflict_deltas)

    def schedule_end_events(self, claim_deltas: Sequence[ClaimDelta]):
        assert self.simulator is not None, "Simulator must be non-null in CellState."
        
        for delta in claim_deltas:
            # Need to capture delta in a closure correctly
            def create_end_action(d: ClaimDelta):
                def end_action():
                    d.unapply(self.simulator.cell_state)
                    self.simulator.log(f"Task from {d.scheduler.name} finished. "
                                       f"Freeing {d.cpus} cpus, {d.mem} mem.")
                return end_action

            self.simulator.after_delay(delta.duration, create_end_action(delta))

    def causes_conflict(self, delta: ClaimDelta) -> bool:
        if self.conflict_mode == "sequence-numbers":
            return delta.machine_seq_num != self.machine_seq_nums[delta.machine_id]
        elif self.conflict_mode == "resource-fit":
            return (self.available_cpus_per_machine(delta.machine_id) < delta.cpus or
                    self.available_mem_per_machine(delta.machine_id) < delta.mem)
        else:
            raise ValueError(f"Unrecognized conflictMode {self.conflict_mode}")


# ==============================================================================
# --- CLUSTER SIMULATOR --------------------------------------------------------
# ==============================================================================

class ClusterSimulatorDesc(ABC):
    def __init__(self, run_time: float):
        self.run_time = run_time
    
    @abstractmethod
    def new_simulator(self, constant_think_time: float,
                      per_task_think_time: float,
                      black_list_percent: float,
                      scheduler_workloads_to_sweep_over: Dict[str, List[str]],
                      workload_to_scheduler_map: Dict[str, List[str]],
                      cell_state_desc: CellStateDesc,
                      workloads: Sequence[Workload],
                      prefill_workloads: Sequence[Workload],
                      logging: bool = False) -> 'ClusterSimulator':
        pass


class ClusterSimulator(Simulator):
    def __init__(self, cell_state: CellState,
                 schedulers: Dict[str, Scheduler],
                 workload_to_scheduler_map: Dict[str, List[str]],
                 workloads: Sequence[Workload],
                 prefill_workloads: Sequence[Workload],
                 logging: bool = False,
                 monitor_utilization: bool = True,
                 monitoring_period: float = 1.0):
        
        super().__init__(logging)
        
        assert schedulers, "At least one scheduler must be provided."
        assert workload_to_scheduler_map, "No workload->scheduler map setup."
        
        self.cell_state = cell_state
        self.schedulers = schedulers
        self.workload_to_scheduler_map = workload_to_scheduler_map
        self.workloads = workloads
        self.prefill_workloads = prefill_workloads
        self.monitor_utilization = monitor_utilization
        self.monitoring_period = monitoring_period
        
        # Check that all mappings are valid
        for scheduler_names in workload_to_scheduler_map.values():
            for name in scheduler_names:
                assert name in schedulers, f"Scheduler '{name}' not registered."
        
        # Set up pointers to this simulator
        self.cell_state.simulator = self
        for scheduler in self.schedulers.values():
            scheduler.simulator = self

        # Utilization monitoring
        self.sum_cpu_utilization: float = 0.0
        self.sum_mem_utilization: float = 0.0
        self.sum_cpu_locked: float = 0.0
        self.sum_mem_locked: float = 0.0
        self.num_monitoring_measurements: int = 0
        self.round_robin_counter: int = 0

        self._prefill_cell()
        self._load_workloads()

    def _prefill_cell(self):
        """Prefills jobs that exist at the beginning of the simulation."""
        
        # Create a dummy scheduler for prefill jobs
        class PrefillScheduler(Scheduler):
            def __init__(self):
                super().__init__(name="prefillScheduler",
                                 constant_think_times={},
                                 per_task_think_times={},
                                 num_machines_to_black_list=0)
        
        prefill_scheduler = PrefillScheduler()
        prefill_scheduler.simulator = self
        
        print(f"Prefilling cell-state with {len(self.prefill_workloads)} workloads.")
        for workload in self.prefill_workloads:
            print(f"Prefilling cell-state with {workload.num_jobs} jobs from {workload.name}.")
            for job in workload.get_jobs():
                if (job.cpus_per_task > self.cell_state.cpus_per_machine or
                    job.mem_per_task > self.cell_state.mem_per_machine):
                    print(f"IGNORING PREFILL JOB: {job.id} (too large)")
                else:
                    claim_deltas = prefill_scheduler.schedule_job(job, self.cell_state)
                    self.cell_state.schedule_end_events(claim_deltas)

    def _load_workloads(self):
        """Schedules all jobs in the workloads to be submitted."""
        for workload in self.workloads:
            num_skipped = 0
            num_loaded = 0
            for job in workload.get_jobs():
                scheduler = self.get_scheduler_for_workload_name(job.workload_name)
                if scheduler is None:
                    self.log(f"Warning: Skipping job {job.id} from {job.workload_name} (no scheduler).")
                    num_skipped += 1
                else:
                    # Check for jobs that are too large
                    if (job.cpus_per_task * job.num_tasks > self.cell_state.total_cpus or
                        job.mem_per_task * job.num_tasks > self.cell_state.total_mem):
                        print(f"WARNING: Job {job.id} is larger than total cell resources.")

                    # Schedule the job submission event
                    def create_submit_action(s: Scheduler, j: Job):
                        return lambda: s.add_job(j)
                    
                    delay = job.submitted - self.current_time
                    self.after_delay(delay, create_submit_action(scheduler, job))
                    num_loaded += 1
            
            print(f"Loaded {num_loaded} jobs from workload {workload.name}, skipped {num_skipped}.")

    def get_scheduler_for_workload_name(self, workload_name: str) -> Optional[Scheduler]:
        scheduler_names = self.workload_to_scheduler_map.get(workload_name)
        if not scheduler_names:
            return None
        
        self.round_robin_counter += 1
        name = scheduler_names[self.round_robin_counter % len(scheduler_names)]
        return self.schedulers[name]

    @property
    def avg_cpu_utilization(self) -> float:
        return self.sum_cpu_utilization / self.num_monitoring_measurements if self.num_monitoring_measurements > 0 else 0.0

    @property
    def avg_mem_utilization(self) -> float:
        return self.sum_mem_utilization / self.num_monitoring_measurements if self.num_monitoring_measurements > 0 else 0.0

    @property
    def avg_cpu_locked(self) -> float:
        return self.sum_cpu_locked / self.num_monitoring_measurements if self.num_monitoring_measurements > 0 else 0.0

    @property
    def avg_mem_locked(self) -> float:
        return self.sum_mem_locked / self.num_monitoring_measurements if self.num_monitoring_measurements > 0 else 0.0

    def measure_utilization(self):
        self.num_monitoring_measurements += 1
        self.sum_cpu_utilization += self.cell_state.total_occupied_cpus
        self.sum_mem_utilization += self.cell_state.total_occupied_mem
        self.sum_cpu_locked += self.cell_state.total_locked_cpus
        self.sum_mem_locked += self.cell_state.total_locked_mem
        
        self.log(f"Avg cpu util (measurement {self.num_monitoring_measurements}): {self.avg_cpu_utilization:.2f}")

        # Reschedule monitoring event if simulation is not over
        if self.agenda:
            self.after_delay(self.monitoring_period, self.measure_utilization)

    def run(self, run_time: Optional[float] = None, 
            wall_clock_timeout: Optional[float] = None) -> bool:
        assert self.current_time == 0.0, "currentTime must be 0 at run time"
        for scheduler in self.schedulers.values():
            assert scheduler.job_queue_size == 0, "Schedulers cannot have jobs at start"
            
        if self.monitor_utilization:
            self.after_delay(0.0, self.measure_utilization)
            
        return super().run(run_time, wall_clock_timeout)

# ==============================================================================
# --- UNIQUE ID GENERATOR (Singleton) ------------------------------------------
# ==============================================================================

class _UniqueIDGenerator:
    def __init__(self):
        self._counter = 0
        self._lock = Lock()
    
    def get_unique_id(self) -> int:
        with self._lock:
            self._counter += 1
            return self._counter

UniqueIDGenerator = _UniqueIDGenerator()

# ==============================================================================
# --- WORKLOAD GENERATORS ------------------------------------------------------
# ==============================================================================

@dataclass
class WorkloadDesc:
    cell: str
    assignment_policy: str
    workload_generators: List['WorkloadGenerator']
    cell_state_desc: CellStateDesc
    prefill_workload_generators: List['WorkloadGenerator'] = field(default_factory=list)

    def __post_init__(self):
        assert " " not in self.cell
        assert " " not in self.assignment_policy


class WorkloadGenerator(ABC):
    def __init__(self, workload_name: str):
        self.workload_name = workload_name
        self._lock = Lock() # For thread-safe newWorkload generation

    @abstractmethod
    def new_workload(self, time_window: float,
                     max_cpus: Optional[float] = None,
                     max_mem: Optional[float] = None,
                     updated_avg_job_interarrival_time: Optional[float] = None) -> Workload:
        pass


class UniformWorkloadGenerator(WorkloadGenerator):
    def __init__(self, workload_name: str,
                 init_job_interarrival_time: float,
                 tasks_per_job: int,
                 job_duration: float,
                 cpus_per_task: float,
                 mem_per_task: float,
                 is_rigid: bool = False):
        super().__init__(workload_name)
        self.init_job_interarrival_time = init_job_interarrival_time
        self.tasks_per_job = tasks_per_job
        self.job_duration = job_duration
        self.cpus_per_task = cpus_per_task
        self.mem_per_task = mem_per_task
        self.is_rigid = is_rigid

    def _new_job(self, submission_time: float) -> Job:
        return Job(id=UniqueIDGenerator.get_unique_id(),
                   submitted=submission_time,
                   num_tasks=self.tasks_per_job,
                   task_duration=self.job_duration,
                   workload_name=self.workload_name,
                   cpus_per_task=self.cpus_per_task,
                   mem_per_task=self.mem_per_task,
                   is_rigid=self.is_rigid)

    def new_workload(self, time_window: float,
                     max_cpus: Optional[float] = None,
                     max_mem: Optional[float] = None,
                     updated_avg_job_interarrival_time: Optional[float] = None) -> Workload:
        with self._lock:
            assert time_window >= 0
            job_interarrival_time = updated_avg_job_interarrival_time or self.init_job_interarrival_time
            workload = Workload(self.workload_name)
            next_job_submission_time = 0.0
            
            while next_job_submission_time < time_window:
                job = self._new_job(next_job_submission_time)
                workload.add_job(job)
                next_job_submission_time += job_interarrival_time
            return workload


class ExpExpExpWorkloadGenerator(WorkloadGenerator):
    def __init__(self, workload_name: str,
                 init_avg_job_interarrival_time: float,
                 avg_tasks_per_job: float,
                 avg_job_duration: float,
                 avg_cpus_per_task: float,
                 avg_mem_per_task: float):
        super().__init__(workload_name)
        self.init_avg_job_interarrival_time = init_avg_job_interarrival_time
        self.avg_tasks_per_job = avg_tasks_per_job
        self.avg_job_duration = avg_job_duration
        self.avg_cpus_per_task = avg_cpus_per_task
        self.avg_mem_per_task = avg_mem_per_task

    def _new_job(self, submission_time: float) -> Job:
        # Use scale parameter, which is the mean (1/lambda)
        dur = 0.0
        while dur <= 0.0:
            dur = expon.rvs(scale=self.avg_job_duration)
            
        num_tasks = 0
        while num_tasks <= 0:
            num_tasks = math.ceil(expon.rvs(scale=self.avg_tasks_per_job))
            
        return Job(id=UniqueIDGenerator.get_unique_id(),
                   submitted=submission_time,
                   num_tasks=int(num_tasks),
                   task_duration=dur,
                   workload_name=self.workload_name,
                   cpus_per_task=self.avg_cpus_per_task,
                   mem_per_task=self.avg_mem_per_task)

    def new_workload(self, time_window: float,
                     max_cpus: Optional[float] = None,
                     max_mem: Optional[float] = None,
                     updated_avg_job_interarrival_time: Optional[float] = None) -> Workload:
        with self._lock:
            assert time_window >= 0
            avg_job_interarrival_time = updated_avg_job_interarrival_time or self.init_avg_job_interarrival_time
            
            workload = Workload(self.workload_name)
            next_job_submission_time = expon.rvs(scale=avg_job_interarrival_time)
            
            while next_job_submission_time < time_window:
                job = self._new_job(next_job_submission_time)
                workload.add_job(job)
                next_job_submission_time += expon.rvs(scale=avg_job_interarrival_time)
            return workload


# ==============================================================================
# --- TRACE-BASED GENERATORS & CACHES (Singletons) -----------------------------
# ==============================================================================

class _DistCache:
    def __init__(self):
        self.distributions: Dict[Tuple[str, str], List[float]] = {}
        self._lock = Lock()

    def get_distribution(self, workload_name: str, trace_file_name: str) -> List[float]:
        with self._lock:
            key = (workload_name, trace_file_name)
            if key not in self.distributions:
                self.distributions[key] = self._build_dist(workload_name, trace_file_name)
            return self.distributions[key]

    def _build_dist(self, workload_name: str, trace_file_name: str) -> List[float]:
        assert workload_name in ["Batch", "Service"]
        data_points = []
        
        print(f"Building distribution from tracefile: {trace_file_name}")
        try:
            with open(trace_file_name, 'r') as f:
                for line in f:
                    parts = line.split()
                    is_service_job = parts[2] == "1"
                    data_point = float(parts[3])
                    
                    if (is_service_job and workload_name == "Service") or \
                       (not is_service_job and workload_name == "Batch"):
                        data_points.append(data_point)
        except FileNotFoundError:
            print(f"ERROR: Trace file not found: {trace_file_name}", file=sys.stderr)
            return []
        except Exception as e:
            print(f"ERROR reading trace file {trace_file_name}: {e}", file=sys.stderr)
            return []

        assert data_points, f"Trace file {trace_file_name} for {workload_name} yielded no data."
        
        print(f"Read {len(data_points)} data points. Constructing distribution.")
        data_points.sort()
        
        ref_distribution = [0.0] * 1001
        for i in range(1001):
            index = int((len(data_points) - 1) * (i / 1000.0))
            ref_distribution[i] = data_points[index]
            
        return ref_distribution

DistCache = _DistCache()


class _PrefillJobListsCache:
    def __init__(self):
        self.job_lists = {}
        self.cpus_per_task_distributions = {}
        self.mem_per_task_distributions = {}
        self._lock = RLock() 

    def get_or_load_jobs(self, workload_name: str, trace_file_name: str) -> Iterable[Job]:
        with self._lock:
            key = (workload_name, trace_file_name)
            if key not in self.job_lists:
                new_jobs = {} # Store by JobID to link start/end events
                try:
                    with open(trace_file_name, 'r') as f:
                        for line in f:
                            parts = line.split()
                            event_type = parts[0]
                            timestamp = float(parts[1])
                            job_id_str = parts[2]
                            is_high_priority = parts[3] == "1"
                            scheduling_class = int(parts[4])
                            
                            is_service_job = (is_high_priority and scheduling_class not in [0, 1])
                            
                            job_workload_name = ""
                            if is_service_job:
                                job_workload_name = "PrefillService"
                            else:
                                job_workload_name = "PrefillBatch"

                            if workload_name == "PrefillBatchService" or job_workload_name == workload_name:
                                if event_type == "11": # Job submit
                                    num_tasks = int(parts[5])
                                    cpus_per_job = float(parts[6])
                                    mem_per_job_gb = float(parts[7]) / 1024**3
                                    
                                    new_job = Job(id=UniqueIDGenerator.get_unique_id(),
                                                  submitted=0.0,
                                                  num_tasks=num_tasks,
                                                  task_duration=-1.0, # Flag for update
                                                  workload_name=workload_name,
                                                  cpus_per_task=cpus_per_job / num_tasks if num_tasks > 0 else 0,
                                                  mem_per_task=mem_per_job_gb / num_tasks if num_tasks > 0 else 0)
                                    new_jobs[job_id_str] = new_job
                                elif event_type == "12": # Job end
                                    if job_id_str in new_jobs:
                                        new_jobs[job_id_str].task_duration = timestamp
                                else:
                                    print(f"Warning: Invalid trace event type {event_type}", file=sys.stderr)
                except FileNotFoundError:
                    print(f"ERROR: Prefill trace file not found: {trace_file_name}", file=sys.stderr)
                
                print(f"Loaded {len(new_jobs)} new prefill jobs from {trace_file_name}")
                self.job_lists[key] = list(new_jobs.values())

            # Return a copy
            return [copy.copy(job) for job in self.job_lists[key]]
            
    def get_jobs(self, workload_name: str, trace_file_name: str, time_window: float) -> Iterable[Job]:
        jobs = self.get_or_load_jobs(workload_name, trace_file_name)
        for job in jobs:
            if job.task_duration == -1:
                job.task_duration = time_window
        return jobs

    def _build_dist_from_data(self, data_points: List[float]) -> List[float]:
        assert data_points, "data_points must not be empty"
        data_points.sort()
        ref_distribution = [0.0] * 1001
        for i in range(1001):
            index = int((len(data_points) - 1) * (i / 1000.0))
            ref_distribution[i] = data_points[index]
        return ref_distribution

    def get_cpus_per_task_distribution(self, workload_name: str, trace_file_name: str) -> List[float]:
        with self._lock:
            if trace_file_name not in self.cpus_per_task_distributions:
                jobs = self.get_or_load_jobs("Prefill" + workload_name, trace_file_name)
                cpus_data = [j.cpus_per_task for j in jobs if j.num_tasks > 0]
                self.cpus_per_task_distributions[trace_file_name] = self._build_dist_from_data(cpus_data)
            return self.cpus_per_task_distributions[trace_file_name]

    def get_mem_per_task_distribution(self, workload_name: str, trace_file_name: str) -> List[float]:
        with self._lock:
            if trace_file_name not in self.mem_per_task_distributions:
                jobs = self.get_or_load_jobs("Prefill" + workload_name, trace_file_name)
                mem_data = [j.mem_per_task for j in jobs if j.num_tasks > 0]
                self.mem_per_task_distributions[trace_file_name] = self._build_dist_from_data(mem_data)
            return self.mem_per_task_distributions[trace_file_name]

PrefillJobListsCache = _PrefillJobListsCache()


class _TraceBasedWLGenerator(WorkloadGenerator):
    """
    Base class for generators that sample from empirical distributions.
    """
    def __init__(self, workload_name: str):
        super().__init__(workload_name)
        self.random_number_generator = random.Random(Seed.get())

    def _get_quantile(self, emp_distribution: List[float], value: float) -> float:
        assert 0.0 <= value <= 1.0
        if not emp_distribution:
            return 0.0
            
        raw_index = value * (len(emp_distribution) - 1)
        interp_amount = raw_index % 1
        
        if interp_amount == 0:
            return emp_distribution[int(raw_index)]
        else:
            below = emp_distribution[int(math.floor(raw_index))]
            above = emp_distribution[int(math.ceil(raw_index))]
            return below + interp_amount * (above - below) # Fixed interpolation

    @abstractmethod
    def _new_job(self, submission_time: float) -> Job:
        pass

    def new_workload(self, time_window: float,
                     max_cpus: Optional[float] = None,
                     max_mem: Optional[float] = None,
                     updated_avg_job_interarrival_time: Optional[float] = None) -> Workload:
        with self._lock:
            assert time_window >= 0
            assert max_cpus is None, "max_cpus not supported in TraceBasedGenerators"
            assert max_mem is None, "max_mem not supported in TraceBasedGenerators"

            self.random_number_generator.seed(Seed.get())
            workload = Workload(self.workload_name)
            
            interarrival_dist = self._get_interarrival_dist()
            
            next_job_submission_time = self._get_quantile(interarrival_dist, self.random_number_generator.random())
            
            while next_job_submission_time < time_window:
                job = self._new_job(next_job_submission_time)
                workload.add_job(job)
                
                interarrival_scale = updated_avg_job_interarrival_time or 1.0
                next_job_submission_time += interarrival_scale * self._get_quantile(interarrival_dist, self.random_number_generator.random())
            
            return workload

    @abstractmethod
    def _get_interarrival_dist(self) -> List[float]:
        pass


class InterarrivalTimeTraceExpExpWLGenerator(_TraceBasedWLGenerator):
    def __init__(self, workload_name: str,
                 trace_file_name: str,
                 avg_tasks_per_job: float,
                 avg_job_duration: float,
                 avg_cpus_per_task: float,
                 avg_mem_per_task: float,
                 max_cpus_per_task: float,
                 max_mem_per_task: float):
        super().__init__(workload_name)
        self.interarrival_dist = DistCache.get_distribution(workload_name, trace_file_name)
        self.avg_tasks_per_job = avg_tasks_per_job
        self.avg_job_duration = avg_job_duration
        self.avg_cpus_per_task = avg_cpus_per_task
        self.avg_mem_per_task = avg_mem_per_task
        self.max_cpus_per_task = max_cpus_per_task
        self.max_mem_per_task = max_mem_per_task
        
    def _get_interarrival_dist(self) -> List[float]:
        return self.interarrival_dist

    def _new_job(self, submission_time: float) -> Job:
        dur = 0.0
        while dur <= 0.0:
            dur = expon.rvs(scale=self.avg_job_duration)
        
        num_tasks = 0
        while num_tasks <= 0:
            num_tasks = math.ceil(expon.rvs(scale=self.avg_tasks_per_job))
            
        cpus_per_task = expon.rvs(scale=self.avg_cpus_per_task)
        while cpus_per_task >= self.max_cpus_per_task or cpus_per_task <= 0.0:
            cpus_per_task = expon.rvs(scale=self.avg_cpus_per_task)
            
        mem_per_task = expon.rvs(scale=self.avg_mem_per_task)
        while mem_per_task >= self.max_mem_per_task or mem_per_task <= 0.0:
            mem_per_task = expon.rvs(scale=self.avg_mem_per_task)

        return Job(id=UniqueIDGenerator.get_unique_id(),
                   submitted=submission_time,
                   num_tasks=int(num_tasks),
                   task_duration=dur,
                   workload_name=self.workload_name,
                   cpus_per_task=cpus_per_task,
                   mem_per_task=mem_per_task)


class TraceWLGenerator(_TraceBasedWLGenerator):
    def __init__(self, workload_name: str,
                 interarrival_trace_file_name: str,
                 tasks_per_job_trace_file_name: str,
                 job_duration_trace_file_name: str,
                 avg_cpus_per_task: float,
                 avg_mem_per_task: float,
                 max_cpus_per_task: float,
                 max_mem_per_task: float):
        super().__init__(workload_name)
        self.interarrival_dist = DistCache.get_distribution(workload_name, interarrival_trace_file_name)
        self.tasks_per_job_dist = DistCache.get_distribution(workload_name, tasks_per_job_trace_file_name)
        self.job_duration_dist = DistCache.get_distribution(workload_name, job_duration_trace_file_name)
        self.avg_cpus_per_task = avg_cpus_per_task
        self.avg_mem_per_task = avg_mem_per_task
        self.max_cpus_per_task = max_cpus_per_task
        self.max_mem_per_task = max_mem_per_task

    def _get_interarrival_dist(self) -> List[float]:
        return self.interarrival_dist

    def _new_job(self, submission_time: float) -> Job:
        dur = 0.0
        while dur <= 0.0:
            dur = self._get_quantile(self.job_duration_dist, self.random_number_generator.random())
        
        num_tasks = 0
        while num_tasks <= 0:
            num_tasks = math.ceil(self._get_quantile(self.tasks_per_job_dist, self.random_number_generator.random()))
            
        cpus_per_task = expon.rvs(scale=self.avg_cpus_per_task)
        while cpus_per_task >= self.max_cpus_per_task or cpus_per_task <= 0.0:
            cpus_per_task = expon.rvs(scale=self.avg_cpus_per_task)
            
        mem_per_task = expon.rvs(scale=self.avg_mem_per_task)
        while mem_per_task >= self.max_mem_per_task or mem_per_task <= 0.0:
            mem_per_task = expon.rvs(scale=self.avg_mem_per_task)

        return Job(id=UniqueIDGenerator.get_unique_id(),
                   submitted=submission_time,
                   num_tasks=int(num_tasks),
                   task_duration=dur,
                   workload_name=self.workload_name,
                   cpus_per_task=cpus_per_task,
                   mem_per_task=mem_per_task)


class TraceAllWLGenerator(_TraceBasedWLGenerator):
    def __init__(self, workload_name: str,
                 interarrival_trace_file_name: str,
                 tasks_per_job_trace_file_name: str,
                 job_duration_trace_file_name: str,
                 prefill_trace_file_name: str,
                 max_cpus_per_task: float,
                 max_mem_per_task: float):
        super().__init__(workload_name)
        self.interarrival_dist = DistCache.get_distribution(workload_name, interarrival_trace_file_name)
        self.tasks_per_job_dist = DistCache.get_distribution(workload_name, tasks_per_job_trace_file_name)
        self.job_duration_dist = DistCache.get_distribution(workload_name, job_duration_trace_file_name)
        self.cpus_per_task_dist = PrefillJobListsCache.get_cpus_per_task_distribution(workload_name, prefill_trace_file_name)
        self.mem_per_task_dist = PrefillJobListsCache.get_mem_per_task_distribution(workload_name, prefill_trace_file_name)
        self.max_cpus_per_task = max_cpus_per_task
        self.max_mem_per_task = max_mem_per_task

    def _get_interarrival_dist(self) -> List[float]:
        return self.interarrival_dist

    def _new_job(self, submission_time: float) -> Job:
        dur = 0.0
        while dur <= 0.0:
            dur = self._get_quantile(self.job_duration_dist, self.random_number_generator.random())
        
        num_tasks = 0
        while num_tasks <= 0:
            num_tasks = math.ceil(self._get_quantile(self.tasks_per_job_dist, self.random_number_generator.random()))
            
        cpus_per_task = -1.0
        while cpus_per_task < 0.0 or cpus_per_task >= self.max_cpus_per_task:
            cpus_per_task = 0.7 * self._get_quantile(self.cpus_per_task_dist, self.random_number_generator.random())

        mem_per_task = -1.0
        while mem_per_task < 0.0 or mem_per_task >= self.max_mem_per_task:
            mem_per_task = 0.7 * self._get_quantile(self.mem_per_task_dist, self.random_number_generator.random())

        return Job(id=UniqueIDGenerator.get_unique_id(),
                   submitted=submission_time,
                   num_tasks=int(num_tasks),
                   task_duration=dur,
                   workload_name=self.workload_name,
                   cpus_per_task=cpus_per_task,
                   mem_per_task=mem_per_task)


class PrefillPbbTraceWorkloadGenerator(WorkloadGenerator):
    def __init__(self, workload_name: str, trace_file_name: str):
        super().__init__(workload_name)
        assert workload_name in ["PrefillBatch", "PrefillService", "PrefillBatchService"]
        self.trace_file_name = trace_file_name

    def new_workload(self, time_window: float,
                     max_cpus: Optional[float] = None,
                     max_mem: Optional[float] = None,
                     updated_avg_job_interarrival_time: Optional[float] = None) -> Workload:
        with self._lock:
            assert updated_avg_job_interarrival_time is None
            assert time_window >= 0
            
            job_list = PrefillJobListsCache.get_jobs(self.workload_name, 
                                                     self.trace_file_name, 
                                                     time_window)
            
            workload = Workload(self.workload_name)
            curr_cpus = 0.0
            curr_mem = 0.0
            
            for job in job_list:
                job_cpus = job.num_tasks * job.cpus_per_task
                job_mem = job.num_tasks * job.mem_per_task
                
                reached_max_cpu = max_cpus is not None and (curr_cpus + job_cpus) > max_cpus
                reached_max_mem = max_mem is not None and (curr_mem + job_mem) > max_mem

                if reached_max_cpu or reached_max_mem:
                    break # Stop adding jobs
                else:
                    workload.add_job(job) # job is already a copy
                    curr_cpus += job_cpus
                    curr_mem += job_mem
                    
            print(f"Returning prefill workload with {curr_cpus:.2f} cpus and {curr_mem:.2f} mem.")
            return workload