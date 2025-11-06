#!/usr/bin/env python3

"""
Python port of the Omega-specific Simulator and Scheduler.

This implements the optimistic-concurrency scheduler described in the
Omega paper, where schedulers operate on a private copy of the
cell state and commit transactions to a central, common cell state.
"""

import math
from collections import deque
from typing import List, Dict, Sequence, Optional
from collections import defaultdict

from CoreSimulation import (
    ClusterSimulatorDesc, 
    ClusterSimulator, 
    SchedulerDesc, 
    Scheduler, 
    CellState, 
    CellStateDesc, 
    Workload, 
    ClaimDelta,
    Job
)

# ==============================================================================
# --- Omega Scheduler and Simulator Descriptors --------------------------------
# ==============================================================================

class OmegaSchedulerDesc(SchedulerDesc):
    """
    A simple descriptor for an OmegaScheduler.
    This class is just for naming symmetry and adds no new functionality.
    """
    pass


class OmegaSimulatorDesc(ClusterSimulatorDesc):
    def __init__(self, 
                 scheduler_descs: Sequence[OmegaSchedulerDesc], 
                 run_time: float, 
                 conflict_mode: str, 
                 transaction_mode: str):
        super().__init__(run_time)
        self.scheduler_descs = scheduler_descs
        self.conflict_mode = conflict_mode
        self.transaction_mode = transaction_mode

    def new_simulator(self, 
                      constant_think_time: float, 
                      per_task_think_time: float, 
                      black_list_percent: float, 
                      scheduler_workloads_to_sweep_over: Dict[str, List[str]], 
                      workload_to_scheduler_map: Dict[str, List[str]], 
                      cell_state_desc: CellStateDesc, 
                      workloads: Sequence[Workload], 
                      prefill_workloads: Sequence[Workload], 
                      logging: bool = False) -> ClusterSimulator:
        
        assert 0.0 <= black_list_percent <= 1.0
        schedulers: Dict[str, OmegaScheduler] = {}
        
        print(f"Creating {len(self.scheduler_descs)} Omega schedulers.")
        for sched_desc in self.scheduler_descs:
            # Apply parameter sweeps if this scheduler is targeted
            constant_think_times = dict(sched_desc.constant_think_times)
            per_task_think_times = dict(sched_desc.per_task_think_times)
            new_black_list_percent = 0.0

            if sched_desc.name in scheduler_workloads_to_sweep_over:
                new_black_list_percent = black_list_percent
                for workload_name in scheduler_workloads_to_sweep_over[sched_desc.name]:
                    constant_think_times[workload_name] = constant_think_time
                    per_task_think_times[workload_name] = per_task_think_time
            
            num_machines_to_blacklist = math.floor(new_black_list_percent * cell_state_desc.num_machines)
            
            print(f"Creating new scheduler {sched_desc.name}")
            schedulers[sched_desc.name] = OmegaScheduler(
                name=sched_desc.name,
                constant_think_times=constant_think_times,
                per_task_think_times=per_task_think_times,
                num_machines_to_black_list=num_machines_to_blacklist
            )

        # Create the common CellState
        cell_state = CellState(
            num_machines=cell_state_desc.num_machines,
            cpus_per_machine=cell_state_desc.cpus_per_machine,
            mem_per_machine=cell_state_desc.mem_per_machine,
            conflict_mode=self.conflict_mode,
            transaction_mode=self.transaction_mode
        )

        return OmegaSimulator(
            cell_state=cell_state,
            schedulers=schedulers,
            workload_to_scheduler_map=workload_to_scheduler_map,
            workloads=workloads,
            prefill_workloads=prefill_workloads,
            logging=logging
        )

# ==============================================================================
# --- Omega Simulator ----------------------------------------------------------
# ==============================================================================

class OmegaSimulator(ClusterSimulator):
    def __init__(self, 
                 cell_state: CellState, 
                 schedulers: Dict[str, 'OmegaScheduler'], 
                 workload_to_scheduler_map: Dict[str, List[str]], 
                 workloads: Sequence[Workload], 
                 prefill_workloads: Sequence[Workload], 
                 logging: bool = False, 
                 monitor_utilization: bool = True):
        
        super().__init__(cell_state, 
                         schedulers, 
                         workload_to_scheduler_map, 
                         workloads, 
                         prefill_workloads, 
                         logging, 
                         monitor_utilization)
        
        # Set up pointers to this simulator
        for scheduler in schedulers.values():
            scheduler.omega_simulator = self

# ==============================================================================
# --- Omega Scheduler ----------------------------------------------------------
# ==============================================================================

class OmegaScheduler(Scheduler):
    """
    Implements the Omega scheduling logic:
    1. Syncs to common cell state.
    2. Schedules jobs against its private cell state.
    3. Commits transactions to common cell state.
    4. Handles conflicts and retries.
    """
    
    def __init__(self, 
                 name: str, 
                 constant_think_times: Dict[str, float], 
                 per_task_think_times: Dict[str, float], 
                 num_machines_to_black_list: float = 0):
        
        super().__init__(name, 
                         constant_think_times, 
                         per_task_think_times, 
                         num_machines_to_black_list)
        
        self.omega_simulator: OmegaSimulator = None
        self.private_cell_state: CellState = None

    def check_registered(self):
        super().check_registered()
        assert self.omega_simulator is not None, "Scheduler not added to an OmegaSimulator"

    def _increment_daily_counter(self, counter: Dict[int, int]):
        index = int(math.floor(self.simulator.current_time / 86400))
        counter[index] = counter.get(index, 0) + 1

    def add_job(self, job: Job):
        """Adds a job to the queue and starts the scheduling loop if needed."""
        self.check_registered()
        assert job.unscheduled_tasks > 0
        super().add_job(job) # This just sets up stats
        
        self.pending_queue.append(job)
        self.simulator.log(f"Scheduler {self.name} enqueued job {job.id}")
        
        if not self.scheduling:
            self.omega_simulator.log(f"Set {self.name} scheduling to TRUE for job {job.id}")
            self.scheduling = True
            self.handle_job(self.pending_queue.popleft())

    def handle_job(self, job: Job):
        """
        Schedules a single job: syncs, thinks, schedules, and commits.
        """
        job.update_time_in_queue_stats(self.simulator.current_time)
        self.sync_cell_state()
        job_think_time = self.get_think_time(job)
        
        # This action will be executed after 'job_think_time' seconds
        def schedule_action():
            job.num_scheduling_attempts += 1
            job.num_task_scheduling_attempts += job.unscheduled_tasks
            assert job.unscheduled_tasks > 0
            
            # 1. Schedule against private cell state
            claim_deltas = self.schedule_job(job, self.private_cell_state)
            
            self.simulator.log(f"Job {job.id} finished {job_think_time}s think time; "
                               f"claiming resources for {len(claim_deltas)} tasks.")
            
            if claim_deltas:
                # 2. Commit transaction to common cell state
                commit_result = self.omega_simulator.cell_state.commit(claim_deltas, 
                                                                       schedule_end_event=True)
                
                job.unscheduled_tasks -= len(commit_result.committed_deltas)
                self.simulator.log(f"{len(commit_result.committed_deltas)} tasks committed for job {job.id}.")
                
                self.num_successful_task_transactions += len(commit_result.committed_deltas)
                self.num_failed_task_transactions += len(commit_result.conflicted_deltas)
                
                if job.num_scheduling_attempts > 1:
                    self.num_retried_transactions += 1
                
                # 3. Record stats based on conflict
                if commit_result.conflicted_deltas:
                    self.num_failed_transactions += 1
                    self._increment_daily_counter(self.daily_failed_transactions)
                    self.record_wasted_time_scheduling(job, job_think_time, 
                                                       job.num_scheduling_attempts == 1)
                else:
                    self.num_successful_transactions += 1
                    self._increment_daily_counter(self.daily_success_transactions)
                    self.record_useful_time_scheduling(job, job_think_time, 
                                                       job.num_scheduling_attempts == 1)
            else:
                self.simulator.log(f"No resources available for job {job.id}, not submitting transaction.")
                self.num_no_resources_found_scheduling_attempts += 1
                # We didn't commit, so this think time was "wasted"
                self.record_wasted_time_scheduling(job, job_think_time, 
                                                   job.num_scheduling_attempts == 1)

            # 4. Re-queue or abandon job if not fully scheduled
            if job.unscheduled_tasks > 0:
                if ((job.num_scheduling_attempts > 100 and job.unscheduled_tasks == job.num_tasks) or
                    job.num_scheduling_attempts > 1000):
                    print(f"Abandoning job {job.id} with {job.unscheduled_tasks}/"
                          f"{job.num_tasks} tasks after {job.num_scheduling_attempts} attempts.")
                    self.num_jobs_timed_out_scheduling += 1
                else:
                    self.simulator.log(f"Job {job.id} has {job.unscheduled_tasks} tasks left, re-queuing.")
                    # Re-call add_job after 1s to retry
                    self.simulator.after_delay(1.0, lambda: self.add_job(job))
            else:
                self.simulator.log(f"Job {job.id} fully scheduled.")

            # 5. Handle next job in queue
            self.omega_simulator.log(f"Set {self.name} scheduling to FALSE")
            self.scheduling = False
            if self.pending_queue:
                self.scheduling = True
                self.handle_job(self.pending_queue.popleft())

        # Execute the schedule_action after the think time
        self.simulator.after_delay(job_think_time, schedule_action)

    def sync_cell_state(self):
        """Copies the common cell state to this scheduler's private state."""
        self.check_registered()
        self.private_cell_state = self.omega_simulator.cell_state.copy()
        self.simulator.log(f"{self.name} synced private cellstate.")