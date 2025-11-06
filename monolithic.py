#!/usr/bin/env python3

"""
Python port of the Monolithic Simulator and Scheduler.

This scheduler represents a single, centralized scheduler that processes
jobs one at a time from a single queue.
"""

import math
from typing import List, Dict, Sequence, Optional

from CoreSimulation import (
    ClusterSimulatorDesc, 
    ClusterSimulator, 
    SchedulerDesc, 
    Scheduler, 
    CellState, 
    CellStateDesc, 
    Workload, 
    Job
)

# ==============================================================================
# --- Monolithic Simulator Descriptor ------------------------------------------
# ==============================================================================

class MonolithicSimulatorDesc(ClusterSimulatorDesc):
    def __init__(self, scheduler_descs: Sequence[SchedulerDesc], run_time: float):
        super().__init__(run_time)
        self.scheduler_descs = scheduler_descs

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
        
        schedulers: Dict[str, Scheduler] = {}
        
        # Create schedulers according to experiment parameters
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
            
            schedulers[sched_desc.name] = MonolithicScheduler(
                name=sched_desc.name,
                constant_think_times=constant_think_times,
                per_task_think_times=per_task_think_times,
                num_machines_to_black_list=num_machines_to_blacklist
            )

        # Monolithic schedulers typically just use a resource-fit model
        cell_state = CellState(
            num_machines=cell_state_desc.num_machines,
            cpus_per_machine=cell_state_desc.cpus_per_machine,
            mem_per_machine=cell_state_desc.mem_per_machine,
            conflict_mode="resource-fit",
            transaction_mode="all-or-nothing"
        )

        # Note: The MonolithicSimulatorDesc creates a *base* ClusterSimulator,
        # not a special subclass.
        return ClusterSimulator(
            cell_state=cell_state,
            schedulers=schedulers,
            workload_to_scheduler_map=workload_to_scheduler_map,
            workloads=workloads,
            prefill_workloads=prefill_workloads,
            logging=logging
        )

# ==============================================================================
# --- Monolithic Scheduler -----------------------------------------------------
# ==============================================================================

class MonolithicScheduler(Scheduler):
    def __init__(self, 
                 name: str, 
                 constant_think_times: Dict[str, float], 
                 per_task_think_times: Dict[str, float], 
                 num_machines_to_black_list: float = 0):
        
        super().__init__(name, 
                         constant_think_times, 
                         per_task_think_times, 
                         num_machines_to_black_list)
        
    def add_job(self, job: Job):
        self.check_registered()
        super().add_job(job) # Sets up stats
        
        job.last_enqueued = self.simulator.current_time
        self.pending_queue.append(job)
        self.simulator.log(f"Enqueued job {job.id}")
        
        if not self.scheduling:
            self.schedule_next_job_action()

    def schedule_next_job_action(self):
        """
        The main scheduling loop for a monolithic scheduler.
        Pops one job, "thinks", schedules it, and then calls itself
        to process the next job.
        """
        self.check_registered()
        
        if not self.scheduling and self.pending_queue:
            self.scheduling = True
            job = self.pending_queue.popleft()
            job.update_time_in_queue_stats(self.simulator.current_time)
            job.last_scheduling_start_time = self.simulator.current_time
            
            think_time = self.get_think_time(job)
            self.simulator.log(f"Scheduler '{self.name}' starting think time of {think_time}s for job {job.id}")

            # This closure will be executed after 'think_time' has passed
            def finish_scheduling_action():
                self.simulator.log(f"Scheduler {self.name} finished scheduling job {job.id}.")
                job.num_scheduling_attempts += 1
                job.num_task_scheduling_attempts += job.unscheduled_tasks

                # Schedule the job against the *common* cell state
                claim_deltas = self.schedule_job(job, self.simulator.cell_state)

                if claim_deltas:
                    self.simulator.cell_state.schedule_end_events(claim_deltas)
                    job.unscheduled_tasks -= len(claim_deltas)
                    self.simulator.log(f"Scheduled {len(claim_deltas)} tasks of job {job.id}, "
                                       f"{job.unscheduled_tasks} remaining.")
                    self.num_successful_transactions += 1
                    self.record_useful_time_scheduling(job, think_time,
                                                       job.num_scheduling_attempts == 1)
                else:
                    self.simulator.log(f"No tasks scheduled for job {job.id}, "
                                       f"{job.unscheduled_tasks} remaining.")
                
                # If job isn't fully scheduled, re-queue or abandon
                if job.unscheduled_tasks > 0:
                    if ((job.num_scheduling_attempts > 100 and job.unscheduled_tasks == job.num_tasks) or
                        job.num_scheduling_attempts > 1000):
                        print(f"Abandoning job {job.id} with {job.unscheduled_tasks}/"
                              f"{job.num_tasks} tasks after {job.num_scheduling_attempts} attempts.")
                        self.num_jobs_timed_out_scheduling += 1
                    else:
                        # Re-queue the job after a 1s delay
                        self.simulator.after_delay(1.0, lambda: self.add_job(job))
                
                # We are done with this job, release the "lock"
                self.scheduling = False
                # Call this function again to process the next job in the queue
                self.schedule_next_job_action()
            
            # Schedule the finish_scheduling_action to run after think_time
            self.simulator.after_delay(think_time, finish_scheduling_action)