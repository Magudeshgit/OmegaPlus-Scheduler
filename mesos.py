#!/usr/bin/env python3

"""
Python port of the Mesos-specific Simulator, Scheduler, and Allocator.
"""

import math
from collections import deque
from dataclasses import dataclass
from typing import List, Dict, Sequence, Optional, Set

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
# --- Mesos Scheduler and Simulator Descriptors --------------------------------
# ==============================================================================

class MesosSchedulerDesc(SchedulerDesc):
    def __init__(self, 
                 name: str, 
                 constant_think_times: Dict[str, float], 
                 per_task_think_times: Dict[str, float],
                 schedule_partial_jobs: bool):
        super().__init__(name, constant_think_times, per_task_think_times)
        self.schedule_partial_jobs = schedule_partial_jobs


class MesosSimulatorDesc(ClusterSimulatorDesc):
    def __init__(self, 
                 scheduler_descs: Sequence[MesosSchedulerDesc], 
                 run_time: float, 
                 allocator_constant_think_time: float):
        super().__init__(run_time)
        self.scheduler_descs = scheduler_descs
        self.allocator_constant_think_time = allocator_constant_think_time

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
        
        schedulers: Dict[str, MesosScheduler] = {}
        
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
            
            schedulers[sched_desc.name] = MesosScheduler(
                name=sched_desc.name,
                constant_think_times=constant_think_times,
                per_task_think_times=per_task_think_times,
                schedule_partial_jobs=sched_desc.schedule_partial_jobs,
                num_machines_to_black_list=num_machines_to_blacklist
            )

        # Mesos *must* use resource-fit conflict mode.
        cell_state = CellState(
            num_machines=cell_state_desc.num_machines,
            cpus_per_machine=cell_state_desc.cpus_per_machine,
            mem_per_machine=cell_state_desc.mem_per_machine,
            conflict_mode="resource-fit",
            transaction_mode="all-or-nothing" # This shouldn't matter for Mesos
        )

        allocator = MesosAllocator(self.allocator_constant_think_time)

        return MesosSimulator(
            cell_state=cell_state,
            schedulers=schedulers,
            workload_to_scheduler_map=workload_to_scheduler_map,
            workloads=workloads,
            prefill_workloads=prefill_workloads,
            allocator=allocator,
            logging=logging
        )

# ==============================================================================
# --- Mesos Simulator ----------------------------------------------------------
# ==============================================================================

class MesosSimulator(ClusterSimulator):
    def __init__(self, 
                 cell_state: CellState, 
                 schedulers: Dict[str, 'MesosScheduler'], 
                 workload_to_scheduler_map: Dict[str, List[str]], 
                 workloads: Sequence[Workload], 
                 prefill_workloads: Sequence[Workload], 
                 allocator: 'MesosAllocator', 
                 logging: bool = False, 
                 monitor_utilization: bool = True):
        
        super().__init__(cell_state, 
                         schedulers, 
                         workload_to_scheduler_map, 
                         workloads, 
                         prefill_workloads, 
                         logging, 
                         monitor_utilization)
        
        assert cell_state.conflict_mode == "resource-fit", \
            "Mesos requires cellstate to be set up with resource-fit conflictMode"
        
        self.allocator = allocator
        # Set up pointers to this simulator
        self.allocator.simulator = self
        for scheduler in schedulers.values():
            scheduler.mesos_simulator = self

        self.log(f"Mesos SIM CONSTRUCTOR - CellState total usage: "
                 f"{cell_state.total_occupied_cpus:.2f} cpus, "
                 f"{cell_state.total_occupied_mem:.2f} mem.")

# ==============================================================================
# --- Offer Dataclass ----------------------------------------------------------
# ==============================================================================

@dataclass
class Offer:
    id: int
    scheduler: 'MesosScheduler'
    cell_state: CellState

# ==============================================================================
# --- Mesos Scheduler (Framework) ----------------------------------------------
# ==============================================================================

class MesosScheduler(Scheduler):
    def __init__(self, 
                 name: str, 
                 constant_think_times: Dict[str, float], 
                 per_task_think_times: Dict[str, float], 
                 schedule_partial_jobs: bool, 
                 num_machines_to_black_list: float = 0):
        
        super().__init__(name, 
                         constant_think_times, 
                         per_task_think_times, 
                         num_machines_to_black_list)
        
        self.schedule_partial_jobs = schedule_partial_jobs
        self.mesos_simulator: MesosSimulator = None
        self.offer_queue: deque[Offer] = deque()

    def check_registered(self):
        super().check_registered()
        assert self.mesos_simulator is not None, "Scheduler not added to a MesosSimulator"

    def resource_offer(self, offer: Offer):
        """How an allocator sends offers to a framework."""
        self.offer_queue.append(offer)
        self.handle_next_resource_offer()

    def handle_next_resource_offer(self):
        """
        Processes one offer from the queue.
        This is synchronized by the 'self.scheduling' boolean.
        """
        if not self.scheduling and self.offer_queue:
            self.scheduling = True
            offer = self.offer_queue.popleft()
            
            self.simulator.log(f"------ In {self.name}.resourceOffer(offer {offer.id}).")
            offer_response: List[ClaimDelta] = []
            agg_think_time: float = 0.0

            while (offer.cell_state.available_cpus > 0.000001 and
                   offer.cell_state.available_mem > 0.000001 and
                   self.pending_queue):
                
                job = self.pending_queue.popleft()
                job.update_time_in_queue_stats(self.simulator.current_time)
                job_think_time = self.get_think_time(job)
                agg_think_time += job_think_time
                job.num_scheduling_attempts += 1
                job.num_task_scheduling_attempts += job.unscheduled_tasks

                # Fast check: Can at least one task fit in the *total*
                # available resources of the offer?
                if (offer.cell_state.available_cpus >= job.cpus_per_task and
                    offer.cell_state.available_mem >= job.mem_per_task):
                    
                    claim_deltas = self.schedule_job(job, offer.cell_state)
                    
                    if claim_deltas:
                        self.num_successful_transactions += 1
                        self.record_useful_time_scheduling(job, job_think_time, 
                                                           job.num_scheduling_attempts == 1)
                        self.mesos_simulator.log(f"Job {job.id} accepting part of offer {offer.id}. "
                                                 f"Assigning {len(claim_deltas)} tasks.")
                        offer_response.extend(claim_deltas)
                        job.unscheduled_tasks -= len(claim_deltas)
                    else:
                        self.mesos_simulator.log(f"Rejecting offer {offer.id} for job {job.id} "
                                                 f"due to fragmentation.")
                        self.num_no_resources_found_scheduling_attempts += 1
                else:
                    self.mesos_simulator.log(f"Short-path rejecting offer {offer.id} for job {job.id}, "
                                             f"tasks ({job.cpus_per_task}, {job.mem_per_task}) "
                                             f"won't fit in remaining offer "
                                             f"({offer.cell_state.available_cpus}, "
                                             f"{offer.cell_state.available_mem}).")
                
                # If job is partially scheduled, decide whether to re-queue or abandon
                if job.unscheduled_tasks > 0:
                    if ((job.num_scheduling_attempts > 100 and job.unscheduled_tasks == job.num_tasks) or
                        job.num_scheduling_attempts > 1000):
                        print(f"Abandoning job {job.id} with {job.unscheduled_tasks}/"
                              f"{job.num_tasks} tasks after {job.num_scheduling_attempts} attempts.")
                        self.num_jobs_timed_out_scheduling += 1
                    else:
                        # Re-queue the job. In Mesos, we don't add a delay,
                        # we just put it back at the front of the queue
                        # to check against the next offer. But this implementation
                        # puts it at the back. Let's add it back to the front.
                        # Original Scala: simulator.afterDelay(1) { addJob(job) }
                        # This seems wrong for Mesos. Let's put it back in our own queue.
                        self.pending_queue.appendleft(job)
                        job.last_enqueued = self.simulator.current_time
                else:
                    self.mesos_simulator.log(f"Job {job.id} fully scheduled.")

            # If queue is empty, tell allocator we don't need offers
            if not self.pending_queue:
                self.mesos_simulator.log(f"{self.name}'s queue is empty, canceling offer request.")
                self.mesos_simulator.allocator.cancel_offer_request(self)
            
            # Send our response after the aggregated think time
            def create_response_action(off: Offer, resp: List[ClaimDelta]):
                def respond():
                    self.mesos_simulator.log(f"Waited {agg_think_time:.2f}s, responding to offer {off.id}.")
                    self.mesos_simulator.allocator.respond_to_offer(off, resp)
                return respond

            self.simulator.after_delay(agg_think_time, create_response_action(offer, offer_response))
            
            # We are done scheduling this offer. Allow the next one.
            self.scheduling = False
            self.handle_next_resource_offer()

    def add_job(self, job: Job):
        """Overrides base Scheduler to notify allocator."""
        self.check_registered()
        super().add_job(job) # This just sets up stats
        
        self.pending_queue.append(job) # Add to the actual queue
        self.simulator.log(f"Enqueued job {job.id}. Notifying allocator.")
        self.mesos_simulator.allocator.request_offer(self)
        # Check if we can handle an offer right away
        self.handle_next_resource_offer()


# ==============================================================================
# --- Mesos Allocator (Master) -------------------------------------------------
# ==============================================================================

class MesosAllocator:
    def __init__(self, 
                 constant_think_time: float, 
                 min_cpu_offer: float = 100.0, 
                 min_mem_offer: float = 100.0, 
                 offer_batch_interval: float = 1.0):
        
        self.constant_think_time = constant_think_time
        self.min_cpu_offer = min_cpu_offer
        self.min_mem_offer = min_mem_offer
        self.offer_batch_interval = offer_batch_interval
        
        self.simulator: MesosSimulator = None
        self.schedulers_requesting_resources: Set[MesosScheduler] = set()
        self.time_spent_allocating: float = 0.0
        self.next_offer_id: int = 0
        self.offered_deltas: Dict[int, Sequence[ClaimDelta]] = {}
        self.build_and_send_offer_scheduled: bool = False

    def check_registered(self):
        assert self.simulator is not None, "Allocator not assigned to a simulator."

    @property
    def get_think_time(self) -> float:
        return self.constant_think_time

    def request_offer(self, needy_sched: MesosScheduler):
        self.check_registered()
        self.simulator.log(f"Received offerRequest from {needy_sched.name}.")
        self.schedulers_requesting_resources.add(needy_sched)
        self.sched_build_and_send_offer()

    def cancel_offer_request(self, needy_sched: MesosScheduler):
        self.simulator.log(f"Canceling resourceRequest for {needy_sched.name}.")
        self.schedulers_requesting_resources.discard(needy_sched)

    def sched_build_and_send_offer(self):
        """Schedules a batched offer if one isn't already scheduled."""
        if not self.build_and_send_offer_scheduled:
            self.build_and_send_offer_scheduled = True
            
            def build_action():
                self.simulator.log("Building and sending a batched offer.")
                self.build_and_send_offer()
                self.build_and_send_offer_scheduled = False

            self.simulator.after_delay(self.offer_batch_interval, build_action)

    def build_and_send_offer(self):
        """Sorts schedulers (DRF) and sends an offer to the best one."""
        self.check_registered()
        self.simulator.log("--- Top of BuildAndSendOffer ---")

        if not self.schedulers_requesting_resources:
            self.simulator.log("Not sending offer: No schedulers want resources.")
            return
            
        if (self.simulator.cell_state.available_cpus < self.min_cpu_offer or
            self.simulator.cell_state.available_mem < self.min_mem_offer):
            self.simulator.log(f"Not sending offer: Not enough resources available "
                               f"({self.simulator.cell_state.available_cpus} cpus, "
                               f"{self.simulator.cell_state.available_mem} mem).")
            return
        
        # Use DRF to pick a candidate
        sorted_schedulers = self.drf_sort_schedulers(list(self.schedulers_requesting_resources))
        if not sorted_schedulers:
            return

        candidate_sched = sorted_schedulers[0]
        
        # Create offer with a snapshot of cell state *before* locking.
        priv_cell_state = self.simulator.cell_state.copy()
        offer = Offer(self.next_offer_id, candidate_sched, priv_cell_state)
        self.next_offer_id += 1

        # Lock *all* available resources in the *common* cell state
        claim_deltas = candidate_sched.schedule_all_available(
            cell_state=self.simulator.cell_state, 
            locked=True
        )

        if not claim_deltas:
            self.simulator.log("No resources available to offer.")
            return

        # Store the deltas representing the locked resources
        self.offered_deltas[offer.id] = claim_deltas
        
        think_time = self.get_think_time
        
        def send_offer_action():
            self.time_spent_allocating += think_time
            self.simulator.log(f"Allocator done thinking, sending offer {offer.id} "
                               f"to {candidate_sched.name}.")
            candidate_sched.resource_offer(offer)
            
        self.simulator.after_delay(think_time, send_offer_action)

    def respond_to_offer(self, offer: Offer, claim_deltas: Sequence[ClaimDelta]):
        self.check_registered()
        self.simulator.log(f"--- Scheduler {offer.scheduler.name} responded to offer {offer.id} "
                           f"with {len(claim_deltas)} claims.")

        # Unlock the resources we offered
        if offer.id in self.offered_deltas:
            saved_deltas = self.offered_deltas.pop(offer.id)
            for d in saved_deltas:
                d.unapply(cell_state=self.simulator.cell_state, locked=True)
        else:
            self.simulator.log(f"Warning: Received response for unknown offer {offer.id}")
            
        # Commit the claims the scheduler actually wanted
        if claim_deltas:
            commit_result = self.simulator.cell_state.commit(claim_deltas, False)
            assert not commit_result.conflicted_deltas, "Mesos offer commit failed!"

            # Schedule end events for the committed tasks
            for delta in commit_result.committed_deltas:
                
                # Must use a factory function to correctly capture delta in closure
                def create_end_action(d: ClaimDelta):
                    def end_action():
                        d.unapply(self.simulator.cell_state)
                        self.simulator.log(f"Task from {d.scheduler.name} finished. "
                                           f"Freeing resources. Triggering new offer round.")
                        self.sched_build_and_send_offer()
                    return end_action
                
                self.simulator.after_delay(delta.duration, create_end_action(delta))

        # Trigger another round of offers, as resources were freed/declined
        self.sched_build_and_send_offer()

    def drf_sort_schedulers(self, schedulers: Sequence[MesosScheduler]) -> Sequence[MesosScheduler]:
        """Sorts schedulers by their dominant resource share, ascending."""
        scheduler_dominant_shares = []
        total_cpus = self.simulator.cell_state.total_cpus
        total_mem = self.simulator.cell_state.total_mem

        # Avoid division by zero if cluster is empty
        if total_cpus == 0 or total_mem == 0:
            return schedulers

        for scheduler in schedulers:
            share_of_cpus = self.simulator.cell_state.occupied_cpus.get(scheduler.name, 0.0)
            share_of_mem = self.simulator.cell_state.occupied_mem.get(scheduler.name, 0.0)
            
            cpu_share_frac = share_of_cpus / total_cpus
            mem_share_frac = share_of_mem / total_mem
            
            dom_share = max(cpu_share_frac, mem_share_frac)
            scheduler_dominant_shares.append((scheduler, dom_share))

        scheduler_dominant_shares.sort(key=lambda x: x[1])
        return [item[0] for item in scheduler_dominant_shares]