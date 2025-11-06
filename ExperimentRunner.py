#!/usr/bin/env python3

"""
Python port of the Experiment class.

This class defines a single experiment, which consists of one or more
simulator runs over a parameter sweep. It is designed to be run in a
thread pool.
"""

import math
from pathlib import Path
from typing import List, Dict, Sequence, Any, Optional
from collections import defaultdict

# Imports from our other translated files
from CoreSimulation import (
    Workload, 
    WorkloadDesc, 
    ClusterSimulatorDesc,
    WorkloadGenerator
)

# ==============================================================================
# --- DUMMY PROTOBUF STUBS -----------------------------------------------------
# ==============================================================================
#
# This is a placeholder for the generated protobuf code that would come
# from 'ClusterSimulationProtos.proto'. These stubs mimic the Java/Scala
# builder API (newBuilder(), .set...(), .add...(), .build())
# so the rest of the code can run without modification.
#
# ==============================================================================

class _ProtoBuilder:
    """A dummy builder to mimic the protobuf .set() and .build() API."""
    def __init__(self, parent_name=""):
        self._data = {}
        self._name = parent_name

    def __getattr__(self, name):
        """Catch .set...() and .add...() methods."""
        
        def _noop_setter(*args, **kwargs):
            # Store the value for debugging, but this is optional
            self._data[name] = args[0] if args else True
            return self
        
        if name.startswith('set'):
            return _noop_setter
        if name.startswith('add'):
            return _noop_setter
        
        raise AttributeError(f"'{type(self).__name__}' has no attribute '{name}'")

    def build(self):
        """Return the 'built' object (just self)."""
        return self

    def writeTo(self, output_stream):
        """Write dummy data to the output file."""
        import json
        output_stream.write(f"DUMMY PROTOBUF DATA FOR: {self._name}\n".encode('utf-8'))
        
        # A simple representation of what was set
        # Note: This is purely for debugging and not a real protobuf serialization
        try:
            # We convert to str() to handle non-serializable objects
            debug_data = {k: str(v) for k, v in self._data.items()}
            output_stream.write(json.dumps(debug_data, indent=2).encode('utf-8'))
        except Exception:
            output_stream.write(b"Could not serialize dummy data.")

# Define the hierarchy of stub classes
class ExperimentResultSet:
    @staticmethod
    def newBuilder():
        return _ProtoBuilder("ExperimentResultSet")
    
    class ExperimentEnv:
        @staticmethod
        def newBuilder():
            return _ProtoBuilder("ExperimentEnv")

        class ExperimentResult:
            @staticmethod
            def newBuilder():
                return _ProtoBuilder("ExperimentResult")

            class WorkloadStats:
                @staticmethod
                def newBuilder():
                    return _ProtoBuilder("WorkloadStats")
            
            class SchedulerStats:
                @staticmethod
                def newBuilder():
                    return _ProtoBuilder("SchedulerStats")

                class PerDayStats:
                    @staticmethod
                    def newBuilder():
                        return _ProtoBuilder("PerDayStats")
                
                class PerWorkloadBusyTime:
                    @staticmethod
                    def newBuilder():
                        return _ProtoBuilder("PerWorkloadBusyTime")
            
            class SchedulerWorkload:
                @staticmethod
                def newBuilder():
                    return _ProtoBuilder("SchedulerWorkload")

# ==============================================================================
# --- END DUMMY PROTOBUF STUBS -------------------------------------------------
# ==============================================================================


class Experiment:
    """
    Represents a series of simulator runs across a parameter sweep.
    Implements a `run()` method to be called by the ThreadPoolExecutor.
    """
    
    def __init__(
        self,
        name: str,
        # Workloads setup
        workload_to_sweep_over: str,
        workload_descs: Sequence[WorkloadDesc],
        # Schedulers setup
        scheduler_workloads_to_sweep_over: Dict[str, List[str]],
        constant_think_time_range: List[float],
        per_task_think_time_range: List[float],
        black_list_percent_range: List[float],
        # Workload -> scheduler mapping
        scheduler_workload_map: Dict[str, List[str]],
        # Simulator setup
        simulator_desc: ClusterSimulatorDesc,
        # Optional params
        avg_job_interarrival_time_range: Optional[List[float]] = None,
        logging: bool = False,
        output_directory: str = "experiment_results",
        prefill_cpu_limits: Dict[str, float] = {},
        prefill_mem_limits: Dict[str, float] = {},
        simulation_timeout: float = 60.0 * 10.0
    ):
        self.name = name
        self.workload_to_sweep_over = workload_to_sweep_over
        self.avg_job_interarrival_time_range = avg_job_interarrival_time_range
        self.workload_descs = workload_descs
        self.scheduler_workloads_to_sweep_over = scheduler_workloads_to_sweep_over
        self.constant_think_time_range = constant_think_time_range
        self.per_task_think_time_range = per_task_think_time_range
        self.black_list_percent_range = black_list_percent_range
        self.scheduler_workload_map = scheduler_workload_map
        self.simulator_desc = simulator_desc
        self.logging = logging
        self.output_directory = output_directory
        self.prefill_cpu_limits = prefill_cpu_limits
        self.prefill_mem_limits = prefill_mem_limits
        self.simulation_timeout = simulation_timeout

        for limit in prefill_cpu_limits.values():
            assert 0.0 <= limit <= 1.0
        for limit in prefill_mem_limits.values():
            assert 0.0 <= limit <= 1.0

        # Note: The 'parametersSweepingOver' check from Scala is removed,
        # as Python's nested loops handle this naturally.

    def __str__(self) -> str:
        return self.name

    def run(self):
        """
        This is the main entry point called by the ThreadPoolExecutor.
        It runs the full parameter sweep for this experiment.
        """
        
        # Create output directory
        Path(self.output_directory).mkdir(parents=True, exist_ok=True)
        output_filename = Path(self.output_directory) / f"{self.name}-{self.simulator_desc.run_time:.0f}.protobuf"
        
        # This is our top-level protobuf object
        experiment_result_set = ExperimentResultSet.newBuilder()

        # Parameter sweep over workloadDescs
        for workload_desc in self.workload_descs:
            print(f"\nSet workloadDesc = {workload_desc.cell} {workload_desc.assignment_policy}")
            
            # Save Experiment level stats
            experiment_env = ExperimentResultSet.ExperimentEnv.newBuilder()
            experiment_env.setCellName(workload_desc.cell)
            experiment_env.setWorkloadSplitType(workload_desc.assignment_policy)
            experiment_env.setIsPrefilled(bool(workload_desc.prefill_workload_generators))
            experiment_env.setRunTime(self.simulator_desc.run_time)

            # Generate Prefill Workloads
            prefill_workloads = []
            for wl_gen in workload_desc.prefill_workload_generators:
                if (wl_gen.workload_name in self.prefill_cpu_limits or
                    wl_gen.workload_name in self.prefill_mem_limits):
                    
                    cpus_max_opt = None
                    if wl_gen.workload_name in self.prefill_cpu_limits:
                        cpus_max_opt = (self.prefill_cpu_limits[wl_gen.workload_name] *
                                        workload_desc.cell_state_desc.num_machines *
                                        workload_desc.cell_state_desc.cpus_per_machine)

                    mem_max_opt = None
                    if wl_gen.workload_name in self.prefill_mem_limits:
                        mem_max_opt = (self.prefill_mem_limits[wl_gen.workload_name] *
                                       workload_desc.cell_state_desc.num_machines *
                                       workload_desc.cell_state_desc.mem_per_machine)

                    print(f"Creating new prefill workload from {wl_gen.workload_name} "
                          f"with maxCPU {cpus_max_opt} and maxMem {mem_max_opt}")
                    
                    new_workload = wl_gen.new_workload(self.simulator_desc.run_time,
                                                       max_cpus=cpus_max_opt,
                                                       max_mem=mem_max_opt)
                    for job in new_workload.get_jobs():
                        assert job.submitted == 0.0
                    
                    prefill_workloads.append(new_workload)

            # --- Parameter Sweep Loops ---
            
            # 1. Sweep over Lambda (Job Interarrival Time)
            if self.avg_job_interarrival_time_range:
                job_interarrival_range = self.avg_job_interarrival_time_range
            else:
                job_interarrival_range = [None] # Loop once with None

            for avg_job_interarrival_time in job_interarrival_range:
                if avg_job_interarrival_time is None:
                    print("Not in a lambda sweep, not overwriting lambda.")
                else:
                    print(f"Curr avgJobInterarrivalTime: {avg_job_interarrival_time}")

                # Set up a list of workloads for this lambda value
                common_workload_set = []
                for wl_gen in workload_desc.workload_generators:
                    new_avg_job_interarrival_time = None
                    if self.workload_to_sweep_over == wl_gen.workload_name:
                        new_avg_job_interarrival_time = avg_job_interarrival_time
                    
                    print(f"Generating new Workload {wl_gen.workload_name} for {self.simulator_desc.run_time}s")
                    new_workload = wl_gen.new_workload(
                        time_window=self.simulator_desc.run_time,
                        updated_avg_job_interarrival_time=new_avg_job_interarrival_time
                    )
                    common_workload_set.append(new_workload)

                # 2. Sweep over L (Per-Task Think Time)
                for per_task_think_time in self.per_task_think_time_range:
                    print(f"\nSet perTaskThinkTime = {per_task_think_time}")
                    
                    # 3. Sweep over C (Constant Think Time)
                    for constant_think_time in self.constant_think_time_range:
                        print(f"\nSet constantThinkTime = {constant_think_time}")
                        
                        # 4. Sweep over BlackListPercent
                        for black_list_percent in self.black_list_percent_range:
                            print(f"\nSet blackListPercent = {black_list_percent}")

                            # Make a copy of the workloads for this specific run
                            workloads = [wl.copy() for wl in common_workload_set]
                            
                            # Setup and run the simulator
                            simulator = self.simulator_desc.new_simulator(
                                constant_think_time=constant_think_time,
                                per_task_think_time=per_task_think_time,
                                black_list_percent=black_list_percent,
                                scheduler_workloads_to_sweep_over=self.scheduler_workloads_to_sweep_over,
                                workload_to_scheduler_map=self.scheduler_workload_map,
                                cell_state_desc=workload_desc.cell_state_desc,
                                workloads=workloads,
                                prefill_workloads=prefill_workloads,
                                logging=self.logging
                            )

                            print("Running simulation with run().")
                            success = simulator.run(run_time=self.simulator_desc.run_time,
                                                    wall_clock_timeout=self.simulation_timeout)
                            
                            if success:
                                # --- Capture statistics into protocol buffer ---
                                experiment_result = ExperimentResultSet.ExperimentEnv.ExperimentResult.newBuilder()
                                
                                # Cell Stats
                                experiment_result.setCellStateAvgCpuUtilization(
                                    simulator.avg_cpu_utilization / simulator.cell_state.total_cpus)
                                experiment_result.setCellStateAvgMemUtilization(
                                    simulator.avg_mem_utilization / simulator.cell_state.total_mem)
                                experiment_result.setCellStateAvgCpuLocked(
                                    simulator.avg_cpu_locked / simulator.cell_state.total_cpus)
                                experiment_result.setCellStateAvgMemLocked(
                                    simulator.avg_mem_locked / simulator.cell_state.total_mem)

                                # Workload Stats
                                for workload in workloads:
                                    wl_stats = ExperimentResultSet.ExperimentEnv.ExperimentResult.WorkloadStats.newBuilder()
                                    wl_stats.setWorkloadName(workload.name)
                                    wl_stats.setNumJobs(workload.num_jobs)
                                    wl_stats.setNumJobsScheduled(
                                        sum(1 for j in workload.get_jobs() if j.num_scheduling_attempts > 0))
                                    wl_stats.setJobThinkTimes90Percentile(
                                        workload.job_useful_think_times_percentile(0.9))
                                    wl_stats.setAvgJobQueueTimesTillFirstScheduled(
                                        workload.avg_job_queue_time_till_first_scheduled)
                                    wl_stats.setAvgJobQueueTimesTillFullyScheduled(
                                        workload.avg_job_queue_time_till_fully_scheduled)
                                    # ... (all other workload stats) ...
                                    experiment_result.addWorkloadStats(wl_stats)

                                # Sweep param stats
                                experiment_result.setSweepWorkload(self.workload_to_sweep_over)
                                
                                default_ia_time = next(
                                    (wl.avg_job_interarrival_time for wl in workloads 
                                     if wl.name == self.workload_to_sweep_over), 0.0)
                                experiment_result.setAvgJobInterarrivalTime(
                                    avg_job_interarrival_time or default_ia_time)

                                # Scheduler Stats
                                for sched in simulator.schedulers.values():
                                    sched_stats = ExperimentResultSet.ExperimentEnv.ExperimentResult.SchedulerStats.newBuilder()
                                    sched_stats.setSchedulerName(sched.name)
                                    sched_stats.setUsefulBusyTime(sched.total_useful_time_scheduling)
                                    sched_stats.setWastedBusyTime(sched.total_wasted_time_scheduling)
                                    
                                    # Daily Stats
                                    days_ran = int(math.floor(self.simulator_desc.run_time / 86400.0))
                                    for day in range(days_ran + 1):
                                        day_stats = ExperimentResultSet.ExperimentEnv.ExperimentResult.SchedulerStats.PerDayStats.newBuilder()
                                        day_stats.setDayNum(day)
                                        day_stats.setUsefulBusyTime(sched.daily_useful_time_scheduling.get(day, 0.0))
                                        day_stats.setWastedBusyTime(sched.daily_wasted_time_scheduling.get(day, 0.0))
                                        day_stats.setNumSuccessfulTransactions(sched.daily_success_transactions.get(day, 0))
                                        day_stats.setNumFailedTransactions(sched.daily_failed_transactions.get(day, 0))
                                        sched_stats.addPerDayStats(day_stats)
                                    
                                    # Per-Workload Busy Time
                                    for wl_name, useful_time in sched.per_workload_useful_time_scheduling.items():
                                        wl_busy_time = ExperimentResultSet.ExperimentEnv.ExperimentResult.SchedulerStats.PerWorkloadBusyTime.newBuilder()
                                        wl_busy_time.setWorkloadName(wl_name)
                                        wl_busy_time.setUsefulBusyTime(useful_time)
                                        wl_busy_time.setWastedBusyTime(sched.per_workload_wasted_time_scheduling.get(wl_name, 0.0))
                                        sched_stats.addPerWorkloadBusyTime(wl_busy_time)
                                        
                                    # Other scheduler stats
                                    sched_stats.setNumSuccessfulTransactions(sched.num_successful_transactions)
                                    sched_stats.setNumFailedTransactions(sched.num_failed_transactions)
                                    # ... (all other scheduler stats) ...
                                    experiment_result.addSchedulerStats(sched_stats)

                                # Sweep scheduler stats
                                for sched_name, workload_names in self.scheduler_workloads_to_sweep_over.items():
                                    for wl_name in workload_names:
                                        swl = ExperimentResultSet.ExperimentEnv.ExperimentResult.SchedulerWorkload.newBuilder()
                                        swl.setSchedulerName(sched_name)
                                        swl.setWorkloadName(wl_name)
                                        experiment_result.addSweepSchedulerWorkload(swl)

                                experiment_result.setConstantThinkTime(constant_think_time)
                                experiment_result.setPerTaskThinkTime(per_task_think_time)
                                
                                # Add this result to the environment
                                experiment_env.addExperimentResult(experiment_result.build())
                                
                                # --- End of Protobuf --
                                # The original file also printed a large debug string.
                                # We will skip that here as it's all captured in the protobuf.

                            else:
                                print(f"Simulation timed out for C={constant_think_time}, L={per_task_think_time}")
                            # End of black_list_percent loop
                        # End of constant_think_time loop
                    # End of per_task_think_time loop
                # End of avg_job_interarrival_time loop

            experiment_result_set.addExperimentEnv(experiment_env.build())
            # End of workload_desc loop

        # Write the final results to the output file
        print(f"Writing simulation results to {output_filename}")
        with open(output_filename, "wb") as output:
            experiment_result_set.build().writeTo(output)

        print(f"Experiment {self.name} finished.")