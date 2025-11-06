#!/usr/bin/env python3

"""
Python port of the Workloads.scala object.

This file holds constant definitions for various Workload and CellState
configurations, which are then imported by the main simulation script.
"""

from pathlib import Path
from CoreSimulation import (
    CellStateDesc, 
    WorkloadDesc,
    ExpExpExpWorkloadGenerator,
    PrefillPbbTraceWorkloadGenerator,
    TraceAllWLGenerator
)

# =R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-R-A.Set up CellStateDescs
exampleCellStateDesc = CellStateDesc(num_machines=10000,
                                         cpus_per_machine=4.0,
                                         mem_per_machine=16.0)

# ==============================================================================
# Example Workload 1: ExpExpExp Generator (no prefill)
# ==============================================================================
exampleWorkloadGeneratorBatch = ExpExpExpWorkloadGenerator(
    workload_name="Batch",
    init_avg_job_interarrival_time=10.0,
    avg_tasks_per_job=100.0,
    avg_job_duration=100.0,
    avg_cpus_per_task=1.0,
    avg_mem_per_task=2.0
)

exampleWorkloadGeneratorService = ExpExpExpWorkloadGenerator(
    workload_name="Service",
    init_avg_job_interarrival_time=20.0,
    avg_tasks_per_job=10.0,
    avg_job_duration=500.0,
    avg_cpus_per_task=1.0,
    avg_mem_per_task=2.0
)

exampleWorkloadDesc = WorkloadDesc(
    cell="example",
    assignment_policy="CMB_PBB",
    workload_generators=[
        exampleWorkloadGeneratorBatch,
        exampleWorkloadGeneratorService
    ],
    cell_state_desc=exampleCellStateDesc
)

# ==============================================================================
# Example Workload 2: ExpExpExp Generator (WITH prefill)
# ==============================================================================
examplePrefillTraceFileName = "traces/example-init-cluster-state.log"
assert Path(examplePrefillTraceFileName).exists(), f"Trace file not found: {examplePrefillTraceFileName}"

exampleBatchPrefillTraceWLGenerator = PrefillPbbTraceWorkloadGenerator(
    "PrefillBatch", examplePrefillTraceFileName
)
exampleServicePrefillTraceWLGenerator = PrefillPbbTraceWorkloadGenerator(
    "PrefillService", examplePrefillTraceFileName
)
exampleBatchServicePrefillTraceWLGenerator = PrefillPbbTraceWorkloadGenerator(
    "PrefillBatchService", examplePrefillTraceFileName
)

exampleWorkloadPrefillDesc = WorkloadDesc(
    cell="example",
    assignment_policy="CMB_PBB",
    workload_generators=[
        exampleWorkloadGeneratorBatch,
        exampleWorkloadGeneratorService
    ],
    cell_state_desc=exampleCellStateDesc,
    prefill_workload_generators=[
        exampleBatchServicePrefillTraceWLGenerator
    ]
)

# ==============================================================================
# Example Workload 3: Trace-All Generator (WITH prefill)
# ==============================================================================
exampleInterarrivalTraceFileName = "traces/job-distribution-traces/example_interarrival_cmb.log"
exampleNumTasksTraceFileName = "traces/job-distribution-traces/example_csizes_cmb.log"
exampleJobDurationTraceFileName = "traces/job-distribution-traces/example_runtimes_cmb.log"

assert Path(exampleInterarrivalTraceFileName).exists(), f"Trace file not found: {exampleInterarrivalTraceFileName}"
assert Path(exampleNumTasksTraceFileName).exists(), f"Trace file not found: {exampleNumTasksTraceFileName}"
assert Path(exampleJobDurationTraceFileName).exists(), f"Trace file not found: {exampleJobDurationTraceFileName}"

exampleWorkloadGeneratorTraceAllBatch = TraceAllWLGenerator(
    workload_name="Batch",
    interarrival_trace_file_name=exampleInterarrivalTraceFileName,
    tasks_per_job_trace_file_name=exampleNumTasksTraceFileName,
    job_duration_trace_file_name=exampleJobDurationTraceFileName,
    prefill_trace_file_name=examplePrefillTraceFileName,
    max_cpus_per_task=3.9,  # Machines in example cluster have 4 CPUs
    max_mem_per_task=15.9   # Machines in example cluster have 16GB mem
)

exampleWorkloadGeneratorTraceAllService = TraceAllWLGenerator(
    workload_name="Service",
    interarrival_trace_file_name=exampleInterarrivalTraceFileName,
    tasks_per_job_trace_file_name=exampleNumTasksTraceFileName,
    job_duration_trace_file_name=exampleJobDurationTraceFileName,
    prefill_trace_file_name=examplePrefillTraceFileName,
    max_cpus_per_task=3.9,
    max_mem_per_task=15.9
)

exampleTraceAllWorkloadPrefillDesc = WorkloadDesc(
    cell="example",
    assignment_policy="CMB_PBB",
    workload_generators=[
        exampleWorkloadGeneratorTraceAllBatch,
        exampleWorkloadGeneratorTraceAllService
    ],
    cell_state_desc=exampleCellStateDesc,
    prefill_workload_generators=[
        exampleBatchServicePrefillTraceWLGenerator
    ]
)