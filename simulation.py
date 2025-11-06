#!/usr/bin/env python3

"""
Python port of the cluster-scheduler-simulator Simulation.scala entry point.

This script sets up and runs various scheduling experiments (Monolithic, Mesos, Omega)
by configuring schedulers, workloads, and parameter sweeps.
"""

import sys
import os
import argparse
import shutil
import time
import random
import itertools
import traceback
from datetime import datetime
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Dict, Sequence, Any, Optional, Tuple, Callable
from CoreSimulation import (
    Seed,
    SchedulerDesc,
    ClusterSimulatorDesc,
    ExpExpExpWorkloadGenerator,
    CellStateDesc,
    WorkloadDesc
)
from ExperimentRunner import Experiment
from workloads import exampleTraceAllWorkloadPrefillDesc
from mesos import MesosSimulatorDesc, MesosSchedulerDesc
from omega import OmegaSimulatorDesc, OmegaSchedulerDesc
from monolithic import MonolithicSimulatorDesc, MonolithicScheduler

# ==============================================================================
# --- STUB CLASSES -----------------------------------------------------------
# ==============================================================================
#
# These are dummy placeholder classes. As you provide the real files,
# you will replace these stubs with:
#
# from ClusterSchedulingSimulation.some_file import SchedulerDesc, Experiment, ...
#
# ==============================================================================


# ==============================================================================
# --- HELPER FUNCTIONS ---------------------------------------------------------
# ==============================================================================

def drange(start: float, end: float, step: float) -> List[float]:
    """
    Generates a list of floats, inclusive of end.
    Replicates Scala's (start to end by step).toList
    """
    # Handle potential float precision issues
    n = int(round((end - start) / step)) + 1
    return [start + i * step for i in range(n)]

def generate_omega_scheduler_descs(num_service_scheds: int, num_batch_scheds: int) -> List[OmegaSchedulerDesc]:
    sched_descs = []
    for i in range(1, num_batch_scheds + 1):
        sched_descs.append(
            OmegaSchedulerDesc(name=f"OmegaBatch-{i}",
                               constant_think_times={"Batch": 0.01},
                               per_task_think_times={"Batch": 0.01})
        )
    for i in range(1, num_service_scheds + 1):
        sched_descs.append(
            OmegaSchedulerDesc(name=f"OmegaService-{i}",
                               constant_think_times={"Service": 0.01},
                               per_task_think_times={"Service": 0.01})
        )
    print(f"Generated Omega schedulerDescs: {sched_descs}")
    return sched_descs

SchedulerWorkloadMap = Dict[str, List[str]]

def generate_scheduler_workload_map(scheduler_name_prefix: str,
                                    num_service_scheds: int,
                                    num_batch_scheds: int) -> SchedulerWorkloadMap:
    print(f"Generating workload map with {num_service_scheds} serv scheds & {num_batch_scheds} batch scheds")
    sched_workload_map = {}
    sched_workload_map["Service"] = [f"{scheduler_name_prefix}Service-{i}" for i in range(1, num_service_scheds + 1)]
    sched_workload_map["Batch"] = [f"{scheduler_name_prefix}Batch-{i}" for i in range(1, num_batch_scheds + 1)]
    print(f"Generated schedulerWorkloadMap: {sched_workload_map}")
    return sched_workload_map

SchedulerWorkloadsToSweep = Dict[str, List[str]]

def generate_scheduler_workloads_to_sweep(scheduler_name_prefix: str,
                                           num_service_scheds: int,
                                           num_batch_scheds: int) -> SchedulerWorkloadsToSweep:
    print(f"Generating workload map with {num_service_scheds} serv scheds & {num_batch_scheds} batch scheds")
    sched_workloads_to_sweep = {}
    for i in range(1, num_service_scheds + 1):
        sched_workloads_to_sweep[f"{scheduler_name_prefix}Service-{i}"] = ["Service"]
    for i in range(1, num_batch_scheds + 1):
        sched_workloads_to_sweep[f"{scheduler_name_prefix}Batch-{i}"] = ["Batch"]
    print(f"Generated schedulerWorkloadsToSweepMap: {sched_workloads_to_sweep}")
    return sched_workloads_to_sweep

# ==============================================================================
# --- MAIN SIMULATION LOGIC ----------------------------------------------------
# ==============================================================================

def main(input_args: Dict[str, Any]):
    """Main function to configure and run simulations."""
    
    print("\nRUNNING CLUSTER SIMULATOR EXPERIMENTS")
    print("------------------------\n")

    # ===================================
    # Set up SchedulerDesc-s
    # ===================================
    
    # Monolithic
    monolithic_scheduler_desc = SchedulerDesc(
        name="Monolithic",
        constant_think_times={"Batch": 0.01, "Service": 0.01},
        per_task_think_times={"Batch": 0.005, "Service": 0.01}
    )

    # Mesos
   # Mesos
   # Mesos
    mesos_batch_scheduler_desc = MesosSchedulerDesc(
        name="MesosBatch",
        constant_think_times={"Batch": 0.01},
        per_task_think_times={"Batch": 0.005},
        schedule_partial_jobs=True
    )
    mesos_service_scheduler_desc = MesosSchedulerDesc(
        name="MesosService",
        constant_think_times={"Service": 0.01},
        per_task_think_times={"Service": 0.01},
        schedule_partial_jobs=True
    )
    mesos_scheduler_descs = [mesos_batch_scheduler_desc, mesos_service_scheduler_desc]

    mesos_batch_scheduler_2_desc = MesosSchedulerDesc(
        name="MesosBatch-2",
        constant_think_times={"Batch": 0.01},
        per_task_think_times={"Batch": 0.005},
        schedule_partial_jobs=True
    )
    mesos_batch_scheduler_3_desc = MesosSchedulerDesc(
        name="MesosBatch-3",
        constant_think_times={"Batch": 0.01},
        per_task_think_times={"Batch": 0.005},
        schedule_partial_jobs=True
    )
    mesos_batch_scheduler_4_desc = MesosSchedulerDesc(
        name="MesosBatch-4",
        constant_think_times={"Batch": 0.01},
        per_task_think_times={"Batch": 0.005},
        schedule_partial_jobs=True
    )

    # THIS IS THE LINE THAT WAS MISSING FROM MY LAST INSTRUCTION
    mesos_4_batch_scheduler_descs = [
        mesos_batch_scheduler_desc,
        mesos_batch_scheduler_2_desc,
        mesos_batch_scheduler_3_desc,
        mesos_batch_scheduler_4_desc,
        mesos_service_scheduler_desc
    ]

    # Omega (generation is handled by a helper function)

    # ===================================
    # Set up workload-to-scheduler mappings
    # ===================================
    monolithic_scheduler_workload_map = {
        "Batch": ["Monolithic"],
        "Service": ["Monolithic"]
    }
    
    mesos_1_batch_scheduler_workload_map = {
        "Batch": ["MesosBatch"],
        "Service": ["MesosService"]
    }
    
    mesos_4_batch_scheduler_workload_map = {
        "Batch": ["MesosBatch", "MesosBatch-2", "MesosBatch-3", "MesosBatch-4"],
        "Service": ["MesosService"]
    }

    # ===================================
    # Set up a simulatorDesc-s
    # ===================================
    GLOBAL_RUN_TIME = 86400.0  # 1 Day

    monolithic_simulator_desc = MonolithicSimulatorDesc(
        [monolithic_scheduler_desc],
        GLOBAL_RUN_TIME
    )

    mesos_simulator_1_batch_desc = MesosSimulatorDesc(
        mesos_scheduler_descs,
        run_time=GLOBAL_RUN_TIME,
        allocator_constant_think_time=0.001
    )
    
    mesos_simulator_4_batch_desc = MesosSimulatorDesc(
        mesos_4_batch_scheduler_descs,
        run_time=GLOBAL_RUN_TIME,
        allocator_constant_think_time=0.001
    )

    # ===================================
    # Set up parameter sweeps
    # ===================================

    # 91 values.
    full_constant_range = (drange(0.001, 0.01, 0.0005) +
                           drange(0.015, 0.1, 0.005) +
                           drange(0.15, 1.0, 0.05) +
                           drange(1.5, 10.0, 0.5) +
                           drange(15.0, 100.0, 5.0))

    # Full PerTaskRange is 55 values.
    full_per_task_range = (drange(0.001, 0.01, 0.0005) +
                           drange(0.015, 0.1, 0.005) +
                           drange(0.15, 1.0, 0.05))

    # Full lambda is 20 values.
    full_lambda_range = (drange(0.01, 0.11, 0.01) +
                         drange(0.15, 1.0, 0.1))

    full_pickiness_range = drange(0.00, 0.75, 0.05)

    # ... other medium/small ranges omitted for brevity, using full ones ...
    
    # ===================================
    # Choose "experiment environments"
    # ===================================
    all_workload_descs = [exampleTraceAllWorkloadPrefillDesc]

    # ===================================
    # Set up a run of experiments
    # ===================================
    all_experiments: List[Experiment] = []
    wl_descs = all_workload_descs

    # ------------------Omega------------------
    num_omega_service_scheds_range = [1]
    num_omega_batch_scheds_range = [1]

    omega_simulator_setups = []
    for num_omega_service_scheds in num_omega_service_scheds_range:
        for num_omega_batch_scheds in num_omega_batch_scheds_range:
            
            conflict_modes = ["sequence-numbers", "resource-fit"]
            transaction_modes = ["all-or-nothing", "incremental"]
            
            omega_simulator_descs = []
            for conflict_mode, transaction_mode in itertools.product(conflict_modes, transaction_modes):
                omega_simulator_descs.append(
                    OmegaSimulatorDesc(
                        generate_omega_scheduler_descs(num_omega_service_scheds, num_omega_batch_scheds),
                        run_time=GLOBAL_RUN_TIME,
                        conflict_mode=conflict_mode,
                        transaction_mode=transaction_mode
                    )
                )

            omega_scheduler_workload_map = generate_scheduler_workload_map(
                "Omega", num_omega_service_scheds, num_omega_batch_scheds
            )
            
            omega_scheduler_workloads_to_sweep = generate_scheduler_workloads_to_sweep(
                "Omega", num_service_scheds=0, num_batch_scheds=num_omega_batch_scheds
            )
            
            omega_simulator_setups.append(
                (omega_simulator_descs, omega_scheduler_workload_map, omega_scheduler_workloads_to_sweep)
            )

    # ------------------Mesos------------------
    mesos_simulator_desc = mesos_simulator_1_batch_desc
    mesos_scheduler_workload_map = mesos_1_batch_scheduler_workload_map
    mesos_sched_workloads_to_sweep = {"MesosService": ["Service"]}
    mesos_workload_to_sweep = "Service"

    # ===================================
    # Experiment Configuration
    # ===================================
    run_monolithic = True
    run_mesos = True
    run_omega = True

    constant_range = [0.1, 1.0, 10.0]
    per_task_range = [0.005]
    pickiness_range = full_pickiness_range
    inter_arrival_scale_range = [0.009, 0.01, 0.02, 0.1, 0.2, 1.0]
    prefill_cpu_lim = {"PrefillBatchService": 0.6}
    do_logging = False
    timeout = 60.0 * 60.0  # In seconds.

    sweep_c = True
    sweep_l = False
    sweep_cl = False
    sweep_pickiness = False
    sweep_lambda = False

    sweep_dimensions = []
    if sweep_c: sweep_dimensions.append("C")
    if sweep_l: sweep_dimensions.append("L")
    if sweep_cl: sweep_dimensions.append("CL")
    if sweep_pickiness: sweep_dimensions.append("Pickiness")
    if sweep_lambda: sweep_dimensions.append("Lambda")

    # ===================================
    # Output Directory Setup
    # ===================================
    date_time_stamp = datetime.now().strftime("%Y-%m-%d-%H-%M-%S")
    exper_dir = Path("experiment_results")
    exper_dir.mkdir(exist_ok=True) # Make dir if it doesn't exist

    workload_names = "_".join([
        f"{w.cell}{w.assignment_policy}{'_prefilled' if w.prefill_workload_generators else ''}"
        for w in wl_descs
    ])

    output_dir_name = (
        f"{exper_dir}/"
        f"{date_time_stamp}-"
        f"vary_{'_'.join(sweep_dimensions)}-"
        f"{workload_names}-"
        f"{GLOBAL_RUN_TIME:.0f}"
    )
    Path(output_dir_name).mkdir(parents=True, exist_ok=True)
    print(f"Output directory is {output_dir_name}")

    # ===================================
    # Experiment List Generation
    # ===================================

    if run_omega:
        for sim_descs, sched_wl_map, sched_wl_to_sweep in omega_simulator_setups:
            for sim_desc in sim_descs:
                # Corrected: .schedulerDescs -> .scheduler_descs
                num_service_scheds = sum(1 for s in sim_desc.scheduler_descs if "Service" in s.name)
                num_batch_scheds = sum(1 for s in sim_desc.scheduler_descs if "Batch" in s.name)
                
                # Corrected: sim_desc.e -> sim_desc.transaction_mode
                base_name = f"google-omega-{sim_desc.conflict_mode}-{sim_desc.transaction_mode}-{num_service_scheds}_service-{num_batch_scheds}_batch"
                
                # Corrected: All Experiment() arguments are now snake_case
                if sweep_c:
                    all_experiments.append(Experiment(
                        name=f"{base_name}-single_path-vary_c",
                        workload_to_sweep_over="Service",
                        workload_descs=wl_descs,
                        scheduler_workloads_to_sweep_over=sched_wl_to_sweep,
                        constant_think_time_range=constant_range,
                        per_task_think_time_range=[0.005],
                        black_list_percent_range=[0.0],
                        scheduler_workload_map=sched_wl_map,
                        simulator_desc=sim_desc,
                        logging=do_logging,
                        output_directory=output_dir_name,
                        prefill_cpu_limits=prefill_cpu_lim,
                        simulation_timeout=timeout
                    ))
                
                if sweep_cl:
                    all_experiments.append(Experiment(
                        name=f"{base_name}-single_path-vary_cl",
                        workload_to_sweep_over="Service",
                        workload_descs=wl_descs,
                        scheduler_workloads_to_sweep_over=sched_wl_to_sweep,
                        constant_think_time_range=constant_range,
                        per_task_think_time_range=per_task_range,
                        black_list_percent_range=[0.0],
                        scheduler_workload_map=sched_wl_map,
                        simulator_desc=sim_desc,
                        logging=do_logging,
                        output_directory=output_dir_name,
                        prefill_cpu_limits=prefill_cpu_lim,
                        simulation_timeout=timeout
                    ))

                if sweep_l:
                    all_experiments.append(Experiment(
                        name=f"{base_name}-single_path-vary_l",
                        workload_to_sweep_over="Service",
                        workload_descs=wl_descs,
                        scheduler_workloads_to_sweep_over=sched_wl_to_sweep,
                        constant_think_time_range=[0.1],
                        per_task_think_time_range=per_task_range,
                        black_list_percent_range=[0.0],
                        scheduler_workload_map=sched_wl_map,
                        simulator_desc=sim_desc,
                        logging=do_logging,
                        output_directory=output_dir_name,
                        prefill_cpu_limits=prefill_cpu_lim,
                        simulation_timeout=timeout
                    ))
                
                if sweep_pickiness:
                     all_experiments.append(Experiment(
                        name=f"{base_name}-single_path-vary_pickiness",
                        workload_to_sweep_over="Service",
                        workload_descs=wl_descs,
                        scheduler_workloads_to_sweep_over=sched_wl_to_sweep,
                        constant_think_time_range=[0.1],
                        per_task_think_time_range=[0.005],
                        black_list_percent_range=pickiness_range,
                        scheduler_workload_map=sched_wl_map,
                        simulator_desc=sim_desc,
                        logging=do_logging,
                        output_directory=output_dir_name,
                        prefill_cpu_limits=prefill_cpu_lim,
                        simulation_timeout=timeout
                    ))

                if sweep_lambda:
                    all_experiments.append(Experiment(
                        name=f"{base_name}-single_path-vary_lambda",
                        workload_to_sweep_over="Service",
                        workload_descs=wl_descs,
                        scheduler_workloads_to_sweep_over=sched_wl_to_sweep,
                        avg_job_interarrival_time_range=inter_arrival_scale_range,
                        constant_think_time_range=[0.1],
                        per_task_think_time_range=[0.005],
                        black_list_percent_range=[0.0],
                        scheduler_workload_map=sched_wl_map,
                        simulator_desc=sim_desc,
                        logging=do_logging,
                        output_directory=output_dir_name,
                        prefill_cpu_limits=prefill_cpu_lim,
                        simulation_timeout=timeout
                    ))

    if run_mesos:
        # Corrected: All Experiment() arguments are now snake_case
        if sweep_c:
            all_experiments.append(Experiment(
                name="google-mesos-single_path-vary_c",
                workload_to_sweep_over=mesos_workload_to_sweep,
                workload_descs=wl_descs,
                scheduler_workloads_to_sweep_over=mesos_sched_workloads_to_sweep,
                constant_think_time_range=constant_range,
                per_task_think_time_range=[0.005],
                black_list_percent_range=[0.0],
                scheduler_workload_map=mesos_scheduler_workload_map,
                simulator_desc=mesos_simulator_desc,
                logging=do_logging,
                output_directory=output_dir_name,
                prefill_cpu_limits=prefill_cpu_lim,
                simulation_timeout=timeout
            ))
            
        if sweep_cl:
            all_experiments.append(Experiment(
                name="google-mesos-single_path-vary_cl",
                workload_to_sweep_over=mesos_workload_to_sweep,
                workload_descs=wl_descs,
                scheduler_workloads_to_sweep_over=mesos_sched_workloads_to_sweep,
                constant_think_time_range=constant_range,
                per_task_think_time_range=per_task_range,
                black_list_percent_range=[0.0],
                scheduler_workload_map=mesos_scheduler_workload_map,
                simulator_desc=mesos_simulator_desc,
                logging=do_logging,
                output_directory=output_dir_name,
                prefill_cpu_limits=prefill_cpu_lim,
                simulation_timeout=timeout
            ))

        if sweep_l:
            all_experiments.append(Experiment(
                name="google-mesos-single_path-vary_l",
                workload_to_sweep_over=mesos_workload_to_sweep,
                workload_descs=wl_descs,
                scheduler_workloads_to_sweep_over=mesos_sched_workloads_to_sweep,
                constant_think_time_range=[0.1],
                per_task_think_time_range=per_task_range,
                black_list_percent_range=[0.0],
                scheduler_workload_map=mesos_scheduler_workload_map,
                simulator_desc=mesos_simulator_desc,
                logging=do_logging,
                output_directory=output_dir_name,
                prefill_cpu_limits=prefill_cpu_lim,
                simulation_timeout=timeout
            ))

        if sweep_pickiness:
            all_experiments.append(Experiment(
                name="google-mesos-single_path-vary_pickiness",
                workload_to_sweep_over=mesos_workload_to_sweep,
                workload_descs=wl_descs,
                scheduler_workloads_to_sweep_over=mesos_sched_workloads_to_sweep,
                constant_think_time_range=[0.1],
                per_task_think_time_range=[0.005],
                black_list_percent_range=pickiness_range,
                scheduler_workload_map=mesos_scheduler_workload_map,
                simulator_desc=mesos_simulator_desc,
                logging=do_logging,
                output_directory=output_dir_name,
                prefill_cpu_limits=prefill_cpu_lim,
                simulation_timeout=timeout
            ))

        if sweep_lambda:
            all_experiments.append(Experiment(
                name="google-mesos-single_path-vary_lambda",
                workload_to_sweep_over="Service",
                workload_descs=wl_descs,
                scheduler_workloads_to_sweep_over={"MesosService": ["Service"]},
                avg_job_interarrival_time_range=inter_arrival_scale_range,
                constant_think_time_range=[0.1],
                per_task_think_time_range=[0.005],
                black_list_percent_range=[0.0],
                scheduler_workload_map=mesos_scheduler_workload_map,
                simulator_desc=mesos_simulator_desc,
                logging=do_logging,
                output_directory=output_dir_name,
                prefill_cpu_limits=prefill_cpu_lim,
                simulation_timeout=timeout
            ))

    if run_monolithic:
        single_path_setup = ("single", {"Monolithic": ["Service", "Batch"]})
        multi_path_setup = ("multi", {"Monolithic": ["Service"]})

        for multi_or_single, scheduler_workloads_map in [single_path_setup, multi_path_setup]:
            # Corrected: All Experiment() arguments are now snake_case
            if sweep_c:
                all_experiments.append(Experiment(
                    name=f"google-monolithic-{multi_or_single}_path-vary_c",
                    workload_to_sweep_over="Service",
                    workload_descs=wl_descs,
                    scheduler_workloads_to_sweep_over=scheduler_workloads_map,
                    constant_think_time_range=constant_range,
                    per_task_think_time_range=[0.005],
                    black_list_percent_range=[0.0],
                    scheduler_workload_map=monolithic_scheduler_workload_map,
                    simulator_desc=monolithic_simulator_desc,
                    logging=do_logging,
                    output_directory=output_dir_name,
                    prefill_cpu_limits=prefill_cpu_lim,
                    simulation_timeout=timeout
                ))
                
            if sweep_cl:
                all_experiments.append(Experiment(
                    name=f"google-monolithic-{multi_or_single}_path-vary_cl",
                    workload_to_sweep_over="Service",
                    workload_descs=wl_descs,
                    scheduler_workloads_to_sweep_over=scheduler_workloads_map,
                    constant_think_time_range=constant_range,
                    per_task_think_time_range=per_task_range,
                    black_list_percent_range=[0.0],
                    scheduler_workload_map=monolithic_scheduler_workload_map,
                    simulator_desc=monolithic_simulator_desc,
                    logging=do_logging,
                    output_directory=output_dir_name,
                    prefill_cpu_limits=prefill_cpu_lim,
                    simulation_timeout=timeout
                ))

            if sweep_l:
                all_experiments.append(Experiment(
                    name=f"google-monolithic-{multi_or_single}_path-vary_l",
                    workload_to_sweep_over="Service",
                    workload_descs=wl_descs,
                    scheduler_workloads_to_sweep_over=scheduler_workloads_map,
                    constant_think_time_range=[0.1],
                    per_task_think_time_range=per_task_range,
                    black_list_percent_range=[0.0],
                    scheduler_workload_map=monolithic_scheduler_workload_map,
                    simulator_desc=monolithic_simulator_desc,
                    logging=do_logging,
                    output_directory=output_dir_name,
                    prefill_cpu_limits=prefill_cpu_lim,
                    simulation_timeout=timeout
                ))

            if sweep_pickiness:
                all_experiments.append(Experiment(
                    name=f"google-monolithic-{multi_or_single}_path-vary_pickiness",
                    workload_to_sweep_over="Service",
                    workload_descs=wl_descs,
                    scheduler_workloads_to_sweep_over=scheduler_workloads_map,
                    constant_think_time_range=[0.1],
                    per_task_think_time_range=[0.005],
                    black_list_percent_range=pickiness_range,
                    scheduler_workload_map=monolithic_scheduler_workload_map,
                    simulator_desc=monolithic_simulator_desc,
                    logging=do_logging,
                    output_directory=output_dir_name,
                    prefill_cpu_limits=prefill_cpu_lim,
                    simulation_timeout=timeout
                ))

            if sweep_lambda:
                all_experiments.append(Experiment(
                    name=f"google-monolithic-{multi_or_single}_path-vary_lambda",
                    workload_to_sweep_over="Service",
                    workload_descs=wl_descs,
                    scheduler_workloads_to_sweep_over=scheduler_workloads_map,
                    avg_job_interarrival_time_range=inter_arrival_scale_range,
                    constant_think_time_range=[0.1],
                    per_task_think_time_range=[0.005],
                    black_list_percent_range=[0.0],
                    scheduler_workload_map=monolithic_scheduler_workload_map,
                    simulator_desc=monolithic_simulator_desc,
                    logging=do_logging,
                    output_directory=output_dir_name,
                    prefill_cpu_limits=prefill_cpu_lim,
                    simulation_timeout=timeout
                ))
            # ... (Other Monolithic sweep_cl, sweep_l, etc. blocks) ...

    # ===================================
    # Snapshot Settings File
    # ===================================
    # Make a snapshot of this settings file.
    try:
        source_file = Path(__file__)
        dest_file = Path(output_dir_name) / f"{source_file.name}-snapshot"
        shutil.copy(source_file, dest_file)
        print(f"Copied settings snapshot to {dest_file}")
    except Exception as e:
        print(f"Warning: Could not create settings snapshot. {e}")
        print(f"         (This happens if running from an interactive prompt)")
        print(f"         Source file: {source_file.name}")


    # ===================================
    # Run the experiments
    # ===================================
    if input_args["random_seed"] is not None:
        print(f"Using provided random seed: {input_args['random_seed']}")
        Seed.set(input_args["random_seed"])
    else:
        print("--random-seed not set. Using the default seed: 0")
        Seed.set(0)

    num_threads = input_args["thread_pool_size"]
    print(f"Using {num_threads} threads.")
    
    num_total_exps = len(all_experiments)
    if num_total_exps == 0:
        print("No experiments were configured to run. Exiting.")
        return

    print(f"Submitting {num_total_exps} total experiments to the thread pool...")

    # Use ThreadPoolExecutor
    num_finished_exps = 0
    futures = []
    # Note: We must submit a callable function. We assume the
    # Experiment class has a 'run' method that executes the simulation.
    with ThreadPoolExecutor(max_workers=num_threads) as pool:
        for exp in all_experiments:
            futures.append(pool.submit(exp.run))
        
        # Clear memory
        all_experiments = [] 
        
        # Process results as they complete
        for future in as_completed(futures):
            try:
                # Get result to raise any exceptions
                result = future.result()
                num_finished_exps += 1
                print(f"An experiment just finished. In total, {num_finished_exps} of {num_total_exps} have finished.")
                # print(f"Result: {result}") # (Optional)
            except Exception as e:
                print("=" * 60, file=sys.stderr)
                print(f"An experiment FAILED with an exception:", file=sys.stderr)
                traceback.print_exc()
                print("=" * 60, file=sys.stderr)

    print(f"\nDone running all {num_total_exps} experiments.")
    print(f"See output in {output_dir_name}")


# ==============================================================================
# --- SCRIPT ENTRYPOINT --------------------------------------------------------
# ==============================================================================

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Cluster Scheduling Simulator experiments.")
    parser.add_argument(
        "--thread-pool-size",
        type=int,
        default=4,
        help="Number of threads to use for running experiments."
    )
    parser.add_argument(
        "--random-seed",
        type=int,
        default=None,
        help="A specific random seed value to use."
    )
    
    # In Python, unknown arguments will cause an error automatically,
    # and --help is built-in, so we don't need to manually check.
    
    parsed_args = parser.parse_args()
    main(vars(parsed_args))