# Distributed Training Data & Checkpoint Runtime

## Overview
A minimal distributed runtime for coordinating fault-tolerant machine learning training jobs.  
The system shards datasets across workers, persists checkpoints, monitors worker health, and redistributes unfinished work when failures occur.

This project is built to explore **distributed systems**, **machine learning infrastructure**, and **scalability patterns used in production ML platforms**.

---

## Motivation
I am particularly interested in:
- Distributed systems and fault-tolerant runtime design
- Machine learning infrastructure and large-scale training
- Scalability and reliability patterns used at companies such as:
  - OpenAI
  - Google
  - Meta
  - Amazon
  - Netflix
  - Uber
  - Databricks
  - Stripe

This project is a hands-on effort to understand how real-world ML systems coordinate work, manage state, and recover from failures under load.

---

## System Design

### Architecture Overview
The system follows a centralized control-plane architecture where a single runtime coordinates multiple workers.

### Components

#### Central Runtime (Rust)
- Acts as the single source of truth
- Registers and tracks workers
- Splits datasets into shards and assigns them to workers
- Coordinates periodic checkpointing
- Detects worker failures and orchestrates recovery
- Persists runtime and checkpoint state

#### Training Workers (Python)
- Register with the central runtime
- Receive shard assignments
- Execute ML training loops
- Periodically checkpoint progress
- Respond to control signals from the runtime

#### Persistence Layer
- Local filesystem for checkpoint and runtime state
- Designed to support S3-compatible object storage

Workers do not communicate with each other directly.

---

## Dataset Sharding
- The dataset is divided into disjoint shards defined by batch ranges
- Shards are assigned dynamically based on available workers
- Shard reassignment occurs during worker failures or rebalancing

Example:
- Shard 0: batches 0–199
- Shard 1: batches 200–399
- Shard 2: batches 400–599

---

## Checkpointing
- Workers periodically submit checkpoints to the runtime
- Checkpoints include:
  - Shard ID
  - Last completed batch index
  - Model state
  - Optimizer state (optional)
- Checkpoints are written atomically and persisted for recovery

Checkpoint frequency is configurable.

---

## Failure Detection and Recovery
- Workers send periodic heartbeats and checkpoints
- Missed heartbeats or checkpoints mark a worker as failed
- The runtime loads the most recent checkpoint for the shard
- Remaining work is redistributed to healthy workers
- The job completes once all shards are fully processed

System correctness and recovery behavior are the primary focus.

---

## ML Workload
- Example workload: training a small CNN on the MNIST dataset
- Implemented using PyTorch
- Each worker trains independently on its assigned shard
- No gradient synchronization between workers

Model accuracy is secondary to validating system behavior under realistic load.

---

## Tech Stack
- **Rust** — async runtime, concurrency, fault tolerance
- **Python** — worker execution, ML training
- **gRPC / HTTP-2** — control-plane communication
- **PyTorch** — example ML workload
- **Local filesystem** — S3-compatible design
- **Linux profiling tools** — planned

---

## Scope and Non-Goals

### In Scope
- Distributed coordination and state management
- Fault-tolerant checkpointing
- Rust and Python interoperability
- ML-style workloads at scale

### Out of Scope
- Distributed gradient aggregation (AllReduce)
- Model convergence optimization
- Kubernetes-based scheduling
- Frontend dashboards
- Multi-region runtime federation

---

## Summary
This project demonstrates how machine learning training workloads can be made resilient and controllable through careful distributed runtime design. It reflects my interest in ML infrastructure and learning how scalable distributed systems are built and operated in production environments.
