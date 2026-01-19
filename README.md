Distributed Training Data & Checkpoint Runtime

A minimal distributed runtime for coordinating fault-tolerant ML training jobs.
The system assigns dataset shards to workers, persists checkpoints, monitors worker health, and redistributes unfinished work on failure.

Built to explore distributed systems, ML infrastructure, and scalability patterns used in production ML platforms.

Why This Project

I’m deeply interested in:

Distributed systems and fault-tolerant design

Machine learning infrastructure and large-scale training

How real systems scale at companies like OpenAI, Google, Meta, Amazon, Netflix, and Uber

Control planes, data planes, checkpointing, and recovery under load

This project is a hands-on attempt to understand those systems by building a minimal version from scratch.

What It Does

Shards datasets across multiple workers

Tracks worker liveness via heartbeats

Coordinates periodic checkpoints

Recovers from worker failures by redistributing unfinished work

Maintains authoritative job and shard state in a central runtime

A real ML workload (MNIST CNN training) is used to generate realistic compute, IO, and failure behavior.

Architecture (High Level)

Central Runtime (Rust)
Owns authoritative state, assigns shards, persists checkpoints, detects failures, and orchestrates recovery.

Workers (Python)
Run training loops, process assigned shards, and periodically checkpoint progress.

Storage
Local filesystem (designed for S3-compatible object storage).

Communication is handled via gRPC / HTTP-2.
Workers never communicate with each other directly.

Tech Stack

Rust — async runtime, concurrency, fault tolerance

Python — ML training, worker APIs

gRPC / HTTP-2 — orchestration and control plane

PyTorch — example ML workload (MNIST CNN)

Linux profiling tools — performance analysis (planned)

Failure Handling

Missed heartbeats or checkpoints mark a worker as failed

Runtime loads the last checkpoint

Remaining shard work is reassigned to healthy workers

Job completes once all shards are processed

System correctness and recovery behavior are the primary focus.

Scope & Non-Goals

In scope

Distributed coordination

Checkpointing and recovery

Rust + Python interoperability

ML-style workloads at scale

Out of scope

Distributed gradient aggregation (AllReduce)

Model convergence optimization

Kubernetes scheduling

Frontend dashboards

Summary

This project demonstrates how large-scale ML training systems can be made resilient and observable through careful distributed runtime design. It reflects my interest in ML infrastructure and learning how scalable systems are built and operated in production environments.
