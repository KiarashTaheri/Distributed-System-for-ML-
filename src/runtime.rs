use std::collections::HashMap;
use chrono::Utc;
use distributed::{WorkerHeartBeat, RunTimeControlMessage, ControlCommand};

const HEARTBEAT_OK: u64  = 2;
const HEARTBEAT_WARN: u64 = 5; 
const HEARTBEAT_BAD: u64 = 7;

const RUNNING: &str = " RUNNING";
const DRAINING: &str = "DRAINING";
const STOPPED: &str = "STOPPED";


#[derive(Debug, Clone)]
enum WorkerState {
    RUNNING,
    DRAINING,
    STOPPED,
}

#[derive(Debug, Clone)]
struct Shard {
    shard_id: i64,
    packet_start: i64,
    packet_end: i64,
    assigned_to: Option<i64>,
    last_packet_sent: i64,
    assignment_id: Option<i64>, // new field
}

impl Shard {
    fn new(shard_id: i64, packet_start: i64, packet_end: i64) -> Shard {
        Shard {
            shard_id,
            packet_start,
            packet_end,
            assigned_to: None,
            last_packet_sent: 0,
        }
    }
}

#[derive(Debug, Clone)]
struct Worker {
    worker_id: i64,
    worker_state: WorkerState,
    last_checkpoint_sent: u64,
    assigned_shards: Vec<Shard>,
    last_heartbeat_sent: u64,
}

impl Worker {
    fn new(worker_id: i64, state: WorkerState) -> Worker {
        Worker {
            worker_id,
            worker_state: state,
            last_checkpoint_sent: 0,
            assigned_shards: Vec::new(),
            last_heartbeat_sent: 0,
        }
    }
}

#[derive(Debug)]
struct RunTime {
    available_workers: HashMap<i64, Worker>,
    shards_assigned: Vec<Shard>,
    shards_not_assigned: Vec<Shard>,
    shards_completed: Vec<Shard>,
    worker_shard_assignment: HashMap<i64, Vec<(i64, i64)>>, // worker_id -> Vec<(assignment_id, shard_id)>
    assignment_worker: HashMap<i64, i64>,                    // assignment_id -> worker_id
    next_assignment_id: i64, // tracks the next assignment
}

impl RunTime {
    fn new() -> RunTime {
        RunTime {
            available_workers: HashMap::new(),
            shards_assigned: Vec::new(),
            shards_not_assigned: Vec::new(),
            shards_completed: Vec::new(),
            worker_shard_assignment: HashMap::new(),
            assignment_worker: HashMap::new(),
            next_assignment_id: 1, // could be wrong
        }
    }
}

fn assigning_work(req: WorkerRequest, runtime: &mut RunTime) -> RunTimeResponse {
    let worker_id = req.worker_id;

    // Ensure worker exists
    let worker = runtime.available_workers.entry(worker_id)
        .or_insert_with(|| Worker::new(worker_id, WorkerState::RUNNING));

    // Determine how many shards to assign
    let remaining = runtime.shards_not_assigned.len();
    if remaining == 0 {
        return RunTimeResponse::new_empty(); // no work to assign
    }

    let assign_count = remaining.min(50);
    
    // Drain shards from unassigned
    let mut shards_being_assigned: Vec<Shard> = runtime.shards_not_assigned
        .drain(0..assign_count)
        .collect();

    // Generate assignment ID
    let assignment_id = runtime.next_assignment_id;
    runtime.next_assignment_id += 1;

    // Update shards with assignment info
    for shard in &mut shards_being_assigned {
        shard.assigned_to = Some(worker_id);
        shard.assignment_id = Some(assignment_id);
    }

    // Update worker and runtime
    worker.assigned_shards.extend(shards_being_assigned.clone());
    runtime.shards_assigned.extend(shards_being_assigned.clone());

    // Update mapping tables
    let entry = runtime.worker_shard_assignment.entry(worker_id)
        .or_insert_with(Vec::new);

    for shard in &shards_being_assigned {
        entry.push((assignment_id, shard.shard_id));
    }

    runtime.assignment_worker.insert(assignment_id, worker_id);

    // Prepare RunTimeResponse
    RunTimeResponse {
        assignment_id,
        shard_ids: shards_being_assigned.iter().map(|s| s.shard_id).collect(),
    }
}

// Sends heart beat to runtime to ensure it's alive
fn handle_heartbeat_event(
    runtime: &mut RunTime,
    heartbeat: WorkerHeartBeat,
) -> RunTimeControlMessage {
    let worker_id = heartbeat.worker_id;

    // Try to get the worker as mutable
    if let Some(worker) = runtime.available_workers.get_mut(&worker_id) {
        // Optional: calculate time since last heartbeat (before updating)
        let now = Utc::now().timestamp_millis();
        let delta = now - worker.last_heartbeat_sent as i64;

        // Update worker's heartbeat info
        worker.last_heartbeat_sent = heartbeat.timestamp_unix_ms as u64;
        worker.worker_state = match heartbeat.worker_state {
            distributed::WorkerState::RUNNING => WorkerState::RUNNING,
            distributed::WorkerState::DRAINING => WorkerState::DRAINING,
            distributed::WorkerState::STOPPED => WorkerState::STOPPED,
        };

        // Determine what command to send back based on state
        let command = match worker.worker_state {
            WorkerState::RUNNING => ControlCommand::NONE,
            WorkerState::DRAINING => ControlCommand::DRAIN,
            WorkerState::STOPPED => ControlCommand::STOP,
        };

        // Return the runtime control message
        RunTimeControlMessage {
            command: Some(command),
        }
    } else {
        // Worker not found, send NONE
        RunTimeControlMessage {
            command: Some(ControlCommand::NONE),
        }
    }
}
// Func
fn handle_checkpoint_event(
    runtime: &mut RunTime,
    checkpoint: WorkerCheckpoint) -> RunTimeControlMessage {
        let worker_id = checkpoint.worker_id;
        let assignment_id = checkpoint.assignment_id;
        
        let worker = match runtime.available_workers.get_mut(worker_id) {
            Some(worker) => worker,
            None => {
                return RunTimeControlMessage::NONE;
            }
        };
        
        let owner_assignment_id = match runtime.assignment_worker[asssignment_id] {
            Some(id) => *id,
            None => {
                return RunTimeControlMessage::NONE;
            }
        };

        if owner_assignment_id != assignment_id {
            return RunTimeControlMessage::NONE;
        }

        worker.last_checkpoint_sent = checkpoint.timestamp_unix_ms as u64;
        





    }
        
        
        
        
        
