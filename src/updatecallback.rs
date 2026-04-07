use veilid_core::*;
use std::collections::VecDeque;
use flume::{Sender, Selector};
use std::time::Duration;
use veilid_core::AttachmentState;
use std::collections::HashMap;
use tokio::sync::Semaphore;
use std::sync::Arc;

use crate::veilidfns::*;
use crate::privateroute::*;
use crate::helpers::*;
use crate::specialdht::*;
use crate::basicdht::*;


const MAX_CONCURRENT_TASKS: usize = 500;



// Collectors for different event types
pub struct EventCollectors {
    pub log_tx: Option<Sender<AppEvent>>,
    pub message_tx: Option<Sender<AppEvent>>,
    pub appcall_tx: Option<Sender<AppEvent>>,
    pub attachment_tx: Option<Sender<AppEvent>>,
    pub network_tx: Option<Sender<AppEvent>>,
    pub config_tx: Option<Sender<AppEvent>>,
    pub route_tx: Option<Sender<AppEvent>>,
    pub value_tx: Option<Sender<AppEvent>>,
}

// Stored message for processing
#[derive(Debug, Clone)]
pub struct StoredMessage {
    pub route_id: Option<String>,
    pub data: Vec<u8>,
    pub received_at: std::time::Instant,
}


// -Event types-  that can be sent through channels
#[derive(Debug, Clone)]
pub enum AppEvent {
    Log {
        log_level: String,
        message: String,
        backtrace: Option<String>,
    },
    
    AppMessage {
        route_id: Option<String>,
        data: Vec<u8>,
    },
    
    AppCall {
        route_id: Option<String>,
        message: Vec<u8>,
        call_id: String,
    },
    
    Attachment {
        state: AttachmentState,
        public_internet_ready: bool,
        local_network_ready: bool,
    },
    
    Network {
        started: bool,
        bps_down: u64,
        bps_up: u64,
        peers: Vec<PeerTableData>,
    },
    
    Config {
        config: VeilidConfig,
    },
    
    RouteChange {
        dead_routes: Vec<RouteId>,
        dead_remote_routes: Vec<RouteId>,
    },
    
    ValueChange {
        key: RecordKey,
        subkeys: ValueSubkeyRangeSet,
        count: u32,
        value: Option<ValueData>,
    },
    
    Shutdown,
}

/////////////////////////////////////////
//
//	main update_callback function
//
/////////////////////////////////////////

pub fn update_callback(
    update: VeilidUpdate,
    collectors: &EventCollectors,
) {
    match update {
        VeilidUpdate::Log(veilid_log) => {
            if let Some(tx) = &collectors.log_tx {
                let _ = tx.send(AppEvent::Log {
                    log_level: format!("{:?}", veilid_log.log_level),
                    message: veilid_log.message,
                    backtrace: veilid_log.backtrace,
                });
            }
        }

        VeilidUpdate::AppMessage(veilid_app_message) => {
            if let Some(tx) = &collectors.message_tx {
                let _ = tx.send(AppEvent::AppMessage {
                    route_id: veilid_app_message.route_id().map(|r| r.to_string()),
                    data: veilid_app_message.message().to_vec(),
                });
            }
        }

        VeilidUpdate::AppCall(veilid_app_call) => {
            if let Some(tx) = &collectors.appcall_tx {
                let _ = tx.send(AppEvent::AppCall {
                    route_id: veilid_app_call.route_id().map(|r| r.to_string()),
                    message: veilid_app_call.message().to_vec(),
                    call_id: veilid_app_call.id().to_string(),
                });
            }
        }

        VeilidUpdate::Attachment(veilid_state_attachment) => {
            if let Some(tx) = &collectors.attachment_tx {
                let _ = tx.send(AppEvent::Attachment {
                    state: veilid_state_attachment.state,
                    public_internet_ready: veilid_state_attachment.public_internet_ready,
                    local_network_ready: veilid_state_attachment.local_network_ready,
                });
            }
        }

        VeilidUpdate::Network(veilid_state_network) => {
            if let Some(tx) = &collectors.network_tx {
                let _ = tx.send(AppEvent::Network {
                    started: veilid_state_network.started,
                    bps_down: veilid_state_network.bps_down.into(),
                    bps_up: veilid_state_network.bps_up.into(),
                    peers: veilid_state_network.peers.clone(),
                });
            }
        }

        VeilidUpdate::Config(veilid_state_config) => {
            if let Some(tx) = &collectors.config_tx {
                let _ = tx.send(AppEvent::Config {
                    config: veilid_state_config.config,
                });
            }
        }

        VeilidUpdate::RouteChange(veilid_route_change) => {
            if let Some(tx) = &collectors.route_tx {
                let _ = tx.send(AppEvent::RouteChange {
                    dead_routes: veilid_route_change.dead_routes.clone(),
                    dead_remote_routes: veilid_route_change.dead_remote_routes.clone(),
                });
            }
        }

        VeilidUpdate::ValueChange(veilid_value_change) => {
            if let Some(tx) = &collectors.value_tx {
                let _ = tx.send(AppEvent::ValueChange {
                    key: veilid_value_change.key,
                    subkeys: veilid_value_change.subkeys.clone(),
                    count: veilid_value_change.count,
                    value: veilid_value_change.value.clone(),
                });
            }
        }

        VeilidUpdate::Shutdown => {
            // Send shutdown to all active channels
            if let Some(tx) = &collectors.log_tx {
                let _ = tx.send(AppEvent::Shutdown);
            }
            if let Some(tx) = &collectors.message_tx {
                let _ = tx.send(AppEvent::Shutdown);
            }
            if let Some(tx) = &collectors.appcall_tx {
                let _ = tx.send(AppEvent::Shutdown);
            }
            if let Some(tx) = &collectors.attachment_tx {
                let _ = tx.send(AppEvent::Shutdown);
            }
            if let Some(tx) = &collectors.network_tx {
                let _ = tx.send(AppEvent::Shutdown);
            }
            if let Some(tx) = &collectors.config_tx {
                let _ = tx.send(AppEvent::Shutdown);
            }
            if let Some(tx) = &collectors.route_tx {
                let _ = tx.send(AppEvent::Shutdown);
            }
            if let Some(tx) = &collectors.value_tx {
                let _ = tx.send(AppEvent::Shutdown);
            }
        }
    }
}


/////////////////////////////////////////
//
//	Individual listener functions
//
/////////////////////////////////////////

pub async fn run_log_listener(rx: flume::Receiver<AppEvent>) {
    loop {
        match rx.recv_async().await {
            Ok(AppEvent::Log { log_level, message, backtrace }) => {
                println!("[LOG] [{}] {}", log_level, message);
                if let Some(bt) = backtrace {
                    println!("Backtrace: {}", bt);
                }
            }

            Ok(AppEvent::Shutdown) => {
                println!("Log listener shutting down...");
                break;
            }

            Ok(_) => {}

            Err(_) => {
                println!("Log channel closed");
                break;
            }
        }
    }
}


pub async fn run_message_listener(rx: flume::Receiver<AppEvent>) {
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_TASKS));

    loop {
        // Load level indicator
        let in_use = MAX_CONCURRENT_TASKS - semaphore.available_permits();
        if in_use > 400 {
            println!("?? High load: {} active tasks", in_use);
        }

        match rx.recv_async().await {
            Ok(AppEvent::AppMessage { route_id, data }) => {
                let stored = StoredMessage {
                    route_id,
                    data,
                    received_at: std::time::Instant::now(),
                };

                let sem = semaphore.clone();

                // Non-blocking: reject if overloaded
                match sem.try_acquire_owned() {
                    Ok(permit) => {
                        tokio::spawn(async move {
                            // permit is held for duration of task
                            let _permit = permit;
			    println!("MessageGet");
                            //processingstuff(stored).await;
                        });
                    }
                    Err(_) => {
                        // Too many concurrent tasks
                        println!("Dropping message: system overloaded (> {})", MAX_CONCURRENT_TASKS);
                    }
                }
            }

            Ok(AppEvent::Shutdown) => {
                println!("Message listener shutting down...");
                break;
            }

            Ok(_) => {}

            Err(_) => {
                println!("Message channel closed");
                break;
            }
        }
    }
}


pub async fn run_appcall_listener(rx: flume::Receiver<AppEvent>) {
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_TASKS));

    loop {
        let in_use = MAX_CONCURRENT_TASKS - semaphore.available_permits();
        if in_use > 400 {
            println!("?? High AppCall load: {} active tasks", in_use);
        }

        match rx.recv_async().await {
            Ok(AppEvent::AppCall { route_id, message, call_id }) => {
                println!("[APPCALL]  Call ID: {}", call_id);

                let sem = semaphore.clone();

                match sem.try_acquire_owned() {
                    Ok(permit) => {
                        tokio::spawn(async move {
                            let _permit = permit;

                            // TODO: Process AppCall and send response
                            // You would typically use veilid.app_call_reply() here
                            println!("Processing AppCall: {}", call_id);
                        });
                    }
                    Err(_) => {
                        println!("?? Dropping AppCall: system overloaded");
                    }
                }
            }

            Ok(AppEvent::Shutdown) => {
                println!("AppCall listener shutting down...");
                break;
            }

            Ok(_) => {}

            Err(_) => {
                println!("AppCall channel closed");
                break;
            }
        }
    }
}


pub async fn run_attachment_listener(rx: flume::Receiver<AppEvent>) {
    loop {
        match rx.recv_async().await {
            Ok(AppEvent::Attachment { state, public_internet_ready, local_network_ready }) => {
                println!("[ATTACHMENT] State: {:?}", state);
                println!("  Public Internet Ready: {}", public_internet_ready);
                println!("  Local Network Ready: {}", local_network_ready);

                if state.is_attached() {
                    println!("? Node is now attached!");
                }
            }

            Ok(AppEvent::Shutdown) => {
                println!("Attachment listener shutting down...");
                break;
            }

            Ok(_) => {}

            Err(_) => {
                println!("Attachment channel closed");
                break;
            }
        }
    }
}


pub async fn run_network_listener(rx: flume::Receiver<AppEvent>) {
    loop {
        match rx.recv_async().await {
            Ok(AppEvent::Network { started, bps_down, bps_up, peers }) => {
                println!("[NETWORK] Started: {} | ? {} bps | ? {} bps | Peers: {:?}",
                    started, bps_down, bps_up, peers.len());
            }

            Ok(AppEvent::Shutdown) => {
                println!("Network listener shutting down...");
                break;
            }

            Ok(_) => {}

            Err(_) => {
                println!("Network channel closed");
                break;
            }
        }
    }
}


pub async fn run_config_listener(rx: flume::Receiver<AppEvent>) {
    loop {
        match rx.recv_async().await {
            Ok(AppEvent::Config { config }) => {
                println!("[CONFIG] Configuration updated");
                // Process config changes as needed
            }

            Ok(AppEvent::Shutdown) => {
                println!("Config listener shutting down...");
                break;
            }

            Ok(_) => {}

            Err(_) => {
                println!("Config channel closed");
                break;
            }
        }
    }
}


pub async fn run_route_listener(
    veilid: VeilidAPI,
    rx: flume::Receiver<AppEvent>,
    dht_info: CreatedDHTInfo,
) {
    // lets parse out dht_info first.
    let dht_key = dht_info.record_key;

    let writer_kp = match dht_info.keypairs_by_subkey.get(BLOB_LOCATION as usize) {
        Some(kp) => kp.clone(),
        None => {
            println!("Invalid subkey index");
            return;
        }
    };


    // --------------------------------------------------
    // 1. Initial route creation
    // --------------------------------------------------
    let mut current = match maintain_private_route_dht(
        veilid.clone(),
        dht_key.clone(),
        writer_kp.clone(),
        BLOB_LOCATION,
    ).await {
        Ok(route) => route,
        Err(e) => {
            println!("Failed to create initial route: {:?}", e);
            return;
        }
    };

    loop {
        match rx.recv_async().await {
            Ok(AppEvent::RouteChange { dead_routes, dead_remote_routes }) => {
                println!("[ROUTE CHANGE]");

                if !dead_routes.is_empty() {
                    println!("  Dead Routes: {:?}", dead_routes);
                }
                if !dead_remote_routes.is_empty() {
                    println!("  Dead Remote Routes: {:?}", dead_remote_routes);
                }

                // --------------------------------------------------
                // If OUR route died ? recreate
                // --------------------------------------------------
                if dead_routes.contains(&current.route_id) {
                    println!("[route] Our route died, recreating...");

                    // release old route
                    let _ = veilid.release_private_route(current.route_id.clone());

                    // create + publish new one
                    match maintain_private_route_dht(
                        veilid.clone(),
                        dht_key.clone(),
                        writer_kp.clone(),
                        BLOB_LOCATION,
                    ).await {
                        Ok(new_route) => {
                            current = new_route;
                            println!("[route] New route {:?}", current.route_id);
                        }
                        Err(e) => {
                            println!("Failed to recreate route: {:?}", e);
                        }
                    }
                }
            }

            Ok(AppEvent::Shutdown) => {
                println!("Route listener shutting down...");

                // tombstone write
                let empty_record = RouteBlobRecord {
                    blob: Vec::new(),
                    timestamp: get_current_timestamp(),
                };

                // I could add a DHT write to indicate I'm offline.

                let _ = veilid.release_private_route(current.route_id);

                println!("[route] Clean shutdown complete");
                break;
            }

            Ok(_) => {}

            Err(_) => {
                println!("Route channel closed");
                break;
            }
        }
    }
}


pub async fn run_value_listener(rx: flume::Receiver<AppEvent>) {
    loop {
        match rx.recv_async().await {
            Ok(AppEvent::ValueChange { key, subkeys, count, value }) => {
                println!("[VALUE CHANGE] Key: {:?}", key);
                println!("  Subkeys: {:?}", subkeys);
                println!("  Count: {}", count);
                if let Some(val) = value {
                    println!("  New Value: {} bytes", val.data().len());
                }
            }

            Ok(AppEvent::Shutdown) => {
                println!("Value listener shutting down...");
                break;
            }

            Ok(_) => {}

            Err(_) => {
                println!("Value channel closed");
                break;
            }
        }
    }
}









