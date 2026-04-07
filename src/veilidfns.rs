use std::sync::Arc;
use flume::{Sender};
use veilid_core::*;

use crate::updatecallback::*;

pub struct NodeHandle {
    pub name: String,
    pub veilid: VeilidAPI,
    pub ready_rx: flume::Receiver<()>,
    
    // Separate event receivers for each update type
    pub log_rx: Option<flume::Receiver<AppEvent>>,
    pub message_rx: Option<flume::Receiver<AppEvent>>,
    pub appcall_rx: Option<flume::Receiver<AppEvent>>,
    pub attachment_rx: Option<flume::Receiver<AppEvent>>,
    pub network_rx: Option<flume::Receiver<AppEvent>>,
    pub config_rx: Option<flume::Receiver<AppEvent>>,
    pub route_rx: Option<flume::Receiver<AppEvent>>,
    pub value_rx: Option<flume::Receiver<AppEvent>>,
}

pub async fn create_node(index: usize) -> Result<NodeHandle, Box<dyn std::error::Error + Send + Sync>> {
    let node_name = format!("Node{}", index + 1);

    // Channel to signal when node is ready
    let (ready_tx, ready_rx) = flume::bounded::<()>(1);

    // Create separate channels for each event type
    let (log_tx, log_rx) = flume::unbounded::<AppEvent>();
    let (message_tx, message_rx) = flume::unbounded::<AppEvent>();
    let (appcall_tx, appcall_rx) = flume::unbounded::<AppEvent>();
    let (attachment_tx, attachment_rx) = flume::unbounded::<AppEvent>();
    let (network_tx, network_rx) = flume::unbounded::<AppEvent>();
    let (config_tx, config_rx) = flume::unbounded::<AppEvent>();
    let (route_tx, route_rx) = flume::unbounded::<AppEvent>();
    let (value_tx, value_rx) = flume::unbounded::<AppEvent>();

    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|x| x.parent().map(|p| p.to_owned()))
        .unwrap_or_else(|| ".".into());

    let config = VeilidConfig {
        program_name: "Veilid Multi-Node Example".into(),
        namespace: node_name.clone(),

        protected_store: VeilidConfigProtectedStore {
            always_use_insecure_storage: true,
            directory: exe_dir
                .join(format!(".veilid/{node_name}/protected_store"))
                .to_string_lossy()
                .to_string(),
            ..Default::default()
        },

        table_store: VeilidConfigTableStore {
            directory: exe_dir
                .join(format!(".veilid/{node_name}/table_store"))
                .to_string_lossy()
                .to_string(),
            ..Default::default()
        },

        ..Default::default()
    };

    // Wrap all channels into EventCollectors
    let collectors = EventCollectors {
        log_tx: Some(log_tx),
        message_tx: Some(message_tx),
        appcall_tx: Some(appcall_tx),
        attachment_tx: Some(attachment_tx),
        network_tx: Some(network_tx),
        config_tx: Some(config_tx),
        route_tx: Some(route_tx),
        value_tx: Some(value_tx),
    };

    let cb = {
        let collectors = Arc::new(collectors);
        Arc::new(move |update| {
            update_callback(update, &collectors);
        })
    };

    let veilid = veilid_core::api_startup(cb, config).await?;

    // Signal node is ready
    let _ = ready_tx.send(());

    Ok(NodeHandle {
        name: node_name,
        veilid,
        ready_rx,
        log_rx: Some(log_rx),
        message_rx: Some(message_rx),
        appcall_rx: Some(appcall_rx),
        attachment_rx: Some(attachment_rx),
        network_rx: Some(network_rx),
        config_rx: Some(config_rx),
        route_rx: Some(route_rx),
        value_rx: Some(value_rx),
    })
}


// ------------------------------------------------------------
// Creates multiple nodes (utilizing create_node)
// ------------------------------------------------------------
pub async fn create_nodes(count: usize) -> Result<Vec<NodeHandle>, Box<dyn std::error::Error + Send + Sync>> {
    let mut nodes = Vec::with_capacity(count);

    for i in 0..count {
        let node = create_node(i).await?;
        println!("[{}] created", node.name);
        nodes.push(node);
    }

    Ok(nodes)
}


// ------------------------------------------------------------
// Attaches all the nodes
// ------------------------------------------------------------
pub async fn attach_all(nodes: &mut [NodeHandle]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    for node in nodes.iter_mut() {
        println!("[{}] attaching...", node.name);
        node.veilid.attach().await?;
    }

    for node in nodes.iter() {
        node.ready_rx.recv_async().await?;
    }

    println!("All nodes attached");
    Ok(())
}


// ------------------------------------------------------------
// Starts all listener tasks for a node
// ------------------------------------------------------------
pub fn start_listeners(node: &mut NodeHandle) -> Vec<tokio::task::JoinHandle<()>> {
    let mut handles = Vec::new();

    // Start log listener
    if let Some(rx) = node.log_rx.take() {
        handles.push(tokio::spawn(async move {
            run_log_listener(rx).await;
        }));
    }

    // Start message listener
    if let Some(rx) = node.message_rx.take() {
        handles.push(tokio::spawn(async move {
            run_message_listener(rx).await;
        }));
    }

    // Start appcall listener
    if let Some(rx) = node.appcall_rx.take() {
        handles.push(tokio::spawn(async move {
            run_appcall_listener(rx).await;
        }));
    }

    // Start attachment listener
    if let Some(rx) = node.attachment_rx.take() {
        handles.push(tokio::spawn(async move {
            run_attachment_listener(rx).await;
        }));
    }

    // Start network listener
    if let Some(rx) = node.network_rx.take() {
        handles.push(tokio::spawn(async move {
            run_network_listener(rx).await;
        }));
    }

    // Start config listener
    if let Some(rx) = node.config_rx.take() {
        handles.push(tokio::spawn(async move {
            run_config_listener(rx).await;
        }));
    }

    // Start route listener
	// this will be done after we set up our DHT

    // Start value listener
    if let Some(rx) = node.value_rx.take() {
        handles.push(tokio::spawn(async move {
            run_value_listener(rx).await;
        }));
    }

    handles
}


// ------------------------------------------------------------
// Starts listeners for all nodes
// ------------------------------------------------------------
pub fn start_all_listeners(nodes: &mut [NodeHandle]) -> Vec<tokio::task::JoinHandle<()>> {
    let mut all_handles = Vec::new();

    for node in nodes.iter_mut() {
        println!("[{}] starting listeners...", node.name);
        let handles = start_listeners(node);
        all_handles.extend(handles);
    }

    println!("All listeners started");
    all_handles
}


// ------------------------------------------------------------
// Shuts down all the nodes
// ------------------------------------------------------------
pub async fn shutdown_all(nodes: Vec<NodeHandle>) {
    for node in nodes {
        println!("[{}] shutting down", node.name);
        node.veilid.shutdown().await;
    }
}