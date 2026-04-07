use veilid_core::*;
use serde::{Serialize, Deserialize};
use std::error::Error;
use flume::Receiver;



use crate::veilidfns::*;
use crate::basicdht::*;
use crate::updatecallback::*;
use crate::specialdht::*;
use crate::helpers::*;


pub struct PrivateRouteInfo {
    pub route_id: RouteId,
    pub blob: Vec<u8>,
}


// ---------------------------------------------------------------------------------------
// No dead routes!
// ---------------------------------------------------------------------------------------

pub async fn maintain_private_route_dht(
    veilid: VeilidAPI,
    dht_key: RecordKey,
    writer_kp: KeyPair,
    subkey: u32,
) -> Result<PrivateRouteInfo, Box<dyn std::error::Error + Send + Sync>> {

    // --------------------------------------------------
    // 1. Create route
    // --------------------------------------------------
    let current = create_private_route(&veilid).await?;

    // --------------------------------------------------
    // 2. Write to DHT
    // --------------------------------------------------
    let record = RouteBlobRecord {
        blob: current.blob.clone(),
        timestamp: get_current_timestamp(),
    };

    let serialized = bincode::serialize(&record)?;

    write_to_dht(
        &veilid,
        dht_key,
        writer_kp,
        BLOB_LOCATION,
        serialized,
    ).await?;

    println!("[route] Published route {:?}", current.route_id);

    Ok(current)
}


// ---------------------------------------------------------------------------------------
// Helper Loop for private routing
// ---------------------------------------------------------------------------------------

async fn try_again_loop<R, F, Fut>(
    f: F,
) -> VeilidAPIResult<R>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = VeilidAPIResult<R>>,
{
    loop {
        match f().await {
            Ok(v) => return Ok(v),

            Err(VeilidAPIError::TryAgain { .. }) => {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }

            Err(e) => return Err(e),
        }
    }
}


// ---------------------------------------------------------------------------------------
// Create a private route.
// ---------------------------------------------------------------------------------------

pub async fn create_private_route(
    veilid_api: &VeilidAPI,
) -> Result<PrivateRouteInfo, VeilidAPIError> {
    let RouteBlob { route_id, blob } =
        try_again_loop(|| async { veilid_api.new_private_route().await }).await?;

    Ok(PrivateRouteInfo { route_id, blob })
}


// ---------------------------------------------------------------------------------------
// Send a message over a private route
// ---------------------------------------------------------------------------------------

pub async fn send_private_route_message(
    veilid: &VeilidAPI,
    route_blob: &[u8],
    message: impl AsRef<[u8]>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {

    println!("[route] Importing route ({} bytes)", route_blob.len());

    let route_id = loop {
        match veilid.import_remote_private_route(route_blob.to_vec()) {
            Ok(id) => {
                println!("[route] Route imported successfully: {:?}", id);
                break id;
            }
            Err(VeilidAPIError::TryAgain { .. }) => {
                println!("[route] Import retry...");
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
            Err(e) => {
                eprintln!("[route] Import failed: {}", e);
                return Err(e.into());
            }
        }
    };

    let rc = veilid.routing_context()?;

    // Add retry counter to prevent infinite loops
    let mut attempts = 0;
    const MAX_ATTEMPTS: usize = 10;

    loop {
        match rc
            .app_message(
                Target::RouteId(route_id.clone()),
                message.as_ref().to_vec(),
            )
            .await
        {
            Ok(_) => {
                println!("[route] Message sent successfully");
                return Ok(());
            }
            Err(VeilidAPIError::TryAgain { message }) => {
                attempts += 1;
                if attempts >= MAX_ATTEMPTS {
                    eprintln!("[route] Max attempts reached, giving up");
                    return Err(format!("Failed after {} attempts: {}", MAX_ATTEMPTS, message).into());
                }
                println!("[route] Send retry ({}/{}): {}", attempts, MAX_ATTEMPTS, message);
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            Err(e) => {
                eprintln!("[route] Send error: {}", e);
                return Err(e.into());
            }
        }
    }
}

