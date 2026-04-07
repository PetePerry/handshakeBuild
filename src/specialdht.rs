use std::error::Error;
use veilid_core::*;
use serde::{Deserialize, Serialize};

use crate::basicdht::*;
use crate::helpers::*;

////////////////////////////////////////////////////////////////////---------------------------------------------------------
//
// Current Format:
// Subkey 0: Time stamp when user was last online, if they deleted their profile, version number, and other details like that
// Subkey 1: Private Route + Time stamp of last route update,
// Subkey 2: Potential encyption information (Empty for now)
// Subkey 3: Address for list of Chatrooms.
// Subkey 4: Empty for future proofing
// Subkey 5-9: User's Profile.
// Subkey 10-24: Empty for future proofing.
// subkey 25-225: list of DHT's
// subkey 226-255: Empty For future proofing.
//
//////////////////////////////////////////////////////////////////////


#[derive(Serialize, Deserialize)]
pub struct UserInfo {
    pub user_status: bool, // true: they are able, false: they have disabled their account.
    pub version: u8,
    pub last_online: u64,
}




// the DHT should have several functions for writing their blocks,
// the private route Blob should be one function.
// the users status should be another function
// the users profile should be it's own function
// the chatroom list could be part of the users profile.. (should be added to the users save data stored locally)
// list of DHT's should be it's own thing (maybe even it's own .rs file)


// function that sets up a DHT as a user DHT (setting up the chat DHT will be the domain of a diffrent file)



// =======================================================================
// Helper Functions
// =======================================================================

// ----------------------------------------------------------------
// Just update our timestamp so we don't have to worry about the rest of the user info stuff
// ----------------------------------------------------------------

pub async fn update_last_online(
    veilid: &VeilidAPI,
    dht_key: RecordKey,
    user_kp: KeyPair,
) -> Result<(), Box<dyn Error + Send + Sync>> {

    // Read existing UserInfo
    let mut user_info = read_user_info(veilid, dht_key.clone()).await?;

    // if the above throws an error, exit this function with an error.

    // Update timestamp
    user_info.last_online = get_current_timestamp();

    // Write back
    write_user_info(veilid, dht_key, user_kp, &user_info).await?;

    Ok(())
}

// =======================================================================
// Main Functions
// =======================================================================

// ----------------------------------------------------------------
// Full create and Setup
// ----------------------------------------------------------------

pub async fn create_full_user_dht(
    veilid: &VeilidAPI,
) -> Result<CreatedDHTInfo, Box<dyn std::error::Error + Send + Sync>> {

    // --------------------------------------------------
    // 1. Create DHT with full 256 subkeys
    // --------------------------------------------------
    let dht_info = create_DHT(veilid, 256).await?;

    let record_key = dht_info.record_key.clone();

    // Open it so we can write
    open_user_dht(veilid, record_key.clone()).await?;

    //blank out all values
    initialize_dht_with_zero(veilid, &dht_info);

    // --------------------------------------------------
    // 2. Initialize Subkey 0 (UserInfo)
    // --------------------------------------------------
    let user_info = UserInfo {
        user_status: true,
        version: VERSION_ID,
        last_online: get_current_timestamp(),
    };

    let user_info_bytes = bincode::serialize(&user_info)
        .map_err(|_| "Failed to serialize UserInfo")?;

    write_to_dht(
        veilid,
        record_key.clone(),
        dht_info.keypairs_by_subkey[STATUS_LOCATION as usize].clone(),
        STATUS_LOCATION,
        user_info_bytes,
    ).await?;

    // --------------------------------------------------
    // 3. Initialize Subkey 1 (RouteBlobRecord)
    // --------------------------------------------------
    let route_blob = RouteBlobRecord {
        blob: Vec::new(), // empty = offline
        timestamp: get_current_timestamp(),
    };

    let blob_bytes = bincode::serialize(&route_blob)
        .map_err(|_| "Failed to serialize RouteBlobRecord")?;

    write_to_dht(
        veilid,
        record_key.clone(),
        dht_info.keypairs_by_subkey[BLOB_LOCATION as usize].clone(),
        BLOB_LOCATION,
        blob_bytes,
    ).await?;


    // 4. (Optional) fill in any subkeys that I may add later
    //
    // Example placeholders:

    // Subkey 2: encryption info (empty)
    // Subkey 3: chatroom list pointer
    // Subkey 5-9: profile
    // (skip for now - leaving empty is valid)

    // --------------------------------------------------
    // Done
    // --------------------------------------------------
    Ok(dht_info)
}

// ----------------------------------------------------------------
// Read the most up-to date blob
// ----------------------------------------------------------------

pub async fn fetch_route_blob(
    veilid: &VeilidAPI,
    dht_address: &str,
) -> Result<RouteBlobRecord, Box<dyn std::error::Error + Send + Sync>> {

    let target: RecordKey = dht_address.parse()?;

    // open the DHT so we can read it.
    open_user_dht(veilid, target.clone()).await?;

    // --------------------------------------------------
    // 1. Read & validate UserInfo (STATUS_LOCATION)
    // --------------------------------------------------

    let user_info = read_user_info(veilid, target.clone()).await?;

    // version handling
    if user_info.version != VERSION_ID {

        // --------------------------------------------------
        // ?? FUTURE: handle older versions here
        // --------------------------------------------------
        /*
        match user_info.version {
            0 => return fetch_route_blob_v0(...).await,
            1 => { ... }
            _ => {}
        }
        */

        return Err(format!(
            "Unsupported UserInfo version: {}",
            user_info.version
        ).into());
    }


    // --------------------------------------------------
    // 2. Read RouteBlobRecord
    // --------------------------------------------------

    let blob_bytes = match read_dht_value(veilid, target.clone(), BLOB_LOCATION).await? {
        Some(b) => b,
        None => return Err("Route blob missing (BLOB_LOCATION empty)".into()),
    };

    let record: RouteBlobRecord = match bincode::deserialize(&blob_bytes) {
        Ok(v) => v,
        Err(_) => {
            return Err("Failed to deserialize RouteBlobRecord (corrupt, wrong format, or encrypted)".into())
        }
    };

    // --------------------------------------------------
    // 3. Validate route blob
    // --------------------------------------------------

    if record.blob.is_empty() {
        return Err("Route blob is empty (user offline or shutdown)".into());
    }

    // optional: freshness check
//    let now = get_current_timestamp();
//    if now.saturating_sub(record.timestamp) > 120 {
//        println!("[warn] Route blob may be stale");
//    }

    Ok(record)
}



// ----------------------------------------------------------------
// Update the Users Status
// ----------------------------------------------------------------

pub async fn write_user_info(
    veilid: &VeilidAPI,
    dht_key: RecordKey,
    user_kp: KeyPair,
    user_info: &UserInfo,
) -> Result<(), Box<dyn Error + Send + Sync>> {

    // --------------------------------------------------
    // Serialize UserInfo
    // --------------------------------------------------
    let bytes = bincode::serialize(user_info)
        .map_err(|_| "Failed to serialize UserInfo")?;

    // --------------------------------------------------
    // Write to DHT (STATUS_LOCATION)
    // --------------------------------------------------
    write_to_dht(
        veilid,
        dht_key,
        user_kp,
        STATUS_LOCATION,
        bytes,
    ).await?;

    Ok(())
}

// ----------------------------------------------------------------
// Reads the Users status
// ----------------------------------------------------------------

pub async fn read_user_info(
    veilid: &VeilidAPI,
    dht_key: RecordKey,
) -> Result<UserInfo, Box<dyn Error + Send + Sync>> {

    // --------------------------------------------------
    // 1. Read raw bytes
    // --------------------------------------------------

    let bytes = match read_dht_value(veilid, dht_key.clone(), STATUS_LOCATION).await? {
        Some(b) => b,
        None => return Err("Missing UserInfo (STATUS_LOCATION empty)".into()),
    };

    // --------------------------------------------------
    // 2. Deserialize
    // --------------------------------------------------

    let user_info: UserInfo = match bincode::deserialize(&bytes) {
        Ok(v) => v,
        Err(_) => {
            return Err("Failed to deserialize UserInfo (corrupt or incompatible)".into())
        }
    };

    // --------------------------------------------------
    // 3. Validate status
    // --------------------------------------------------

    if !user_info.user_status {
        return Err("User account is disabled".into());
    }



    Ok(user_info)
}


