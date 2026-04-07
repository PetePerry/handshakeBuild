use std::time::{SystemTime, UNIX_EPOCH};
use serde::{Serialize, Deserialize};


pub static VERSION_ID: u8 = 1;		// Current Software version

// DHT Setup:
pub static STATUS_LOCATION: u32 = 0;
pub static BLOB_LOCATION: u32 = 1;

// ================================================================
// structs used in multiple places:
// ================================================================


//RouteBlobRecord <- located in privateroute, struct for private route blob & time stamp.
#[derive(Serialize, Deserialize)]
pub struct RouteBlobRecord {
    pub blob: Vec<u8>,
    pub timestamp: u64,
}

pub fn get_current_timestamp() -> u64 { 
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
}