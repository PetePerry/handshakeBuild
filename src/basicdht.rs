use veilid_core::*;

use crate::veilidfns::*;


pub struct CreatedDHTInfo {
    pub record_key: RecordKey,
    pub keypairs_by_subkey: Vec<KeyPair>, // index == subkey
}

impl CreatedDHTInfo {
    pub fn get_keypair(&self, subkey: u32) -> Option<&KeyPair> {
        self.keypairs_by_subkey.get(subkey as usize)
    }
}




////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//						DHT STUFF
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn create_DHT(
    veilid: &VeilidAPI,
    subkey_count: u16,
) -> Result<CreatedDHTInfo, Box<dyn std::error::Error + Send + Sync>> {
    let rc = veilid.routing_context()?;

    if subkey_count == 0 {
        return Err("subkey_count must be > 0".into());
    }

    let mut all_keypairs = Vec::new();
    let mut schema_members = Vec::new();

    // Generate keypairs + schema entries
    for _i in 0..subkey_count {
        let kp = Crypto::generate_keypair(CRYPTO_KIND_VLD0)?;
        let (pubk, _) = kp.clone().into_split();

        let member_id = veilid.generate_member_id(&pubk)?;
        let bare_id = member_id.into_value();

        schema_members.push(DHTSchemaSMPLMember {
            m_key: bare_id,
            m_cnt: 1,
        });

        all_keypairs.push(kp); // index == subkey
    }

    let schema = DHTSchema::smpl(0, schema_members)?;
    schema.validate()?;

    let record_desc = rc
        .create_dht_record(
            CRYPTO_KIND_VLD0,
            schema,
            Some(all_keypairs[0].clone()), // subkey 0 = owner
        )
        .await?;

    let record_key = record_desc.key();

    Ok(CreatedDHTInfo {
        record_key,
        keypairs_by_subkey: all_keypairs,
    })
}


// ------------------------------------------------------------
// OPEN DHT you can't read/write it if you don't open it first (Might get this to return a key pair if I need to)
// ------------------------------------------------------------

pub async fn open_user_dht(
    veilid: &VeilidAPI,
    record_key: RecordKey,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {

        let kp = Crypto::generate_keypair(CRYPTO_KIND_VLD0)?;


    let rc = veilid.routing_context()?;

    rc.open_dht_record(
        record_key,
        Some(kp),
    )
    .await?;

    Ok(())
}

// ------------------------------------------------------------
// WRITE TO DHT: What it says on the tin, write a given line to a given subkey (remember to open the DHT first though)
// ------------------------------------------------------------

pub async fn write_to_dht(
    veilid: &VeilidAPI,
    record_key: RecordKey,
    user_kp: KeyPair,
    subkey_position: u32,
    message: Vec<u8>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let rc = veilid.routing_context()?;

    let user_opts = SetDHTValueOptions {
        writer: Some(user_kp.clone()),
        allow_offline: None,
    };

    let result = rc.set_dht_value(
        record_key.clone(),
        subkey_position,
        message,
        Some(user_opts),
    )
    .await?;

    match result {
        None => println!("[dht] Successfully wrote data"),
        Some(_existing) => { // Just some light error handling
            println!("[dht] Write skipped: existing value has newer sequence");
        }
    }


    Ok(())
}



pub async fn read_dht_value(
    veilid: &VeilidAPI,
    record_key: RecordKey,
    subkey: u32,
) -> Result<Option<Vec<u8>>, Box<dyn std::error::Error + Send + Sync>> {
    let rc = veilid.routing_context()?;

    let result = rc
        .get_dht_value(record_key, subkey, true)
        .await?;

    let output = match result {
        Some(value) => {
            let bytes = value.data();
            Some(bytes.to_vec()) // ?? this is the key fix
        }
        None => None,
    };

    Ok(output)
}

// clear the DHT, making all values available quickly.
pub async fn initialize_dht_with_zero(
    veilid: &VeilidAPI,
    dht_info: &CreatedDHTInfo,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let default_value: &[u8] = b"0";

    // Loop through each subkey
    for (subkey_index, kp) in dht_info.keypairs_by_subkey.iter().enumerate() {
        let subkey = subkey_index as u32;

        // Write default value
        write_to_dht(
            veilid,
            dht_info.record_key.clone(),
            kp.clone(),
            subkey,
            default_value.to_vec(),
        )
        .await?;
    }

    Ok(())
}