//in handshake:
//get the blob we're sending to from DHT
//check the challange before setting the handshake to accepted!

use serde::{Deserialize, Serialize};
use veilid_core::*;
use rand::Rng;
use rand::RngExt;
use rand_core::OsRng;
use std::time::{SystemTime, UNIX_EPOCH};
use std::error::Error;
use base64::{engine::general_purpose, Engine as _};
use std::collections::HashMap;
use sha2::{Sha256, Digest};
use x25519_dalek::{EphemeralSecret, PublicKey};


use crate::veilidfns::*;
use crate::specialdht::*;
use crate::privateroute::*;
use crate::helpers::*;
use crate::updatecallback::*;

pub static VERSION_ID: u8 = 1;

// ============================================================================
// STATE STRUCTS
// ============================================================================


pub struct HandshakeState {
    pub peer_dht: String,
    pub peer_public_key: Option<PublicKey>,

    pub our_private_key: Option<EphemeralSecret>,
    pub our_public_key: PublicKey,

    pub route: Option<Vec<u8>>,

    pub status: HandshakeStatus,

    pub started_at: u64,
    pub last_update: u64,

    pub token: String,

    pub our_challenge: Option<Vec<u8>>,
    pub their_challenge: Option<Vec<u8>>,

    pub session_key: Option<[u8; 32]>,
}

#[derive(Clone, PartialEq)]
pub enum HandshakeStatus {
    None,
    InitSent,
    ChallengeReceived,
    Established,
}

#[derive(Serialize, Deserialize)]
pub struct HandshakeMessage {
    pub version: u8,
    pub message_type: u8,

    pub sender_dht: String,
    pub sender_pubkey: Vec<u8>,

    pub messages: Option<Vec<String>>,
    pub token: String,

    pub challenge: Option<Vec<u8>>,
    pub signature: Option<Vec<u8>>,

    pub timestamp: u64,
}

pub struct HandshakeManager {
    pub sessions: HashMap<String, HandshakeState>,
}

// ============================================================================
// HELPERS
// ============================================================================

fn get_current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn generate_random_signature(length: usize) -> String {
    const CHARSET: &[u8] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    let mut rng = rand::rng();

    (0..length)
        .map(|_| {
            let idx = rng.random_range(0..CHARSET.len());
            CHARSET[idx] as char
        })
        .collect()
}

fn create_response(
    shared_secret: &[u8],
    initiator_dht: &str,
    responder_dht: &str,
    challenge: &[u8],
) -> Vec<u8> {
    let mut hasher = Sha256::new();

    hasher.update(shared_secret);
    hasher.update(initiator_dht.as_bytes());
    hasher.update(responder_dht.as_bytes());
    hasher.update(challenge);

    hasher.finalize().to_vec()
}




// ============================================================================
// INITIATE HANDSHAKE
// ============================================================================

pub async fn initiate_handshake(
    veilid: &VeilidAPI,
    manager: &mut HandshakeManager,
    our_dht: String,
    target_dht: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    println!("initiate_handshake");
    let blob = fetch_route_blob(veilid, &target_dht).await?;

    let token = generate_random_signature(12);

    let our_private = EphemeralSecret::random_from_rng(OsRng);
    let our_public = PublicKey::from(&our_private);

    let mut challenge = [0u8; 32];
    rand::rng().fill_bytes(&mut challenge);

    let now = get_current_timestamp();

    let message = HandshakeMessage {
        version: VERSION_ID,
        message_type: 1,
        sender_dht: our_dht.clone(),
        sender_pubkey: our_public.as_bytes().to_vec(),
        messages: None,
        token: token.clone(),
        challenge: Some(challenge.to_vec()),
        signature: None,
        timestamp: now,
    };

    let state = HandshakeState {
        peer_dht: target_dht.clone(),
        peer_public_key: None,
        our_private_key: Some(our_private),
        our_public_key: our_public,
        route: Some(blob.blob.clone()),
        status: HandshakeStatus::InitSent,
        started_at: now,
        last_update: now,
        token: token.clone(),
        our_challenge: Some(challenge.to_vec()),
        their_challenge: None,
        session_key: None,
    };

    let msg_bytes = serde_json::to_vec(&message)?;

    send_private_route_message(veilid, &blob.blob, msg_bytes).await?;

    //manager.sessions.insert(target_dht.clone(), state.clone());
    manager.sessions.insert(target_dht.clone(), state);

    Ok(())
}

// ============================================================================
// MESSAGE PROCESSOR
// ============================================================================

impl HandshakeManager {

    pub fn new() -> Self {
        Self {
            sessions: HashMap::new(),
        }
    }

    pub async fn process_message(
        &mut self,
        veilid: &VeilidAPI,
        our_dht: String,
        msg: HandshakeMessage,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>  {
	println!("Process Message");

        let now = get_current_timestamp();

        // --------------------------------------------------------------------
        // Timestamp checks: discard if older than 10s or from the future
        // --------------------------------------------------------------------
        if msg.timestamp + 10 < now || msg.timestamp > now + 10 {
            return Ok(());
        }


        match msg.message_type {
            1 => self.handle_welcome(veilid, our_dht, msg).await?,
            2 => self.handle_welcome_reply(veilid, msg).await?,
            3 => self.handshake_final(msg)?,
            _ => {}
        }

        Ok(())
    }

    // ------------------------------------------------------------------------
    // HANDLE INIT
    // ------------------------------------------------------------------------

    async fn handle_welcome(
        &mut self,
        veilid: &VeilidAPI,
        our_dht: String,
        msg: HandshakeMessage,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>  {
        println!("Handle Welcome");
        // --------------------------------------------------------------------
        // Token must be 12 chars
        // --------------------------------------------------------------------
        if msg.token.len() != 12 {
            return Ok(()); // silently ignore invalid tokens
        }

        // --------------------------------------------------------------------
        // Check if we already have a state entry for this peer
        // --------------------------------------------------------------------
        if let Some(state) = self.sessions.get(&msg.sender_dht) {
            let elapsed = get_current_timestamp().saturating_sub(state.started_at);
            if state.status == HandshakeStatus::Established {
                return Ok(()); // fully established, ignore
            }
            if elapsed < 60 {
                return Ok(()); // still within 1 minute retry window, ignore
            }
        }

        // --------------------------------------------------------------------
        // BLOCKED CHECK (not implemented yet)
        // --------------------------------------------------------------------
        /*
        if blocked_list.contains(&msg.sender_dht) {
            return Ok(());
        }
        */

        // --------------------------------------------------------------------
        // Continue handshake logic
        // --------------------------------------------------------------------

        let their_pub = PublicKey::from(<[u8; 32]>::try_from(msg.sender_pubkey.as_slice())?);

	// generate our keys
        let our_private = EphemeralSecret::random_from_rng(OsRng);
        let our_public = PublicKey::from(&our_private);

        let shared = our_private.diffie_hellman(&their_pub);

        let their_challenge = msg.challenge.clone().ok_or("Missing challenge")?;

        // complete their challenge.
        let response = create_response(
            shared.as_bytes(),
            &our_dht,
            &msg.sender_dht,
            &their_challenge,
        );

        let new_token = format!("{}{}", msg.token, generate_random_signature(12));

        let reply = HandshakeMessage {
            version: VERSION_ID,
            message_type: 2,
            sender_dht: our_dht.into(),
            sender_pubkey: our_public.as_bytes().to_vec(),
            messages: None,
            token: new_token.clone(),
            challenge: Some(rand::random::<[u8; 32]>().to_vec()),
            signature: Some(response),
            timestamp: get_current_timestamp(),
        };

	// Get route blob from their DHT
	let their_route_blob = fetch_route_blob(veilid, &msg.sender_dht).await?;

	let blob_bytes = bincode::serialize(&their_route_blob)?;

// we need to get the route blob from the DHT
        send_private_route_message(veilid, &blob_bytes, serde_json::to_vec(&reply)?).await?;

        self.sessions.insert(msg.sender_dht.clone(), HandshakeState {
            peer_dht: msg.sender_dht,
            peer_public_key: Some(their_pub),
            our_private_key: None,
            our_public_key: our_public,
            route: Some(blob_bytes),
            status: HandshakeStatus::ChallengeReceived,
            started_at: get_current_timestamp(),
            last_update: get_current_timestamp(),
            token: new_token,
            our_challenge: reply.challenge.clone(),
            their_challenge: Some(their_challenge),
            session_key: Some(*shared.as_bytes()),
        });

        Ok(())
    }

    // ------------------------------------------------------------------------
    // HANDLE REPLY
    // ------------------------------------------------------------------------

    async fn handle_welcome_reply(
        &mut self,
        veilid: &VeilidAPI,
        msg: HandshakeMessage,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>  {
        // Token must be 24 chars
        if msg.token.len() != 24 {
            return Ok(());
        }

	// get the (hand)state without needing to feed it into the function, neet!
        let state = self.sessions
            .get_mut(&msg.sender_dht)
            .ok_or("No session")?;

        let their_pub = PublicKey::from(<[u8; 32]>::try_from(msg.sender_pubkey.as_slice())?);

        let private = state.our_private_key
            .take()
            .ok_or("Private key already used or missing")?;

        let shared = private.diffie_hellman(&their_pub);

        let expected = create_response(
            shared.as_bytes(),
            &msg.sender_dht,
            &state.peer_dht,
            state.our_challenge.as_ref().unwrap(),
        );

        if msg.signature.as_ref().unwrap() != &expected {
            return Err("Invalid challenge response".into());
        }

        let their_challenge = msg.challenge.clone().unwrap();

        let our_response = create_response(
            shared.as_bytes(),
            &state.peer_dht,
            &msg.sender_dht,
            &their_challenge,
        );

        let reply = HandshakeMessage {
            version: VERSION_ID,
            message_type: 3,
            sender_dht: state.peer_dht.clone(),
            sender_pubkey: state.our_public_key.as_bytes().to_vec(),
            messages: None,
            token: msg.token.clone(),
            challenge: None,
            signature: Some(our_response),
            timestamp: get_current_timestamp(),
        };

        send_private_route_message(
            veilid,
            state.route.as_ref().unwrap(),
            serde_json::to_vec(&reply)?,
        ).await?;

        state.session_key = Some(*shared.as_bytes());
        state.status = HandshakeStatus::Established;

        Ok(())
    }

    // ------------------------------------------------------------------------
    // FINAL STEP
    // ------------------------------------------------------------------------

    fn handshake_final(
        &mut self,
        msg: HandshakeMessage,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>  {

        let state = self.sessions
            .get_mut(&msg.sender_dht)
            .ok_or("No session")?;

        let shared = state.session_key.ok_or("Missing secret")?;

        let expected = create_response(
            &shared,
            &msg.sender_dht,
            &state.peer_dht,
            state.our_challenge.as_ref().unwrap(),
        );

        if msg.signature.as_ref().unwrap() != &expected {
            return Err("Final verification failed".into());
        }

        state.status = HandshakeStatus::Established;

        Ok(())
    }
}


// ============================================================================
// HANDSHAKE Message Handling
// ============================================================================





pub async fn run_handshake_manager(
    veilid: VeilidAPI,
    mut manager: HandshakeManager,
    our_dht: String,
    rx: flume::Receiver<AppEvent>,
) {
    loop {
        let event = match rx.recv_async().await {
            Ok(e) => e,
            Err(_) => break,
        };

        let mut batch: Vec<HandshakeMessage> = Vec::new();

        // First message
        if let AppEvent::AppMessage { data, .. } = event {
	    println!("Event");
            if let Ok(msg) = serde_json::from_slice::<HandshakeMessage>(&data) {
                batch.push(msg);
            }
        }

        // Drain queue
        while let Ok(event) = rx.try_recv() {
            if let AppEvent::AppMessage { data, .. } = event {
	    println!("Drain");
                if let Ok(msg) = serde_json::from_slice::<HandshakeMessage>(&data) {
                    batch.push(msg);
                }
            }
        }

        // Prioritize active sessions
        batch.sort_by_key(|msg| {
            if manager.sessions.contains_key(&msg.sender_dht) {
                0
            } else {
                1
            }
        });

        // Process
        for msg in batch {
            let _ = manager
                .process_message(&veilid, our_dht.clone(), msg)
                .await;
        }
    }
}


fn extract_sender_dht(raw_msg: &[u8]) -> Option<String> {
        println!("Process Message Should have started");
    serde_json::from_slice::<HandshakeMessage>(raw_msg)
        .ok()
        .map(|m| m.sender_dht)
}