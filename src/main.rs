

mod updatecallback;
mod veilidfns;
mod basicdht;
mod specialdht;
mod helpers;
mod privateroute;

use veilidfns::*;
use specialdht::*;
use updatecallback::*;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    println!("Starting Veilid Multi-Node Example");

    // Create nodes
    let mut nodes = create_nodes(1).await?;

    // Start all listeners for all nodes
    let listener_handles = start_all_listeners(&mut nodes);

    // Attach all nodes
    attach_all(&mut nodes).await?;

    // Stupid rust being rust, gotta throw this into its own variable, couse.. rust.
    let veilid = nodes[0].veilid.clone();

    // Create User's DHT

    let DHTInfo = create_full_user_dht(&veilid).await?;

    let our_dht_str = DHTInfo.record_key.to_string();

    println!("[*] Your DHT: {}\n", our_dht_str);


    let Some(rx) = nodes[0].route_rx.take()
    else { 
        println!("run_route_listener failed or something");
        return Ok(());
    };

    // start up the route listner/updater
    tokio::spawn(async move {
        run_route_listener(veilid, rx, DHTInfo).await;
    });


    println!("\n? All nodes are ready and listening\n");

    // Keep the program running
    // In a real application, you'd do your work here
    tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;

    // Shutdown
    println!("\nShutting down all nodes...");
    shutdown_all(nodes).await;

    // Wait for listeners to finish
    for handle in listener_handles {
        let _ = handle.await;
    }

    println!("All done!");
    Ok(())
}