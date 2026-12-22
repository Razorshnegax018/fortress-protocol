use std::{thread::JoinHandle, time::Duration};
use crossbeam::{channel::{unbounded}, select};
use gdt_cpus::ThreadPriority::Highest;
use crate::utils::utils::io_err;

mod infra_main;
mod infra_peer;
mod bootnode;
mod utils;


fn create_bootnode() -> tokio::io::Result<()> {
    std::thread::sleep(Duration::from_secs(1));

    let bootnode_runtime = tokio::runtime::Builder
        ::new_current_thread().enable_all().build()?;

    let bootnode_set = tokio::task::LocalSet::new();

    bootnode_set.block_on(&bootnode_runtime, bootnode::start_bootnode());

    Ok(())
}


fn create_leader_node() -> tokio::io::Result<()> {
    // make the multi-threaded reader runtime
    let network_runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("leader-runtime").enable_all().worker_threads(3)
        .on_thread_start(move || {

            let applied = io_err(gdt_cpus::set_thread_priority(Highest)).unwrap();
            if applied.effective() != Highest { eprintln!("Failed to place thread on perf cluster"); }
        })
        .build()?;

    // start the main server on the multithreaded runtime
    network_runtime.block_on(async move {
        let _ = infra_main::start_server().await;
    });

    Ok(())
}

fn create_peer_node(port: &str) -> tokio::io::Result<()> {
    println!("Peernode runtime started");

    // make the multi-threaded reader runtime
    let network_runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("peer-runtime").worker_threads(3).enable_all()
        .on_thread_start(move || {
        /* unsafe {

            libc::pthread_set_qos_class_self_np(
                libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE, 0);
            } */
        })
        .build()?;

    // start the main server on the multithreaded runtime
    network_runtime.block_on(async move {
        let _ = infra_peer::discover_network(port).await;
    });
    Ok(())
}

//////////////////////////////////////////// TODO ////////////////////////////////////////////
/// 
/// 
/// SPLIT EACH OF THE THREE NODES INTO THEIR OWN FILES
/// THE AMOUNT OF SLEEPS IN THIS CODE IS RIDICULOUS 
fn main() -> tokio::io::Result<()> {
    let (lead_tx, lead_rx) = unbounded::<&'static str>();
    let (boot_tx, boot_rx) = unbounded::<&'static str>();
    let (peer_tx, peer_rx) = unbounded::<&'static str>();

    // Start the isolated leader node thread (which manages its own I/O pool)
    let _leader_thread: JoinHandle<tokio::io::Result<()>> = std::thread::spawn(move || { 
        let _ = create_leader_node(); lead_tx.send("fin").unwrap();

        Ok(()) }); // println!("Leader node thread created");

    // Start the isolated bootnode thread
    let _bootnode_thread: JoinHandle<tokio::io::Result<()>> = std::thread::spawn(move || { 
        let _ = create_bootnode(); boot_tx.send("fin").unwrap();

        Ok(()) }); // println!("Bootnode runtime started");

    // create the peernode main multithreaded runtime
    let _peernode_thread: JoinHandle<tokio::io::Result<()>> = std::thread::spawn(move || {

        std::thread::sleep(Duration::from_millis(500));
        
        let _ = create_peer_node("127.0.0.1:6376"); peer_tx.send("fin").unwrap();

        Ok(()) }); 
    
    let _another_peer_thread: JoinHandle<tokio::io::Result<()>> = std::thread::spawn(move || {

        std::thread::sleep(Duration::from_millis(1000));
        
        let _ = create_peer_node("127.0.0.1:3824"); Ok(())
    });

    let _third_peer: JoinHandle<tokio::io::Result<()>> = std::thread::spawn(move || {

        std::thread::sleep(Duration::from_millis(1500));

        let _ = create_peer_node("127.0.0.1:2749"); Ok(())
    });

    // Wait for the threads to prevent main from exiting immediately
    select! {
        recv(lead_rx) -> _ => println!("leader closed"),
        recv(boot_rx) -> _ => println!("bootnode closed"),
        recv(peer_rx) -> _ => println!("peernode closed")
    }

    Ok(())
}


