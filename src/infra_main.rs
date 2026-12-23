use std::time::Instant;
use std::{collections::HashMap, io::self, thread::JoinHandle, time::Duration};
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use arrayvec::ArrayVec;
use bytes::{Buf, Bytes, BytesMut};
use ed25519_dalek::{Signature, SigningKey, Verifier, VerifyingKey};
use sha2::{Sha256, Digest};
use rand::rngs::OsRng;

use futures::{SinkExt, StreamExt};
use heapless::index_map::FnvIndexMap;
use heapless::index_set::FnvIndexSet;
use tokio::{net::{TcpListener, tcp::{OwnedReadHalf, OwnedWriteHalf}, }, runtime::Handle, sync::mpsc};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use crate::{
    infra_peer::ConnectionPacket, utils::utils::*,
};


type SocketFramed = Framed<OwnedWriteHalf, LengthDelimitedCodec>;
type ReadFramed = Framed<OwnedReadHalf, LengthDelimitedCodec>;

type PeerRegistry = [Option<SocketFramed>; 16];

static ADDRESS: &str = "127.0.0.1:8070";
static BOOTNODE_ADDRESS: &str = "127.0.0.1:1100";

/** Standard transaction struct that peers append to the block log */
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Transaction {
    pub seq_counter: u32, pub view_number: u32, pub client_key: Bytes,
    pub key: Bytes, pub value: Bytes, pub unsigned_msg: Bytes, pub signed_msg: Bytes
}

// Struct that combines voting stage, sequence and view numbers, and tx digest (key + value hashed) to be signed and verified during voting
#[derive(Serialize, Deserialize)]
pub struct Vote<'a> {
    #[serde(borrow, with = "serde_bytes")] pub stage: &'a [u8],
    pub digest: [u8; 32], pub sequence_counter: u32, pub view_number: u32
}

/** Struct that packages required tools for consensus
 (view number, sequence counter, registry) into single struct */
pub struct ConsensusToolsStruct {
    pub sequence_counter: u32, pub view_number: u32, pub registry: PeerRegistry,
    pub address_list: [SocketAddr; 16], pub len: usize, pub ids: [u8; 16], pub next_id: u8,
    pub active_ids: ArrayVec<u8, 16>, pub active_indexes: ArrayVec<usize, 16>, pub pubkeys: ArrayVec<[u8; 32], 16>,
}

// @impl methods to handle adding, deleting, and looking up sockets
impl ConsensusToolsStruct {

    // use simd to check the entire array at once for the target id
    #[inline(always)]
    pub fn find_index(&self, target_id: u8) -> Option<usize> {
        #[cfg(target_arch = "aarch64")]
        unsafe {
            use std::arch::aarch64::*;
            use std::mem::transmute;

            // 1) load self.ids array into 128-bit vector register, get back a reg ptr
            let ids_reg = vld1q_u8(self.ids.as_ptr());

            // 2) duplicate the target id 16 times and load the array into another 128-bit reg
            let target_id_reg = vdupq_n_u8(target_id);

            // 3) compare the two registers - 0xFF byte on match, 0x00 byte on mismatch
            let cmp = vceqq_u8(ids_reg, target_id_reg);

            // 4) transmute result so we can work with it as an integer
            let mask: u128 = transmute(cmp);

            // if the entire thing is zero there's no match
            if mask != 0 {
                // trailing_zeros() counts the number of bits until the matching byte
                // dividing by 8 gives us the byte index of the matching byte
                Some((mask.trailing_zeros() / 8) as usize)
            } else { None }
        }

        #[cfg(not(target_arch = "aarch64"))]
        { self.ids.iter().position(|&id| id == target_id) }
    }


    /// adds a new socket to the registry
    pub fn insert_socket(&mut self, socket: SocketFramed, addr: SocketAddr, pubkey: [u8; 32], id: u8) -> Result<u8, SocketFramed> {
        // if registry set is full, error out
        if self.len >= 16 { return Err(socket); }

        // Find first empty index
        let idx = self.registry.iter().position(|s| s.is_none()).unwrap();

        // the ids array tells us what index in the registry array a specific socket is
        // so we assign the value of the id array at that index to be the new id
        self.ids[idx] = id;

        // assign the socket to said index, tying the socket, the id, and the index together
        self.registry[idx] = Some(socket);

        // add the id, index, and pubkey to their respective lists
        self.active_ids.push(id);
        self.active_indexes.push(idx);
        self.pubkeys.push(pubkey);

        // increment the registry length and next-id parameter
        self.next_id += 1; self.len += 1;

        // insert the socket
        self.address_list[idx] = addr; Ok(id)
    }

    /// function to remove a socket from the registry
    pub fn remove(&mut self, target_id: u8) -> Option<(SocketFramed, u8)> {
        // find the socket registry array index
        let index = self.find_index(target_id)?;

        // find the active id array index
        let Some(id_idx) = self.active_indexes.iter().position(|&id| id == target_id as usize)
            else { eprintln!("Target ID to remove does not exist in list"); return None };

        // remove the socket's id and index from each active array
        self.active_ids.remove(id_idx);
        self.active_indexes.remove(id_idx);

        // remove the socket from the registry and replace it with none
        let socket = self.registry[index].take()?;

        // reset the id decrement the registry length
        self.ids[index] = u8::MAX; self.len -= 1;

        self.address_list[index] = DEFAULT_ADDR;

        Some((socket, target_id))
    }

    // O(1) (due to vectorization) look-up to any given socket via its id
    pub fn get_socket_by_id(&mut self, id: u8) -> Option<&mut SocketFramed> {
        let index = self.find_index(id)?;
        self.registry[index].as_mut()
    }
}

pub type ConsensusTools = ConsensusToolsStruct;

/// @enum The main enum by which all methods - channel and peer through sockets - communicate with any consensus engine actor
/// * @branch ConsensusRequest: requesting the actor to start consensus
///     * @field transaction: The transaction to be commited to the blockchain
/// ---
/// * @branch PeerConsensusRequest: the same thing as consensus request, just for peer,
/// so that sending a request over the channel doesn't trigger double consensus
///     * @field transaction: The transaction to be commited to the blockchain
/// ---
/// * @branch PeerVote: a vote (cert) from a peer to be sent over the network to a reader task
///     * @field vote type: the stage the peer is voting for (prepare, commit cert)
///     * @field signed_msg: the vote struct signed with the peer's private key
///     * @field unsigned_msg: the vote struct serialized into bytes
///     * @field counters: for sequence counter and view number
#[derive(Serialize, Deserialize, Debug)]
pub enum ActorRequest {
    ConsensusRequest { transaction: Transaction },
    PeerConsensusRequest { transaction: Transaction },
    PeerVote { vote_type: Bytes, unsigned_msg: Bytes, signed_msg: Bytes,
        pubkey: [u8; 32], counters: [u32; 2] }
}

pub struct RegistrationRequest { pub socket: OwnedWriteHalf, pub addr: SocketAddr, pub pubkey: [u8; 32], pub node_id: u8 }

/// Structure that the leader node uses to communicate with the bootnode
#[derive(Serialize, Deserialize)]
pub struct RegistryUpdate<'a> { pub addrs: [SocketAddr; 16], pub ids: &'a [u8], pub pubkeys: ArrayVec<[u8; 32], 16> }

pub static DEFAULT_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);

/// @function starts the leader node server. function that handles requests from peer nodes
/// the consensus actor and the network state actor are both started in this fn as long-running tasks
/// * @param network_runtime - the tokio runtime handle for a reader task. can and is cloned per reader
pub async fn start_server() -> io::Result<()> {
    let address_list: [SocketAddr; 16] = [DEFAULT_ADDR; 16]; let ids: [u8; 16] = [u8::MAX; 16];

    let active_ids: ArrayVec<u8, 16> = ArrayVec::new();
    let active_indexes: ArrayVec<usize, 16> = ArrayVec::new();
    let pubkeys: ArrayVec<[u8; 32], 16> = ArrayVec::new();

    let listener = TcpListener::bind(ADDRESS).await?;
    let tools = ConsensusToolsStruct { sequence_counter: 0, view_number: 0,
        registry: [const { None }; 16], address_list, ids,
        active_ids, active_indexes, len: 0, next_id: 0, pubkeys };

    println!("Server started at {}", ADDRESS);

    // create the manager sender and receiver queue ends
    let (transaction_sender, mut transaction_receiver) = mpsc::channel::<Transaction>(32);

    // primary method of communicating with the consensus actor
    // @returns peer_tx: used by the reader_task so peers can communicate with actor task
    let (peer_tx, peer_receiver) = mpsc::channel::<ActorRequest>(256);

    // way of sending votes between threads
    let (vote_tx, vote_rx) = mpsc::channel::<ActorRequest>(32);

    // channel sender and receiver to add a new peer to the registry
    let (registration_tx, registration_rx) =
        mpsc::channel::<RegistrationRequest>(32);

    // Start the manager task that controls state and the transaction log
    let _transaction_manager = tokio::task::spawn(async move {
        let mut blockchain_state: HashMap<Bytes, Bytes> = HashMap::new();
        let mut transaction_log: Vec<Transaction> = Vec::with_capacity(1024);

        while let Some(transaction) = transaction_receiver.recv().await {
            blockchain_state.insert(transaction.key.clone(), transaction.value.clone());
            transaction_log.push(transaction);
        }
    });

    let commit_sender = transaction_sender.clone();

    // get a handle to the current runtime so there aren't two reactors competing for I/O control
    let handle = Handle::current();

    // Start the consensus actor thread
    let _consensus_task: JoinHandle<io::Result<()>> = std::thread::spawn(move || {
        // start the task on the thread
        handle.block_on( async move {
            let local = tokio::task::LocalSet::new();

            // run the actor on the local set and then start/await on it
            local.spawn_local(leader_consensus_actor(commit_sender, tools,
                peer_receiver, registration_rx, vote_rx)); local.await;

        }); Ok(())
    });


    // create a reusable timout timer
    let sleep = tokio::time::sleep(Duration::from_millis(500));

    tokio::pin!(sleep);

    // create a buffer to store the result from the select
    let mut network_buffer: Option<Result<BytesMut, io::Error>>;

    while let Ok((socket, _)) = listener.accept().await {
        let (read_socket, write_socket) = socket.into_split();

        // prepare the reader socket for reading
        let mut read_framed = make_framed(read_socket, 512);

        // start the timer
        reset_timer(&mut sleep, 750);

        // select between the connected client responding and a timeout
        tokio::select! { value = read_framed.next() => { network_buffer = value }
            _ = &mut sleep => { eprintln!("from leader - client didn't respond in time, dropping"); continue; } }

        // on connection, the very first thing the peer should do is send the leader its pubkey
        if let Some(Ok(packet)) = network_buffer {
            // error handling is inside the function. Skip this connection if the peer sends a bad packet
            let Ok(pubkey_packet) = deserialize_packet::<ConnectionPacket>(&packet)
                else { eprintln!("peer sent a bad packet, dropping connection"); continue; };

            // if client sends a packet that isn't listed with 'peer-pubkey', bad packet
            if pubkey_packet.node_type != Bytes::from_static(b"peer-pubkey")
                { eprintln!("peer didn't send their pubkey, dropping connection"); continue; }

            // pass the read half and the request sender to a new reader task
            let _peer_tx = peer_tx.clone();
            let _vote_tx = vote_tx.clone();

            // get the peers' pubkey as a fixed size array
            let Some(stack_pubkey) = pubkey_packet.payload[0..32].as_array::<32>()
                else { eprintln!("failed to get peer's pubkey as fixed array"); continue };

            // spawn the reader task for the peer
            tokio::task::spawn(reader_task(read_framed, _peer_tx, _vote_tx, *stack_pubkey));

            // send a registration request to the consensus engine receiver to register the write half
            let addr: SocketAddr = io_err(std::str::from_utf8(&pubkey_packet.address).unwrap().parse())?;
            let request = RegistrationRequest { socket: write_socket, addr, pubkey: *stack_pubkey, node_id: pubkey_packet.node_id };

            io_err(registration_tx.send(request).await)?;
        }
    }

    Ok(())
}

/// @function consensus actor: actor handler for the consensus engine
///  * @param commit_sender: Sender end of channel engine uses
///    to send completed transactions back to state manager
///  * @param tools: critical tools (seq_counter, view_number, peer_socket_registry)
///    required for consensus
///  * @param peer_receiver: entryway for peer sockets to communicate with consensus
pub async fn leader_consensus_actor(
    mut commit_sender: mpsc::Sender<Transaction>, mut tools: ConsensusTools,
    mut engine_rx: mpsc::Receiver<ActorRequest>,
    mut registration_rx: mpsc::Receiver<RegistrationRequest>,
    mut vote_receiver: mpsc::Receiver<ActorRequest>) {

    // you gotta split the nodes into files/cmdline args
    let Ok(bootnode_socket) = connect_with_retry(BOOTNODE_ADDRESS, 5).await
        else { panic!("Cannot connect to bootnode"); };

    let socket_codec = LengthDelimitedCodec::builder()
        .length_field_length(2).little_endian().new_codec();

    let mut bootnode_framed = Framed::new(bootnode_socket, socket_codec.clone());
    let mut serialize_pool = BytesMut::with_capacity(1024);

    // generate the leader's pubkey and signing key
    let mut csprng = OsRng;
    let mut keypair: SigningKey = SigningKey::generate(&mut csprng);

    let pubkey = keypair.verifying_key().to_bytes();

    // send the bootnode the leader ack handshake packet (with null ID to be ignored, the bootnode will send the proper one)
    if let Err(_) = send_connection_packet("leader", ADDRESS, Some(&pubkey),
         0, &mut bootnode_framed, &mut serialize_pool).await
            { eprintln!("Could not register leader address with bootnode") }

    if let Some(Ok(mut value)) = bootnode_framed.next().await {
        // we want to make sure that our ID timeline is in sync with the bootnode
        tools.next_id = value.get_u8();
    }

    let mut time_points: ArrayVec<u128, 256> = ArrayVec::new();

    // execute consensus

    let start = Instant::now();

    let default = Transaction {
        seq_counter: 0,
        view_number: 0,
        client_key: Default::default(),
        key: Default::default(),
        value: Default::default(),
        unsigned_msg: Default::default(),
        signed_msg: Default::default(),
    };

    match consensus_engine(&mut tools, &mut vote_receiver,
        &mut commit_sender, &mut registration_rx, &mut engine_rx, &mut bootnode_framed, &mut keypair).await {
        Ok(_) => { time_points.push(start.elapsed().as_micros()) },
        Err(e) => { eprintln!("Consensus from leader failed with error: {}", e); }
    }

    if time_points.len() % 16 == 0 {
        println!("current running average: {}", time_points.iter().sum::<u128>() / time_points.len() as u128 );
    }

    loop { tokio::select! {
        biased;

        // wait for transaction request
        Some(request) = engine_rx.recv() => {
            match request {
                // client/peer node request to commit a transaction
                ActorRequest::ConsensusRequest { transaction } => {

                },
                _ => eprintln!("Invalid message from peer - leader, of type {:?}", request)
            }
        }

        Some(request) = registration_rx.recv() => { /* */}
    } }
}

/// @function passed to the multithreaded runtime.
/// Spanwed as a task-per-connection architecture to route each connection's
/// network request to the consensus actor
/// * @param read_socket: the read half of the connection's socket,
/// to receive that connection's requests
/// * @param peer_tx: sender channel to send transaction requests to the consensus actor
pub async fn reader_task(mut read_framed: ReadFramed, engine_tx: mpsc::Sender<ActorRequest>,
    vote_tx: mpsc::Sender<ActorRequest>, pubkey: [u8; 32]) -> io::Result<()> {
    // wait for messages from peer
    // framed next for the socket codec - framing entire messages
    while let Some(Ok(read_buffer)) = read_framed.next().await {

        // Step 1 - deserialize client request (change for proper error handling)
        match deserialize_packet::<ActorRequest>(&read_buffer) {

            // Step 2 - send either transaction payload or vote to the consensus actor
            // (all receivers expect payload type ActorRequest
            // so just pass along the deserialized request)
            Ok(mut request) => { match &mut request {

                // If it's a vote or cert from a peer, verify it before sending to quorum counter
                ActorRequest::PeerVote { unsigned_msg, signed_msg,
                    vote_type: _, pubkey: req_pubkey, counters: _,  } => {
                    // Step 1 - create the verifying key from the pubkey bytes
                    let key_bytes: [u8; 32] = io_err(pubkey[..].try_into())?;
                    let verifying_key = io_err(VerifyingKey::from_bytes(&key_bytes))?;

                    // Step 2 - Create the "signature" (signed msg) from bytes
                    let signed_bytes: [u8; 64] = io_err(signed_msg[..].try_into())?;
                    let signature = Signature::from_bytes(&signed_bytes);

                    // Step 2.5 - make sure the pubkey in the vote matches the local connection one
                    *req_pubkey = pubkey;

                    // Step 3 - Verify client message/vote and send to engine if valid
                    match verifying_key.verify(&unsigned_msg[..], &signature) {
                        Ok(_) => { io_err(vote_tx.send(request).await)?; },
                        Err(_) => { eprintln!("failed cryptographic verification"); continue;  }
                    }
                },

                // but if it's a client adding a new transaction, send directly to engine
                ActorRequest::ConsensusRequest { transaction: _ } =>
                    { io_err(engine_tx.send(request).await)?; }

            _ => { eprintln!("Reader task got a bad enum variant") },
            } },
            Err(_) => { eprintln!("Deserialization failed");
                return Err(io::Error::new(io::ErrorKind::InvalidData, "failed")) }
        }
    }

    Ok(())
}

/// @function CPU bound consensus engine function to be ran per consensus
/// * @param transaction: Transaction to be committed to the network/chain
/// * @param tools: Tools (registry, sequence counter, view number) for consensus
/// * @param vote receiver: the receiving end of the channel all peers send their votes through
/// * @param commit sender: the sending end of the channel to send the final transaction back to the state manager
/// * @param leader socket (optional): An option representing the leader socket that only peers use
/// * @param signing key: the private key that the current node uses to sign their vote certs
pub async fn consensus_engine(
    tools: &mut ConsensusTools,
    vote_receiver: &mut mpsc::Receiver<ActorRequest>,
    commit_sender: &mut mpsc::Sender<Transaction>,
    registration_rx: &mut mpsc::Receiver<RegistrationRequest>,
    tx_receiver: &mut mpsc::Receiver<ActorRequest>,
    bootnode_framed: &mut Framed<TcpStream, LengthDelimitedCodec>,
    signing_key: &mut SigningKey) -> io::Result<()> {

    let mut serialization_pool = BytesMut::with_capacity(1024);

    // STEP 0 - calculate f (# of faulty nodes in pbft consensus equation)
    // if N = 3f + 1 holds true, where N = nodes, there can be at most (N - 1) / 3 faulty nodes
    // (no - 1 because tools.len does not include this node itself)
    let mut faulty = (( tools.len ) / 3).max(1) as u32;

    // if registry len < 3, we don't have enough nodes to do a real quorum calculation
    // so default to a quorum of 1 + peer registry length:
    // - one for the node calling the function + all other nodes in the registry
    let mut quorum = if tools.len < 3 { (tools.len + 1) as u32 } else { 2 * faulty + 1 };

    // timers in tokio are separate futures of their own when directly awaited on
    // so create a timer that gets recalculated instead of created and dropped over and over
    let sleep = tokio::time::sleep(Duration::from_millis(1500));

    tokio::pin!(sleep);

    // STEP 2: hash the key and value to validate the proposal, and
    // wait for a quorum (2f + 1) of PREPARE votes from other peers

    // given node verifying the transaction themselves
    // CRITICAL - The leader needs to verify the transaction *after* it sends the pre-prepare vote
    // so that it doesn't just "verify" and decide a tx isn't valid and not propagate it (byzantine leader)

    // create a (128 rounds * 16 peers * 2 stages) sized map for vote guarding
    // key: a concatenated byte slice of pubkey + vote stage (4 byte key) + round
    let mut dedup_guard: FnvIndexSet<[u8; 40], 2048> = FnvIndexSet::new();

    // create two stack based maps to keep the vote counts for each round
    let mut prepare_votes: FnvIndexMap<u32, (u8, bool), 128> = FnvIndexMap::new();
    let mut commit_votes: FnvIndexMap<u32, (u8, bool), 128> = FnvIndexMap::new();

    // I don't know any other solution to this - we're just going to store all transactions for this round on the stack
    // A point that might support this is transaction replay - how is a peer going to get caught back up
    let mut transaction_map: FnvIndexMap<u32, Transaction, 128> = FnvIndexMap::new();

    // sequence counter decoupled from consensus - 
    let mut round_counter: u8 = 0;

    // core event-driven consensus loop
    println!("now waiting in the core select loop");
    loop {
        tokio::select! {
            // branch one - receiving a vote
            Some(request) = vote_receiver.recv() => {
                match request {
                    ActorRequest::PeerVote { vote_type, pubkey, signed_msg, counters, unsigned_msg: _ } => {
                        // 1) prepare the stage code
                        let stage_code = if &vote_type[..] == b"PREPARE" { b"PREP" }
                        else if &vote_type[..] == b"COMMIT" { b"COMT" } else { return return_err("invalid vote type") };

                        // vote key size: 32 (pubkey) + 4 (stage code) + 4 (round)
                        let mut vote_key: [u8; 40] = [0u8; 40];
                        let mut key_cursor: &mut [u8] = &mut vote_key[..];

                        key_cursor.write_all(pubkey.as_ref())?;
                        key_cursor.write_all(stage_code.as_ref())?;
                        key_cursor.write_all(counters[0].to_le_bytes().as_ref())?;

                        // check the vote duplication guard for duplicated votes
                        if dedup_guard.contains(vote_key.as_ref()) { eprintln!("Duplication attempt detected from peer"); continue; }

                        // insert the duplication guard key into the map
                        // TODO - this keeps on triggering. I couldn't tell you why
                        dedup_guard.insert(vote_key).unwrap();

                        // 2) count that vote underneath its stage map
                        if stage_code == b"PREP" {
                            // check if this round has started/has any votes, and add it to the counter
                            let vote_count: u8; let vote_complete: bool;
                            if let Some((count, complete)) = prepare_votes.get(&counters[0]) {
                                // copy out the values so we can read them without a reference being alive
                                vote_count = *count; vote_complete = *complete;
                            } else {
                                // if this is for a round that is not in the map, start a new entry and count the vote
                                match prepare_votes.insert(counters[0], (1u8, false)) {
                                    Ok(_) => { continue; },
                                    Err(_) => { eprintln!("Vote Counter for prepare full"); return Ok(()) }
                                }
                            }

                            if vote_complete == false {
                                // remember - (vote_count, vote_complete) - so .0 is vote count. increment count
                                println!("counted prepare vote on quorum {}, now at {}", 
                                    quorum, prepare_votes.get_mut(&counters[0]).unwrap().0);

                                prepare_votes.get_mut(&counters[0]).unwrap().0 += 1;

                                // do vote_count + 1 because we are reading a stale votecount
                                if vote_count + 1 >= quorum as u8 {
                                    // get the transaction to send the vote - safely unwrap, because is confirmed
                                    // to be in the tx_map from the verify code
                                    let mut tx = transaction_map.get_mut(&counters[0]).unwrap();
                                    send_vote(&mut commit_votes, counters, "COMMIT", tools,
                                        signing_key, &mut serialization_pool, &mut sleep, &mut tx).await;
                                    prepare_votes.get_mut(&counters[0]).unwrap().1 = true;
                                    println!("prepare quorum reached, now into commit phase");
                                }
                            } else { println!("late vote received"); continue; };
                        } else if stage_code == b"COMT" {
                            // check if this round has started/has any votes, and add it to the counter
                            if let Some((vote_count, vote_complete)) = commit_votes.get_mut(&counters[0]) {
                                *vote_count += 1; if *vote_count > quorum as u8 {
                                    // if commit has quorum, consensus reached, transaction verified - commit!
                                    // if state transition fails (split brain) - fail fast and resync after restarting

                                    println!("commit quorum reached, vote count: {vote_count}");
                                    *vote_complete = true;

                                    // TODO - handle the result here. make it so that the vote get uncounted
                                    //  if the transaction isn't in the map
                                    if let Err(_) = commit_sender.send(transaction_map.get_mut(&counters[0]).unwrap().clone()).await {
                                        eprintln!("Could not commit state transition");
                                        panic!("Node crashed due to state transition failure");
                                    } round_counter += 1;

                                    println!("CONSENSUS FOR ROUND {round_counter} COMPLETE");
                                }
                            } else {
                                // if this is for a round that is not in the map, start a new entry
                                let Ok(_) = commit_votes.insert(counters[0], (1u8, false))
                                    else { eprintln!("Vote Counter for prepare full"); return Ok(()) };
                            };
                        }
                    }
                    _ => println!("Got unexpected message type")
                }
            }

            // 2nd branch: receive transaction requests
            Some(request) = tx_receiver.recv() => {
                match request {
                    ActorRequest::ConsensusRequest { transaction: mut tx } => {
                        // sequence counters get incremented before sending out of pre-prepare
                        tools.sequence_counter += 1;

                        tx.seq_counter = tools.sequence_counter;

                        // sequence counter FROM THE GIVEN TRANSACTION - UNVERIFIED
                        let view_number = tx.view_number;
                        let seq_counter = tx.seq_counter;
                        let tx_request = ActorRequest::ConsensusRequest { transaction: tx };

                        // STEP 1: broadcast the proposed transaction to each peer in the network registry

                        // create a transaction actor request to send to peers
                        let tx_bytes = serialize_into(&mut serialization_pool, &tx_request);
                        let tx_payload = tx_bytes.freeze().clone();

                        reset_timer(&mut sleep, 1500);

                        // loop through registry and send proposal to all peer nodes
                        for index in &tools.active_indexes {
                            // set a timeout - we don't want to hang sending to nonresponsive peers
                            send_with_timeout(&mut tools.registry[*index].as_mut().unwrap(), tx_payload.clone(), &mut sleep).await;

                            // the timer needs to be recalculated and reset each time
                            // looks inefficient but much faster than registering and dropping a future over and over again
                            reset_timer(&mut sleep, 1500);
                        }

                        if let ActorRequest::ConsensusRequest { transaction: mut tx } = tx_request {
                            // given node verifying the transaction themselves, verify the *client* transaction to see if it is valid
                            match verify_transaction(&tx.client_key, &tx.unsigned_msg, &tx.signed_msg).await {
                                Ok(()) => {
                                    // if there is a mismatch on either of the numbers, discard the transaction and
                                    // don't participate in the vote

                                    // TODO - the entire point of this re-write was so that my design could handle high frequency transactions
                                    //  I'm pretty sure what's happening is when 100+ transactions are sent instantly, they are all assigned stale seq numbers
                                    //  simultaneously before consensus can update - a race condition between completion of consensus and accepting of new transactions
                                    if (tools.view_number != view_number) {
                                        eprintln!("sequence counter or view number discrepancy");

                                        println!("self seq counter: {}, given seq counter: {}", tools.sequence_counter, seq_counter);

                                        continue;
                                    }

                                    // else, get the counters from the transaction
                                    let counters: [u32; 2] = [tools.sequence_counter, tools.view_number];

                                    // send the vote before storing the transaction in the map
                                    send_vote(&mut prepare_votes, counters, "PREPARE", tools,
                                        signing_key, &mut serialization_pool, &mut sleep, &mut tx).await;

                                    // store the transaction in the map, and send prepare votes
                                    let Ok(_) = transaction_map.insert(seq_counter, tx)
                                        else { eprintln!("Could not insert transaction"); return Ok(()) };
                                },
                                Err(_) => { eprintln!("Transaction verification failed"); } // then skip to waiting for a quorum
                            }
                        }
                    },

                    _ => eprintln!("At the Tx receiver in the consensus engine, got unexpected actor request")
                }
            },

            // wait for join requests from fellow peers
            Some(request) = registration_rx.recv() => {
                // onboarding task request to add a new peer to the registry
                let socket_framed = make_write_framed(request.socket, 512);

                // add the socket and address to the registry
                if let Err(_) = tools.insert_socket(socket_framed, request.addr, request.pubkey, request.node_id) {
                    eprintln!("Could not insert socket for registration"); continue;
                }

                // construct the registry update packet
                let updated_registry = RegistryUpdate { addrs: tools.address_list, pubkeys: tools.pubkeys.clone(), ids: tools.active_ids.as_ref() };

                // serialize the addresses into the heap buffer
                let addr_packet = serialize_into(&mut serialization_pool, &updated_registry);

                // send the entire list as a serialized Vec<UpdatedRegistry>
                let _ = bootnode_framed.send(addr_packet.freeze()).await;

                // recalculate faulty and quorum
                faulty = (( tools.len ) / 3).max(1) as u32;
                quorum = if tools.len < 3 { (tools.len + 1) as u32 } else { 2 * faulty + 1 };
            }
        }
    }
}