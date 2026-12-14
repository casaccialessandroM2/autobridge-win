//! Relay bridge — tunnel trasparente Mac ↔ relay cloud ↔ Windows.
//!
//! Il Mac si registra sul relay come `mac`, riceve un codice sessione (che il
//! tecnico digita su Windows) e fa da ponte **trasparente** tra la BMW e il relay:
//! nessun parsing di protocollo (né DoIP né HSFZ), solo byte grezzi.
//!
//! Contratto di trasporto (condiviso con Windows):
//!   payload relay = base64( [1 byte canale] + byte grezzi )
//!     canale 0x00 = stream TCP diagnostico (porta BMW, es. 6801)
//!     canale 0x01 = datagramma UDP discovery (porta BMW, es. 6811)

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::{StreamExt, SinkExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::{mpsc, Mutex};
use tokio::time::{interval, timeout};
use tokio_tungstenite::tungstenite::Message;
use tauri::{AppHandle, Emitter};

use crate::config::AppConfig;
use crate::relay_client::{RelayClient, RelayMessage};
use tokio::task::JoinHandle;
use crate::state::{AppState, BridgeCommand, LogEntry};

const CH_TCP: u8 = 0x00;
const CH_UDP: u8 = 0x01;

/// Eventi estratti dal flusso WebSocket in arrivo dal relay.
enum Inbound {
    /// Byte diagnostici dal peer (canale 0x00) → da scrivere sulla TCP BMW.
    Tcp(Vec<u8>),
    /// Datagramma discovery dal peer (canale 0x01) → da inviare in UDP alla BMW.
    Udp(Vec<u8>),
    /// Windows è entrato nella sessione.
    PeerConnected,
    /// Windows è uscito (ma la sessione relay resta viva: può rientrare).
    PeerGone,
    /// Il relay si è chiuso / errore WebSocket: la sessione finisce.
    RelayDown,
}

/// Come è terminata una sessione del ponte.
pub enum RunEnd {
    /// Disconnessione richiesta dall'utente.
    User,
    /// Relay/internet perso: il supervisore riconnette con lo STESSO codice.
    RelayLost { session_id: String, token: String },
}

/// Se dal relay non arriva nulla per così tanto, la connessione è morta
/// (il relay risponde a ogni heartbeat ogni 2s).
const RELAY_SILENCE_MS: u64 = 15_000;

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Abortisce tutti i task del ponte all'uscita (niente task/socket orfani
/// che si accumulano a ogni riconnessione).
struct AbortGuard(tokio::task::AbortHandle);
impl Drop for AbortGuard {
    fn drop(&mut self) { self.0.abort(); }
}

struct TaskGuard(Vec<JoinHandle<()>>);
impl Drop for TaskGuard {
    fn drop(&mut self) { for h in &self.0 { h.abort(); } }
}

pub async fn run(
    app:     AppHandle,
    state:   Arc<AppState>,
    config:  AppConfig,
    cmd_rx:  &mut mpsc::Receiver<BridgeCommand>,
    resume:  Option<(String, String)>,
) -> Result<RunEnd, String> {

    let relay_url = config.relay_url.trim().to_string();
    let bmw_ip    = config.remote_ip.trim().to_string();
    let tcp_port  = config.remote_port;
    let udp_port  = config.udp_port;
    let vin       = state.vin.lock().await.clone().unwrap_or_default();

    // IP locale dell'interfaccia ENET (per il bind UDP).
    let mut local_ip = state.enet_status.lock().await.ip.clone();
    // Auto non ancora rilevata all'avvio ma rete ENET già configurata dal
    // daemon: usa comunque 10.42.0.1, altrimenti la discovery di ISTA partirebbe
    // in broadcast sulla scheda internet (Wi-Fi) e l'auto non la vedrebbe mai.
    if local_ip.is_empty() {
        let has_enet = if_addrs::get_if_addrs()
            .map(|v| v.iter().any(|i| i.ip().to_string() == "10.42.0.1"))
            .unwrap_or(false);
        if has_enet { local_ip = "10.42.0.1".to_string(); }
    }

    // ── Registrazione sul relay ────────────────────────────────────────────
    state.log(&app, LogEntry::info(format!("Connessione al relay: {relay_url}"))).await;
    state.set_status(&app, "ConnectingRelay").await;

    let client = RelayClient::new(relay_url.clone());
    let wanted = resume.as_ref().map(|(s, _)| s.clone());
    let (session_id, token, resumed, peer_present, mut ws_tx, mut ws_rx) =
        RelayClient::register_resumable(&relay_url, &client.device_id, &vin, resume).await?;

    *state.session_id.lock().await = Some(session_id.clone());
    let _ = app.emit("session_code", &session_id);
    if resumed {
        state.log(&app, LogEntry::user(format!("Connessione ripristinata — stesso codice {session_id}"))).await;
    } else {
        if wanted.is_some() {
            state.log(&app, LogEntry::warn(format!(
                "Sessione precedente non recuperabile — NUOVO codice {session_id}: comunicalo al tecnico"
            ))).await;
        }
        state.log(&app, LogEntry::user(format!("Codice sessione: {session_id}"))).await;
        state.log(&app, LogEntry::user("Comunica il codice al tecnico su Windows".to_string())).await;
    }
    state.set_status(&app, if peer_present { "Connected" } else { "WaitingPeer" }).await;

    let mut tasks: Vec<JoinHandle<()>> = Vec::new();
    let last_rx = Arc::new(AtomicU64::new(now_ms()));

    // ── Canali interni ─────────────────────────────────────────────────────
    let (inbound_tx, mut inbound_rx) = mpsc::channel::<Inbound>(256);
    // Byte già incorniciati (canale + dati) diretti al relay.
    let (to_relay_tx, mut to_relay_rx) = mpsc::channel::<Vec<u8>>(256);
    // Byte 0x00 diretti alla TCP BMW.
    let (to_bmw_tcp_tx, mut to_bmw_tcp_rx) = mpsc::channel::<Vec<u8>>(256);

    let shutdown = Arc::new(AtomicBool::new(false));

    // ── Task: lettore WebSocket relay → Inbound ────────────────────────────
    {
        let sd = shutdown.clone();
        let last_rx = last_rx.clone();
        tasks.push(tokio::spawn(async move {
            while let Some(msg) = ws_rx.next().await {
                if sd.load(Ordering::Relaxed) { break; }
                last_rx.store(now_ms(), Ordering::Relaxed);
                let text = match msg {
                    // HOT PATH: frame binario = dato (canale + payload), instradato diretto.
                    Ok(Message::Binary(buf)) => {
                        if let Some((&ch, rest)) = buf.split_first() {
                            let ev = match ch {
                                CH_TCP => Inbound::Tcp(rest.to_vec()),
                                CH_UDP => Inbound::Udp(rest.to_vec()),
                                _ => continue,
                            };
                            if inbound_tx.send(ev).await.is_err() { break; }
                        }
                        continue;
                    }
                    Ok(Message::Text(t)) => t.to_string(),
                    Ok(Message::Close(_)) | Err(_) => { let _ = inbound_tx.send(Inbound::RelayDown).await; break; }
                    _ => continue,
                };
                let parsed: RelayMessage = match serde_json::from_str(&text) {
                    Ok(m) => m, Err(_) => continue,
                };
                match parsed.r#type.as_str() {
                    "data" => {
                        if let Some(b64) = parsed.payload {
                            use base64::Engine;
                            if let Ok(buf) = base64::engine::general_purpose::STANDARD.decode(&b64) {
                                if let Some((&ch, rest)) = buf.split_first() {
                                    let ev = match ch {
                                        CH_TCP => Inbound::Tcp(rest.to_vec()),
                                        CH_UDP => Inbound::Udp(rest.to_vec()),
                                        _ => continue,
                                    };
                                    if inbound_tx.send(ev).await.is_err() { break; }
                                }
                            }
                        }
                    }
                    "peer_connected" => { let _ = inbound_tx.send(Inbound::PeerConnected).await; }
                    // Il peer è uscito ma la nostra sessione relay resta viva:
                    // NON interrompiamo il lettore, così possiamo accogliere un rientro.
                    "peer_disconnected" => { let _ = inbound_tx.send(Inbound::PeerGone).await; }
                    _ => {}
                }
            }
            // Stream terminato senza Close esplicito: anche questo è relay perso.
            let _ = inbound_tx.send(Inbound::RelayDown).await;
        }));
    }

    // ── Task: scrittore WebSocket relay + heartbeat + push VIN ─────────────
    {
        let sd    = shutdown.clone();
        let sid   = session_id.clone();
        let state_w = state.clone();
        tasks.push(tokio::spawn(async move {
            let mut hb = interval(Duration::from_secs(2));
            let mut last_vin: Option<String> = None;
            loop {
                tokio::select! {
                    framed = to_relay_rx.recv() => {
                        match framed {
                            Some(bytes) => {
                                // Dato grezzo come frame BINARIO (no base64/JSON).
                                if ws_tx.send(Message::Binary(bytes)).await.is_err() {
                                    sd.store(true, Ordering::Relaxed); break;
                                }
                            }
                            None => break,
                        }
                    }
                    _ = hb.tick() => {
                        if sd.load(Ordering::Relaxed) { break; }
                        // Se è comparso un nuovo VIN, invialo al tecnico Windows.
                        let cur = state_w.vin.lock().await.clone();
                        if cur.is_some() && cur != last_vin {
                            let vin = cur.clone().unwrap_or_default();
                            let msg = format!("{{\"type\":\"vin\",\"session_id\":\"{sid}\",\"vin\":\"{vin}\"}}");
                            if ws_tx.send(Message::Text(msg.into())).await.is_err() {
                                sd.store(true, Ordering::Relaxed); break;
                            }
                            last_vin = cur;
                        }
                        if RelayClient::send_heartbeat(&mut ws_tx, &sid).await.is_err() {
                            sd.store(true, Ordering::Relaxed); break;
                        }
                    }
                }
            }
        }));
    }

    // IP del gateway diagnostico BMW, appreso dalla discovery UDP. Condiviso con
    // lo stato dell'app così il comando "recheck_car" può aggiornarlo dopo un
    // ricollegamento del cavo (riaggancio in-place senza ricreare la sessione).
    let gateway: Arc<Mutex<Option<String>>> = state.gateway.clone();
    *gateway.lock().await = None; // reset all'avvio sessione

    // ── Task: connessione TCP BMW (verso il gateway appreso, con retry) ─────
    {
        let sd       = shutdown.clone();
        let app_t    = app.clone();
        let state_t  = state.clone();
        let to_relay = to_relay_tx.clone();
        let gw       = gateway.clone();
        let fallback = bmw_ip.clone();
        tasks.push(tokio::spawn(async move {
            bmw_tcp_loop(gw, fallback, tcp_port, &mut to_bmw_tcp_rx, to_relay, sd, app_t, state_t).await;
        }));
    }

    // ── Socket UDP per discovery verso la BMW ──────────────────────────────
    let udp_bind = if local_ip.is_empty() { "0.0.0.0:0".to_string() } else { format!("{local_ip}:0") };
    // IP locale salvato non più valido (scheda riconfigurata) → ripiego su 0.0.0.0.
    let bound = match UdpSocket::bind(&udp_bind).await {
        Ok(s) => Ok(s),
        Err(_) if udp_bind != "0.0.0.0:0" => UdpSocket::bind("0.0.0.0:0").await,
        Err(e) => Err(e),
    };
    let udp_sock = match bound {
        Ok(s) => { let _ = s.set_broadcast(true); Some(Arc::new(s)) }
        Err(e) => {
            state.log(&app, LogEntry::warn(format!("UDP bind {udp_bind} fallito: {e}"))).await;
            None
        }
    };
    // Discovery in BROADCAST sulla ENET: così risponde il gateway vero,
    // qualunque sia il suo IP (non lo indoviniamo).
    let udp_bcast = if local_ip.starts_with("169.254.") {
        "169.254.255.255".to_string()
    } else {
        let mut o: Vec<&str> = local_ip.split('.').collect();
        if o.len() == 4 { o[3] = "255"; o.join(".") } else { "255.255.255.255".to_string() }
    };
    let udp_target = format!("{udp_bcast}:{udp_port}");

    // Task: ricezione risposte UDP dalla BMW → relay (0x01) + apprendimento gateway
    if let Some(ref sock) = udp_sock {
        let sock_r   = sock.clone();
        let sd       = shutdown.clone();
        let to_relay = to_relay_tx.clone();
        let gw       = gateway.clone();
        let app_u    = app.clone();
        let state_u  = state.clone();
        let myip     = local_ip.clone();
        tasks.push(tokio::spawn(async move {
            let mut buf = vec![0u8; 65536];
            loop {
                if sd.load(Ordering::Relaxed) { break; }
                match sock_r.recv_from(&mut buf).await {
                    Ok((n, from)) if n > 0 => {
                        let src = from.ip().to_string();
                        if src != myip {
                            let mut g = gw.lock().await;
                            if g.as_deref() != Some(src.as_str()) {
                                *g = Some(src.clone());
                                state_u.log(&app_u, LogEntry::user(format!("Gateway BMW: {src}"))).await;
                            }
                        }
                        let mut framed = Vec::with_capacity(n + 1);
                        framed.push(CH_UDP);
                        framed.extend_from_slice(&buf[..n]);
                        if to_relay.send(framed).await.is_err() { break; }
                    }
                    Ok(_) => {}
                    // Su Windows recv_from dà errori TRANSITORI (es. WSAECONNRESET
                    // dopo un ICMP "port unreachable"): uscire qui ucciderebbe la
                    // discovery per tutta la sessione. Si ignora e si continua.
                    Err(_) => { tokio::time::sleep(Duration::from_millis(20)).await; }
                }
            }
        }));
    }

    state.log(&app, LogEntry::info(format!(
        "Ponte trasparente pronto — discovery UDP broadcast {udp_target}, gateway TCP in attesa di ISTA"
    ))).await;

    // ── Loop principale: instrada Inbound + comandi UI + watchdog ──────────
    let guard = TaskGuard(tasks);
    let mut tick = interval(Duration::from_millis(1000));
    let result = loop {
        tokio::select! {
            _ = tick.tick() => {
                // Watchdog: relay muto = connessione morta anche senza errore TCP
                // (es. Wi-Fi del cliente che cambia rete). Riconnetti.
                if now_ms().saturating_sub(last_rx.load(Ordering::Relaxed)) > RELAY_SILENCE_MS {
                    state.log(&app, LogEntry::warn("Relay non risponde da 15s".to_string())).await;
                    break Ok(RunEnd::RelayLost { session_id: session_id.clone(), token: token.clone() });
                }
            }
            ev = inbound_rx.recv() => {
                match ev {
                    Some(Inbound::PeerConnected) => {
                        state.log(&app, LogEntry::user("Tecnico Windows connesso".to_string())).await;
                        state.set_status(&app, "Connected").await;
                    }
                    Some(Inbound::Tcp(bytes)) => {
                        state.log(&app, LogEntry::doip(format!("→ BMW [{} byte]", bytes.len()))).await;
                        let _ = to_bmw_tcp_tx.send(bytes).await;
                    }
                    Some(Inbound::Udp(dgram)) => {
                        if let Some(ref sock) = udp_sock {
                            let _ = sock.send_to(&dgram, &udp_target).await;
                            state.log(&app, LogEntry::doip(format!("→ BMW UDP [{} byte]", dgram.len()))).await;
                        }
                    }
                    Some(Inbound::PeerGone) => {
                        // Il tecnico Windows è uscito: manteniamo la sessione e lo
                        // stesso codice, in attesa che rientri (no nuovo codice).
                        state.log(&app, LogEntry::warn("Tecnico Windows disconnesso — sessione in attesa di rientro".to_string())).await;
                        state.set_status(&app, "WaitingPeer").await;
                    }
                    Some(Inbound::RelayDown) | None => {
                        state.log(&app, LogEntry::warn("Connessione al relay persa".to_string())).await;
                        break Ok(RunEnd::RelayLost { session_id: session_id.clone(), token: token.clone() });
                    }
                }
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(BridgeCommand::Disconnect) | None => {
                        state.log(&app, LogEntry::info("Disconnessione richiesta".to_string())).await;
                        break Ok(RunEnd::User);
                    }
                    Some(BridgeCommand::SendDiagnostic(data)) => {
                        let _ = to_bmw_tcp_tx.send(data).await;
                    }
                }
            }
        }
    };

    shutdown.store(true, Ordering::Relaxed);
    drop(guard); // abort di tutti i task del ponte
    // Pulizia di sessione/codice/stato la fa il supervisore in lib.rs: in caso
    // di RelayLost il codice deve RESTARE visibile mentre si riconnette.
    result
}

/// Mantiene la connessione TCP verso il gateway BMW, con riconnessione automatica.
/// Preferisce il gateway appreso dalla discovery; usa il fallback configurato
/// solo se dopo 10s non è ancora arrivata alcuna risposta di discovery.
async fn bmw_tcp_loop(
    gateway:       Arc<Mutex<Option<String>>>,
    fallback:      String,
    tcp_port:      u16,
    to_bmw_rx:     &mut mpsc::Receiver<Vec<u8>>,
    to_relay_tx:   mpsc::Sender<Vec<u8>>,
    shutdown:      Arc<AtomicBool>,
    app:           AppHandle,
    state:         Arc<AppState>,
) {
    // Dato di ISTA in attesa di una connessione riuscita: NON va perso se il
    // gateway non è ancora noto o il primo tentativo TCP fallisce.
    let mut pending: Option<Vec<u8>> = None;
    loop {
        if shutdown.load(Ordering::Relaxed) { return; }

        // LAZY: attendi il PRIMO dato da inviare (richiesta ISTA) prima di aprire
        // la TCP. Evita connessioni inattive che la centralina chiude di continuo
        // (loop di riconnessione + possibile lockout del gateway).
        let first = match pending.take() {
            Some(b) => b,
            None => {
                let d = tokio::select! {
                    d = to_bmw_rx.recv() => d,
                    _ = tokio::time::sleep(Duration::from_millis(500)) => continue,
                };
                match d {
                    Some(b) => b,
                    None => { shutdown.store(true, Ordering::Relaxed); return; }
                }
            }
        };

        // Risolvi l'IP. Il gateway appreso dalla discovery vince, TRANNE il nodo
        // TI 10.42.0.10 (accetta la TCP ma la resetta) quando la sonda UDS ha già
        // trovato il gateway diagnostico vero (fallback).
        let learned = gateway.lock().await.clone();
        let ip = match learned {
            Some(l) if !(l == "10.42.0.10" && !fallback.is_empty()) => l,
            _ => fallback.clone(),
        };
        if ip.is_empty() {
            pending = Some(first);
            tokio::time::sleep(Duration::from_millis(300)).await;
            continue;
        }
        let addr = format!("{ip}:{tcp_port}");

        let stream = match timeout(Duration::from_secs(5), TcpStream::connect(&addr)).await {
            Ok(Ok(s)) => s,
            _ => {
                pending = Some(first);
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        state.log(&app, LogEntry::info(format!("BMW TCP connessa: {addr}"))).await;
        let (mut rx, mut tx) = stream.into_split();

        // Invia subito il dato che ha innescato la connessione.
        if tx.write_all(&first).await.is_err() { pending = Some(first); continue; }

        // Reader BMW → relay (0x00). Sniffa anche il VIN dalle risposte di ISTA.
        let to_relay = to_relay_tx.clone();
        let sd_r     = shutdown.clone();
        let app_r    = app.clone();
        let state_r  = state.clone();
        let reader = tokio::spawn(async move {
            let mut buf = vec![0u8; 65536];
            loop {
                if sd_r.load(Ordering::Relaxed) { break; }
                match rx.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        // Cattura passiva del VIN dalla risposta UDS 62 F1 90.
                        if let Some(vin) = scan_vin(&buf[..n]) {
                            let mut cur = state_r.vin.lock().await;
                            if cur.as_deref() != Some(vin.as_str()) {
                                *cur = Some(vin.clone());
                                drop(cur);
                                let _ = app_r.emit("vin_detected", &vin);
                                state_r.log(&app_r, LogEntry::user(format!("VIN rilevato: {vin}"))).await;
                            }
                        }
                        let mut framed = Vec::with_capacity(n + 1);
                        framed.push(CH_TCP);
                        framed.extend_from_slice(&buf[..n]);
                        if to_relay.send(framed).await.is_err() { break; }
                    }
                }
            }
        });
        // Se questa connessione termina (o il ponte viene abortito) il lettore
        // muore con lei: nessuna connessione fantasma verso il gateway BMW.
        let _reader_guard = AbortGuard(reader.abort_handle());

        // Writer relay → BMW finché la connessione regge
        loop {
            tokio::select! {
                data = to_bmw_rx.recv() => {
                    match data {
                        Some(bytes) => { if tx.write_all(&bytes).await.is_err() { break; } }
                        None => { shutdown.store(true, Ordering::Relaxed); break; }
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(500)) => {
                    if shutdown.load(Ordering::Relaxed) { break; }
                    if reader.is_finished() { break; }
                }
            }
        }
        reader.abort();
        state.log(&app, LogEntry::info(format!("BMW TCP {addr} chiusa"))).await;
        // Niente sleep: torna ad attendere il prossimo dato (lazy), nessun loop a vuoto.
    }
}

/// Cattura passiva del VIN dal traffico diagnostico: cerca la risposta UDS
/// `62 F1 90` seguita da 17 caratteri VIN (A-Z 0-9). Precisa, niente falsi positivi.
fn scan_vin(buf: &[u8]) -> Option<String> {
    if buf.len() < 3 + 17 { return None; }
    for i in 0..=buf.len() - (3 + 17) {
        if buf[i] == 0x62 && buf[i + 1] == 0xF1 && buf[i + 2] == 0x90 {
            let v = &buf[i + 3..i + 3 + 17];
            let ok = v.iter().all(|&c| c.is_ascii_uppercase() || c.is_ascii_digit());
            if ok {
                return Some(String::from_utf8_lossy(v).to_string());
            }
        }
    }
    None
}
