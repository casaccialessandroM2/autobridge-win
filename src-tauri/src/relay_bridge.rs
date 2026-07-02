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
use std::sync::atomic::{AtomicBool, Ordering};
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

pub async fn run(
    app:        AppHandle,
    state:      Arc<AppState>,
    config:     AppConfig,
    mut cmd_rx: mpsc::Receiver<BridgeCommand>,
) -> Result<(), String> {

    let relay_url = config.relay_url.trim().to_string();
    let bmw_ip    = config.remote_ip.trim().to_string();
    let tcp_port  = config.remote_port;
    let udp_port  = config.udp_port;
    let vin       = state.vin.lock().await.clone().unwrap_or_default();

    // IP locale dell'interfaccia ENET (per il bind UDP).
    let local_ip = state.enet_status.lock().await.ip.clone();

    // ── Registrazione sul relay ────────────────────────────────────────────
    state.log(&app, LogEntry::info(format!("Connessione al relay: {relay_url}"))).await;
    state.set_status(&app, "ConnectingRelay").await;

    let client = RelayClient::new(relay_url.clone());
    let (session_id, mut ws_tx, mut ws_rx) = RelayClient::connect_and_register(
        &relay_url, "mac", &client.device_id, &vin, "connected",
    ).await?;

    *state.session_id.lock().await = Some(session_id.clone());
    let _ = app.emit("session_code", &session_id);
    state.log(&app, LogEntry::user(format!("Codice sessione: {session_id}"))).await;
    state.log(&app, LogEntry::user("Comunica il codice al tecnico su Windows".to_string())).await;
    state.set_status(&app, "WaitingPeer").await;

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
        tokio::spawn(async move {
            while let Some(msg) = ws_rx.next().await {
                if sd.load(Ordering::Relaxed) { break; }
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
        });
    }

    // ── Task: scrittore WebSocket relay + heartbeat + push VIN ─────────────
    {
        let sd    = shutdown.clone();
        let sid   = session_id.clone();
        let state_w = state.clone();
        tokio::spawn(async move {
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
        });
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
        tokio::spawn(async move {
            bmw_tcp_loop(gw, fallback, tcp_port, &mut to_bmw_tcp_rx, to_relay, sd, app_t, state_t).await;
        });
    }

    // ── Socket UDP per discovery verso la BMW ──────────────────────────────
    let udp_bind = if local_ip.is_empty() { "0.0.0.0:0".to_string() } else { format!("{local_ip}:0") };
    let udp_sock = match UdpSocket::bind(&udp_bind).await {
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
        tokio::spawn(async move {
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
                    Err(_) => break,
                }
            }
        });
    }

    state.log(&app, LogEntry::info(format!(
        "Ponte trasparente pronto — discovery UDP broadcast {udp_target}, gateway TCP in attesa di ISTA"
    ))).await;

    // ── Loop principale: instrada Inbound + comandi UI ─────────────────────
    let result = loop {
        tokio::select! {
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
                        state.log(&app, LogEntry::warn("Connessione al relay chiusa".to_string())).await;
                        break Ok(());
                    }
                }
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(BridgeCommand::Disconnect) | None => {
                        state.log(&app, LogEntry::info("Disconnessione richiesta".to_string())).await;
                        break Ok(());
                    }
                    Some(BridgeCommand::SendDiagnostic(data)) => {
                        let _ = to_bmw_tcp_tx.send(data).await;
                    }
                }
            }
        }
    };

    shutdown.store(true, Ordering::Relaxed);
    *state.session_id.lock().await = None;
    let _ = app.emit("session_code", "");
    state.set_status(&app, "Disconnected").await;
    state.log(&app, LogEntry::info("Disconnesso dal relay".to_string())).await;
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
    loop {
        if shutdown.load(Ordering::Relaxed) { return; }

        // LAZY: attendi il PRIMO dato da inviare (richiesta ISTA) prima di aprire
        // la TCP. Evita connessioni inattive che la centralina chiude di continuo
        // (loop di riconnessione + possibile lockout del gateway).
        let first = tokio::select! {
            d = to_bmw_rx.recv() => d,
            _ = tokio::time::sleep(Duration::from_millis(500)) => continue,
        };
        let first = match first {
            Some(b) => b,
            None => { shutdown.store(true, Ordering::Relaxed); return; }
        };

        // Risolvi l'IP: gateway appreso da discovery, altrimenti fallback
        // (che ora è il gateway diagnostico corretto trovato via sonda UDS).
        let ip = { gateway.lock().await.clone().unwrap_or_else(|| fallback.clone()) };
        if ip.is_empty() { continue; }
        let addr = format!("{ip}:{tcp_port}");

        let stream = match timeout(Duration::from_secs(5), TcpStream::connect(&addr)).await {
            Ok(Ok(s)) => s,
            _ => { tokio::time::sleep(Duration::from_secs(1)).await; continue; }
        };
        let _ = stream.set_nodelay(true);
        state.log(&app, LogEntry::info(format!("BMW TCP connessa: {addr}"))).await;
        let (mut rx, mut tx) = stream.into_split();

        // Invia subito il dato che ha innescato la connessione.
        if tx.write_all(&first).await.is_err() { continue; }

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
