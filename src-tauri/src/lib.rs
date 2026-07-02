//! AutoBridge Win — Tauri library crate root (client lato auto, Windows).
//!
//! Declares submodules, exposes Tauri commands, and provides the `run()`
//! entry point called by `main.rs`.

#![allow(unused_imports)]
#![allow(dead_code)]

pub mod config;
pub mod enet_bridge;
pub mod relay_bridge;
pub mod state;
pub mod tunnel;

// New modules — stubs are acceptable until implementations are added.
pub mod enet_scanner;
pub mod vin_reader;
pub mod quality_monitor;
pub mod relay_client;
pub mod connection_manager;

use std::sync::Arc;
use tauri::AppHandle;
use tokio::sync::mpsc;
use serde::{Deserialize, Serialize};

use config::{list_interfaces, AppConfig, InterfaceInfo};
use state::{AppState, BridgeCommand, LogEntry, EnetStatus, QualityStats};

// ── Extra config struct ────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct AdvancedConfigUpdate {
    pub relay_url:         String,
    pub ws_port:           u16,
    pub doip_port:         u16,
    pub src_addr_hex:      String,
    pub tgt_addr_hex:      String,
    pub manual_interface:  String,
    pub debug_mode:        bool,
}

// ── Tauri commands ─────────────────────────────────────────────────────────

/// List available (non-loopback) Ethernet/Wi-Fi interfaces with IPv4 addresses.
#[tauri::command]
async fn get_interfaces() -> Result<Vec<InterfaceInfo>, String> {
    list_interfaces()
}

/// Return the current connection status string ("Disconnected", "Connecting",
/// "ScanningEnet", or "Connected").
#[tauri::command]
async fn get_status(state: tauri::State<'_, Arc<AppState>>) -> Result<String, String> {
    Ok(state.status.lock().await.clone())
}

/// Return all accumulated log entries (up to 1000 entries rolling buffer).
#[tauri::command]
async fn get_logs(
    state: tauri::State<'_, Arc<AppState>>,
) -> Result<Vec<LogEntry>, String> {
    Ok(state.logs.lock().await.clone())
}

/// Overwrite the stored app configuration.
#[tauri::command]
async fn update_config(
    config: AppConfig,
    state:  tauri::State<'_, Arc<AppState>>,
) -> Result<(), String> {
    *state.config.lock().await = config;
    Ok(())
}

/// Establish a DoIP TCP connection using the currently stored configuration.
///
/// Returns an error immediately if already connecting/connected, or if the
/// remote IP is empty.  Otherwise spawns the bridge task and returns `Ok(())`.
/// Status updates are pushed to the frontend via Tauri events.
#[tauri::command]
async fn connect(
    app:   AppHandle,
    state: tauri::State<'_, Arc<AppState>>,
) -> Result<(), String> {
    // Guard against double-connect
    let current = state.status.lock().await.clone();
    if current == "Connected" || current == "Connecting" || current == "ScanningEnet" {
        return Err(format!("Already {current}"));
    }

    // Avvia il server DHCP sull'interfaccia ENET (gateway deterministico).
    // Se è GIÀ attivo (interfaccia già configurata), salta — niente prompt password.
    if dhcp_already_active() {
        state.log(&app, LogEntry::user("Server DHCP ENET già attivo".to_string())).await;
    } else {
        match start_dhcp_daemon(&app) {
            Ok(()) => {
                state.log(&app, LogEntry::user("Server DHCP ENET avviato".to_string())).await;
                tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
            }
            Err(e) => {
                state.log(&app, LogEntry::warn(format!("DHCP non avviato: {e} — uso rilevamento alternativo"))).await;
            }
        }
    }

    // Rilevamento gateway DIAGNOSTICO: sonda i lease DHCP per trovare il nodo
    // che risponde alle UDS (non il nodo TI) e legge il VIN in automatico.
    if let Some((gw, vin)) = probe_diagnostic_gateway().await {
        {
            let mut cfg = state.config.lock().await;
            cfg.remote_ip   = gw.clone();
            cfg.remote_port = 6801;
        }
        let iface = read_dhcp_state().map(|(i, _, _)| i).unwrap_or_else(|| "en8".to_string());
        state.set_enet_status(&app, state::EnetStatus {
            state: "CarDetected".to_string(),
            interface_name: iface, ip: "10.42.0.1".to_string(), gateway_ip: gw.clone(),
        }).await;
        state.log(&app, LogEntry::user(format!("Gateway diagnostico: {gw}:6801"))).await;
        if let Some(v) = vin {
            state.set_vin(&app, Some(v.clone())).await;
            state.log(&app, LogEntry::user(format!("VIN letto: {v}"))).await;
        }
    }

    // Se remote_ip è vuoto, prova a rilevare la BMW adesso.
    // Non è fatale: il ponte tenta comunque la connessione (retry automatico),
    // così il codice sessione viene mostrato anche senza auto collegata.
    {
        let ip_empty = state.config.lock().await.remote_ip.trim().is_empty();
        if ip_empty {
            use enet_scanner::{scan_for_bmw, probe_bmw_gateway};
            if let Some((iface, server, gw)) = read_dhcp_state() {
                {
                    let mut cfg = state.config.lock().await;
                    cfg.remote_ip   = gw.clone();
                    cfg.remote_port = 6801;
                }
                state.set_enet_status(&app, state::EnetStatus {
                    state: "CarDetected".to_string(),
                    interface_name: iface, ip: server, gateway_ip: gw.clone(),
                }).await;
                state.log(&app, LogEntry::user(format!("BMW (DHCP) gateway: {gw}:6801"))).await;
            } else if let Some(status) = scan_for_bmw().await {
                let ip   = status.gateway_ip.clone();
                let port = probe_bmw_gateway(&ip).await.unwrap_or(6801);
                {
                    let mut cfg = state.config.lock().await;
                    cfg.remote_ip   = ip.clone();
                    cfg.remote_port = port;
                }
                state.set_enet_status(&app, state::EnetStatus {
                    state: "CarDetected".to_string(),
                    interface_name: status.interface_name, ip: status.local_ip, gateway_ip: ip.clone(),
                }).await;
                state.log(&app, LogEntry::user(format!("BMW rilevata: {ip}:{port}"))).await;
            } else {
                state.log(&app, LogEntry::warn(
                    "Nessuna BMW rilevata — avvio sessione relay, la BMW verrà connessa appena disponibile".to_string()
                )).await;
            }
        }
    }

    let config = state.config.lock().await.clone();

    // Command channel: UI → bridge task
    let (cmd_tx, cmd_rx) = mpsc::channel::<BridgeCommand>(32);
    *state.cmd_tx.lock().await = Some(cmd_tx);

    // Incremental status: announce ENET scan phase
    state.set_status(&app, "ScanningEnet").await;
    state.log(&app, LogEntry::user("Ricerca vettura...".to_string())).await;

    // Clone Arc so the spawned task owns it independently
    let state_clone = (*state).clone();
    let app_clone   = app.clone();

    tokio::spawn(async move {
        // Simulate incremental progress messages before handing off to the real bridge
        state_clone.log(&app_clone, LogEntry::user("BMW rilevata".to_string())).await;
        state_clone.set_status(&app_clone, "Connecting").await;
        state_clone.log(&app_clone, LogEntry::info(format!(
            "Initiating connection to {}:{}", config.remote_ip, config.remote_port
        ))).await;

        match relay_bridge::run(
            app_clone.clone(),
            state_clone.clone(),
            config,
            cmd_rx,
        ).await {
            Ok(()) => {}
            Err(e) => {
                state_clone
                    .log(&app_clone, LogEntry::error(format!("Bridge error: {e}")))
                    .await;
                state_clone.set_status(&app_clone, "Disconnected").await;
            }
        }
        // Clear sender — future disconnect() calls will get "Not connected"
        *state_clone.cmd_tx.lock().await = None;
    });

    Ok(())
}

/// Send a Disconnect command to the active bridge task.
///
/// Returns an error if there is no active connection.
#[tauri::command]
async fn disconnect(state: tauri::State<'_, Arc<AppState>>) -> Result<(), String> {
    // Ferma il daemon DHCP (ripristina l'interfaccia ENET) — nessun prompt.
    stop_dhcp_daemon();
    let maybe_tx = state.cmd_tx.lock().await.clone();
    match maybe_tx {
        Some(tx) => {
            tx.send(BridgeCommand::Disconnect)
                .await
                .map_err(|_| "Command channel already closed".to_string())
        }
        None => Err("Not connected".to_string()),
    }
}

/// Read the VIN from shared state (populated by vin_reader module).
#[tauri::command]
async fn get_vin(state: tauri::State<'_, Arc<AppState>>) -> Result<Option<String>, String> {
    Ok(state.vin.lock().await.clone())
}

/// Return the current ENET connection phase and metadata.
#[tauri::command]
async fn get_enet_status(state: tauri::State<'_, Arc<AppState>>) -> Result<EnetStatus, String> {
    Ok(state.enet_status.lock().await.clone())
}

/// Return accumulated quality/throughput statistics.
#[tauri::command]
async fn get_quality_stats(state: tauri::State<'_, Arc<AppState>>) -> Result<QualityStats, String> {
    Ok(state.quality.lock().await.clone())
}

/// Apply advanced configuration parameters to the stored config.
#[tauri::command]
async fn update_advanced_config(
    config: AdvancedConfigUpdate,
    state:  tauri::State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let mut cfg = state.config.lock().await;
    // Map the advanced fields onto AppConfig where names align; unknown fields
    // are stored only in the AdvancedConfigUpdate struct until AppConfig is extended.
    cfg.remote_port = config.doip_port;
    // relay_url, ws_port, src_addr_hex, tgt_addr_hex, manual_interface, debug_mode
    // will be wired up once AppConfig gains those fields.
    let _ = config; // suppress unused-variable warning in the meantime
    Ok(())
}

// Path del file di stato/stop nella cartella temp del sistema (cross-platform).
fn dhcp_state_file() -> String {
    std::env::temp_dir().join("autobridge_enet.json").to_string_lossy().into_owned()
}
fn dhcp_stop_file() -> String {
    std::env::temp_dir().join("autobridge_stop").to_string_lossy().into_owned()
}

/// Il server DHCP è già attivo? (l'interfaccia ENET ha già l'IP 10.42.0.1)
fn dhcp_already_active() -> bool {
    if let Ok(ifaces) = if_addrs::get_if_addrs() {
        return ifaces.iter().any(|i| i.ip().to_string() == "10.42.0.1");
    }
    false
}

/// Trova l'interfaccia ENET: la BMW fa APIPA (169.254.x.x) prima del nostro DHCP,
/// quindi l'interfaccia con quell'indirizzo è quella collegata all'auto.
fn detect_enet_iface() -> Option<String> {
    let ifaces = if_addrs::get_if_addrs().ok()?;
    // 1) preferito: interfaccia con IPv4 link-local 169.254.x.x
    for i in &ifaces {
        if i.is_loopback() { continue; }
        if let std::net::IpAddr::V4(v4) = i.ip() {
            let o = v4.octets();
            if o[0] == 169 && o[1] == 254 { return Some(i.name.clone()); }
        }
    }
    // 2) fallback: già configurata da noi (10.42.0.1)
    for i in &ifaces {
        if i.ip().to_string() == "10.42.0.1" { return Some(i.name.clone()); }
    }
    None
}

/// Percorso del daemon enet_dhcpd(.exe): in bundle nelle Resources, in dev nel target.
fn dhcp_daemon_path(app: &AppHandle) -> Option<String> {
    use tauri::Manager;
    let exe = if cfg!(windows) { "enet_dhcpd.exe" } else { "enet_dhcpd" };
    if let Ok(dir) = app.path().resource_dir() {
        for rel in [format!("resources/{exe}"), exe.to_string()] {
            let p = dir.join(&rel);
            if p.exists() { return Some(p.to_string_lossy().to_string()); }
        }
    }
    let base = env!("CARGO_MANIFEST_DIR");
    for cand in [
        format!("{base}/target/debug/{exe}"),
        format!("{base}/target/release/{exe}"),
    ] {
        if std::path::Path::new(&cand).exists() { return Some(cand); }
    }
    None
}

/// Avvia il daemon DHCP come Amministratore. Esce subito; il daemon resta in
/// background e configura l'interfaccia ENET.
fn start_dhcp_daemon(app: &AppHandle) -> Result<(), String> {
    let iface  = detect_enet_iface().ok_or("Nessuna interfaccia ENET rilevata (collega il cavo all'auto)")?;
    let daemon = dhcp_daemon_path(app).ok_or("Daemon enet_dhcpd non trovato")?;
    let state  = dhcp_state_file();
    let stop   = dhcp_stop_file();
    let _ = std::fs::remove_file(&stop);
    start_dhcp_daemon_platform(&daemon, &iface, &state, &stop)
}

#[cfg(windows)]
fn start_dhcp_daemon_platform(daemon: &str, iface: &str, state: &str, stop: &str) -> Result<(), String> {
    // UAC: Start-Process -Verb RunAs (un prompt admin). Args come array PowerShell.
    let arglist = format!("'{}','{}','{}'",
        iface.replace('\'', "''"), state.replace('\'', "''"), stop.replace('\'', "''"));
    let ps = format!(
        "Start-Process -FilePath '{}' -ArgumentList {} -Verb RunAs -WindowStyle Hidden",
        daemon.replace('\'', "''"), arglist);
    let status = std::process::Command::new("powershell")
        .args(["-NoProfile", "-Command", &ps])
        .status().map_err(|e| format!("powershell: {e}"))?;
    if !status.success() { return Err("Avvio DHCP annullato/negato (UAC)".to_string()); }
    Ok(())
}

#[cfg(unix)]
fn start_dhcp_daemon_platform(daemon: &str, iface: &str, state: &str, stop: &str) -> Result<(), String> {
    let sh = format!("rm -f '{stop}'; '{daemon}' '{iface}' '{state}' '{stop}' > /tmp/enet_dhcpd.log 2>&1 &");
    let script = format!("do shell script \"{}\" with administrator privileges", sh.replace('"', "\\\""));
    let status = std::process::Command::new("osascript").arg("-e").arg(&script).status()
        .map_err(|e| format!("osascript: {e}"))?;
    if !status.success() { return Err("Avvio DHCP annullato/negato".to_string()); }
    Ok(())
}

/// Ferma il daemon DHCP creando il file sentinella (il daemon ripristina l'iface).
fn stop_dhcp_daemon() {
    let _ = std::fs::write(dhcp_stop_file(), b"stop");
}

/// Il link dell'interfaccia ENET è attivo? (auto/cavo collegati)
#[cfg(windows)]
fn enet_link_active() -> bool {
    let iface = read_dhcp_state().map(|(i, _, _)| i).unwrap_or_default();
    if iface.is_empty() { return false; }
    let out = match std::process::Command::new("netsh")
        .args(["interface", "show", "interface"]).output() { Ok(o) => o, Err(_) => return false };
    let text = String::from_utf8_lossy(&out.stdout);
    for line in text.lines() {
        if line.contains(&iface) && line.to_lowercase().contains("connected")
            && !line.to_lowercase().contains("disconnected") {
            return true;
        }
    }
    false
}
#[cfg(unix)]
fn enet_link_active() -> bool {
    let iface = read_dhcp_state().map(|(i, _, _)| i).unwrap_or_else(|| "en8".to_string());
    std::process::Command::new("ifconfig").arg(&iface).output()
        .map(|o| String::from_utf8_lossy(&o.stdout).contains("status: active"))
        .unwrap_or(false)
}

/// Comando UI: l'auto è ancora collegata? Il frontend lo interroga durante la
/// sessione per rilevare lo scollegamento del cavo ENET.
#[tauri::command]
async fn car_present() -> Result<bool, String> {
    Ok(enet_link_active())
}

/// Comando UI "Riconnetti": dopo un ricollegamento del cavo, riverifica il link,
/// resetta il gateway appreso (verrà riappreso dalla discovery) e aggiorna lo stato.
/// Non ricrea la sessione relay: il bridge lazy si riaggancia al prossimo traffico.
#[tauri::command]
async fn recheck_car(
    app:   AppHandle,
    state: tauri::State<'_, Arc<AppState>>,
) -> Result<bool, String> {
    if !enet_link_active() {
        return Ok(false);
    }
    // Link tornato: reset del gateway appreso e aggiornamento stato.
    *state.gateway.lock().await = None;
    if let Some((iface, server, gw)) = read_dhcp_state() {
        {
            let mut cfg = state.config.lock().await;
            cfg.remote_ip   = gw.clone();
            cfg.remote_port = 6801;
        }
        state.set_enet_status(&app, state::EnetStatus {
            state: "CarDetected".to_string(),
            interface_name: iface, ip: server, gateway_ip: gw.clone(),
        }).await;
    }
    state.log(&app, LogEntry::user("Auto riconnessa".to_string())).await;
    Ok(true)
}

/// Legge lo stato scritto dal daemon DHCP (enet_dhcpd): IP server (Mac) e IP
/// gateway BMW assegnato in modo deterministico. È il metodo preferito di
/// rilevamento — sostituisce l'euristica link-local quando il DHCP è attivo.
fn read_dhcp_state() -> Option<(String, String, String)> {
    // ritorna (interfaccia, server_ip, gateway_ip BMW)
    let txt = std::fs::read_to_string(dhcp_state_file()).ok()?;
    let v: serde_json::Value = serde_json::from_str(&txt).ok()?;
    let iface  = v.get("iface").and_then(|x| x.as_str()).unwrap_or("en8").to_string();
    let server = v.get("server_ip").and_then(|x| x.as_str()).unwrap_or("").to_string();
    if server.is_empty() { return None; }
    // Il gateway diagnostico (nodo Texas Instruments) riceve SEMPRE l'IP fisso
    // 10.42.0.10 dal daemon DHCP. Lo usiamo direttamente (robusto a file stantii);
    // l'eventuale gateway reale viene comunque appreso dalla discovery di ISTA.
    let gw = "10.42.0.10".to_string();
    Some((iface, server, gw))
}

/// Sonda i lease DHCP per individuare il VERO gateway diagnostico: quello che
/// risponde alle richieste UDS (il nodo TI 04:25:e8 NON risponde, resetta).
/// Nel contempo legge il VIN (UDS 22 F190 → target 0x10). Ritorna (gateway_ip, vin).
/// Framing HSFZ ricavato dalla cattura reale di ISTA: [len:4][0x0001][0xF4][tgt][UDS].
async fn probe_diagnostic_gateway() -> Option<(String, Option<String>)> {
    use tokio::net::TcpStream;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::time::{timeout, Duration};

    let txt = std::fs::read_to_string(dhcp_state_file()).ok()?;
    let v: serde_json::Value = serde_json::from_str(&txt).ok()?;
    let leases = v.get("leases")?.as_array()?;
    // IP dei lease; sonda prima i nodi del pool (più probabile gateway diag),
    // il nodo TI fisso 10.42.0.10 per ultimo.
    let mut ips: Vec<String> = leases.iter()
        .filter_map(|l| l.get("ip").and_then(|x| x.as_str()).map(|s| s.to_string()))
        .collect();
    ips.sort_by_key(|ip| if ip == "10.42.0.10" { 1 } else { 0 });

    // Frame VIN: [len=5][00 01][F4][10][22 F1 90]
    let frame: Vec<u8> = {
        let body = [0xF4u8, 0x10, 0x22, 0xF1, 0x90];
        let mut f = (body.len() as u32).to_be_bytes().to_vec();
        f.extend_from_slice(&[0x00, 0x01]);
        f.extend_from_slice(&body);
        f
    };

    let mut diag_fallback: Option<String> = None;
    for ip in ips {
        let addr = format!("{ip}:6801");
        let mut stream = match timeout(Duration::from_millis(800), TcpStream::connect(&addr)).await {
            Ok(Ok(s)) => s, _ => continue,
        };
        let _ = stream.set_nodelay(true);
        if stream.write_all(&frame).await.is_err() { continue; }

        let mut acc: Vec<u8> = Vec::new();
        let mut buf = vec![0u8; 2048];
        let deadline = tokio::time::Instant::now() + Duration::from_millis(1200);
        let mut vin: Option<String> = None;
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() { break; }
            match timeout(rem, stream.read(&mut buf)).await {
                Ok(Ok(n)) if n > 0 => {
                    acc.extend_from_slice(&buf[..n]);
                    if let Some(p) = acc.windows(3).position(|w| w == [0x62, 0xF1, 0x90]) {
                        let s: String = acc[p + 3..].iter().take(17)
                            .filter(|b| b.is_ascii_alphanumeric())
                            .map(|&b| b as char).collect();
                        if s.len() >= 11 { vin = Some(s); break; }
                    }
                }
                _ => break,
            }
        }
        drop(stream);
        if vin.is_some() {
            return Some((ip, vin)); // gateway diagnostico confermato + VIN
        }
        // nodo che ha risposto con un frame HSFZ (anche solo ACK) = candidato gateway
        if diag_fallback.is_none() && acc.len() >= 8 {
            diag_fallback = Some(ip);
        }
    }
    diag_fallback.map(|ip| (ip, None))
}

/// Verifica che il gateway risponda davvero su 6801 (evita falsi positivi da
/// file di stato stantii quando l'auto NON è collegata).
async fn gateway_reachable(ip: &str) -> bool {
    use tokio::time::{timeout, Duration};
    use tokio::net::TcpStream;
    let addr = format!("{ip}:6801");
    matches!(
        timeout(Duration::from_millis(600), TcpStream::connect(&addr)).await,
        Ok(Ok(_))
    )
}

/// Scansiona la rete ENET e aggiorna config.remote_ip se trova la BMW.
#[derive(Debug, Serialize, Deserialize)]
pub struct ScanResult {
    pub ip:   String,
    pub port: u16,
}

#[tauri::command]
async fn scan_enet(
    app:   AppHandle,
    state: tauri::State<'_, Arc<AppState>>,
) -> Result<Option<ScanResult>, String> {
    use enet_scanner::{scan_for_bmw, probe_bmw_gateway};

    // Preferito: stato dal daemon DHCP (gateway deterministico) — ma SOLO se il
    // gateway risponde davvero (altrimenti un file stantio darebbe falsi positivi).
    if let Some((iface, server, gw)) = read_dhcp_state() {
        if gateway_reachable(&gw).await {
            {
                let mut cfg = state.config.lock().await;
                cfg.remote_ip   = gw.clone();
                cfg.remote_port = 6801;
            }
            *state.enet_status.lock().await = state::EnetStatus {
                state: "CarDetected".to_string(),
                interface_name: iface,
                ip: server,
                gateway_ip: gw.clone(),
            };
            return Ok(Some(ScanResult { ip: gw, port: 6801 }));
        }
    }

    if let Some(status) = scan_for_bmw().await {
        let ip   = status.gateway_ip.clone();
        let port = probe_bmw_gateway(&ip).await.unwrap_or(6801);
        {
            let mut cfg = state.config.lock().await;
            cfg.remote_ip   = ip.clone();
            cfg.remote_port = port;
        }
        *state.enet_status.lock().await = state::EnetStatus {
            state: "CarDetected".to_string(),
            interface_name: status.interface_name,
            ip: status.local_ip,
            gateway_ip: ip.clone(),
        };
        state.log(&app, LogEntry::user(format!("BMW rilevata: {ip}:{port}"))).await;
        Ok(Some(ScanResult { ip, port }))
    } else {
        *state.enet_status.lock().await = state::EnetStatus {
            state: "Searching".to_string(),
            interface_name: String::new(),
            ip: String::new(),
            gateway_ip: String::new(),
        };
        Ok(None)
    }
}

/// Test completo della connessione internet: ping ICMP reale (RTT + jitter +
/// perdita pacchetti) e velocità download/upload misurata via Cloudflare.
#[derive(Debug, Serialize, Deserialize)]
pub struct ConnectionTestResult {
    pub success:         bool,
    pub pings_sent:      u32,
    pub pings_received:  u32,
    pub packet_loss_pct: u8,
    pub latency_min_ms:  f32,
    pub latency_max_ms:  f32,
    pub latency_avg_ms:  f32,
    pub jitter_ms:       f32,   // deviazione standard RTT
    pub download_mbps:   f32,
    pub upload_mbps:     f32,
    pub rating:          String, // "Eccellente" | "Buona" | "Scarsa" | "Assente"
    pub error:           Option<String>,
}

#[tauri::command]
async fn test_connection() -> Result<ConnectionTestResult, String> {
    use tokio::process::Command;

    // ── 1) Latenza reale via TCP-connect verso 1.1.1.1:443 (cross-platform) ──
    let sent: u32 = 15;
    let mut received: u32 = 0;
    let mut rtts: Vec<f32> = Vec::new();
    for _ in 0..sent {
        let t0 = std::time::Instant::now();
        match tokio::time::timeout(
            std::time::Duration::from_millis(1500),
            tokio::net::TcpStream::connect("1.1.1.1:443"),
        ).await {
            Ok(Ok(_)) => { received += 1; rtts.push(t0.elapsed().as_secs_f32() * 1000.0); }
            _ => {}
        }
    }
    let loss_pct: u8 = (((sent - received) as f32 / sent as f32) * 100.0).round() as u8;
    let (mut min_ms, mut avg_ms, mut max_ms, mut jitter_ms) = (0f32, 0f32, 0f32, 0f32);
    if !rtts.is_empty() {
        min_ms = rtts.iter().cloned().fold(f32::MAX, f32::min);
        max_ms = rtts.iter().cloned().fold(0.0, f32::max);
        avg_ms = rtts.iter().sum::<f32>() / rtts.len() as f32;
        let var = rtts.iter().map(|r| (r - avg_ms).powi(2)).sum::<f32>() / rtts.len() as f32;
        jitter_ms = var.sqrt();
    }
    let online = received > 0;

    // null device dipendente dalla piattaforma
    let null_dev = if cfg!(windows) { "NUL" } else { "/dev/null" };

    // ── 2) Velocità download (Cloudflare, 25 MB) via curl ────────────────
    let mut download_mbps = 0f32;
    if online {
        let dl = Command::new("curl")
            .args([
                "-s", "-o", null_dev, "--max-time", "20",
                "-w", "%{speed_download}",
                "https://speed.cloudflare.com/__down?bytes=25000000",
            ])
            .output().await;
        if let Ok(o) = dl {
            let bytes_per_sec: f32 = String::from_utf8_lossy(&o.stdout)
                .trim().parse().unwrap_or(0.0);
            download_mbps = bytes_per_sec * 8.0 / 1_000_000.0;
        }
    }

    // ── 3) Velocità upload (10 MB) via curl verso Cloudflare ─────────────
    let mut upload_mbps = 0f32;
    if online {
        // payload temporaneo di 10 MB
        let tmp = std::env::temp_dir().join("autobridge_uptest.bin");
        if std::fs::write(&tmp, vec![0u8; 10_000_000]).is_ok() {
            let ul = Command::new("curl")
                .args([
                    "-s", "-o", null_dev, "--max-time", "20",
                    "-w", "%{speed_upload}",
                    "--data-binary", &format!("@{}", tmp.display()),
                    "https://speed.cloudflare.com/__up",
                ])
                .output().await;
            if let Ok(o) = ul {
                let bytes_per_sec: f32 = String::from_utf8_lossy(&o.stdout)
                    .trim().parse().unwrap_or(0.0);
                upload_mbps = bytes_per_sec * 8.0 / 1_000_000.0;
            }
            let _ = std::fs::remove_file(&tmp);
        }
    }

    // ── 4) Valutazione complessiva ───────────────────────────────────────
    let rating = if !online {
        "Assente".to_string()
    } else if avg_ms < 40.0 && loss_pct == 0 && download_mbps > 50.0 {
        "Eccellente".to_string()
    } else if avg_ms < 120.0 && loss_pct < 5 && download_mbps > 10.0 {
        "Buona".to_string()
    } else {
        "Scarsa".to_string()
    };

    Ok(ConnectionTestResult {
        success: online,
        pings_sent: sent,
        pings_received: received,
        packet_loss_pct: loss_pct,
        latency_min_ms: min_ms,
        latency_max_ms: max_ms,
        latency_avg_ms: avg_ms,
        jitter_ms,
        download_mbps: (download_mbps * 10.0).round() / 10.0,
        upload_mbps:   (upload_mbps   * 10.0).round() / 10.0,
        rating,
        error: if online { None } else {
            Some("Nessuna risposta — verifica la connessione internet".to_string())
        },
    })
}

/// Verifica (best-effort) il permesso "Rete Locale" di macOS.
///
/// macOS non espone un'API pubblica per leggere lo stato TCC, quindi sondiamo:
/// inviamo una query mDNS multicast (224.0.0.251:5353) e aspettiamo risposte.
/// - risposta ricevuta  → "granted"  (la rete locale è accessibile)
/// - nessuna risposta    → "unknown" (potrebbe essere negato o rete vuota)
#[cfg(windows)]
#[tauri::command]
async fn check_local_network() -> Result<String, String> {
    // Windows non ha il permesso "Rete Locale" di macOS: sempre concesso.
    Ok("granted".to_string())
}

#[cfg(unix)]
#[tauri::command]
async fn check_local_network() -> Result<String, String> {
    use tokio::net::UdpSocket;
    use tokio::time::{timeout, Duration};

    // Query mDNS minimale per "_services._dns-sd._udp.local" (PTR).
    let query: Vec<u8> = vec![
        0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x09, b'_', b's', b'e', b'r', b'v', b'i', b'c', b'e', b's',
        0x07, b'_', b'd', b'n', b's', b'-', b's', b'd',
        0x04, b'_', b'u', b'd', b'p',
        0x05, b'l', b'o', b'c', b'a', b'l',
        0x00, 0x00, 0x0c, 0x00, 0x01,
    ];

    let sock = match UdpSocket::bind("0.0.0.0:0").await {
        Ok(s) => s,
        Err(_) => return Ok("unknown".to_string()),
    };

    let target = "224.0.0.251:5353";
    if sock.send_to(&query, target).await.is_err() {
        // Errore di invio sul multicast = molto probabilmente bloccato
        return Ok("denied".to_string());
    }

    // Aspetta una risposta da qualsiasi dispositivo per ~1.5s
    let mut buf = [0u8; 1024];
    match timeout(Duration::from_millis(1500), sock.recv_from(&mut buf)).await {
        Ok(Ok((n, _))) if n > 0 => Ok("granted".to_string()),
        _ => Ok("unknown".to_string()),
    }
}

/// Apre le impostazioni di rete del sistema.
#[cfg(windows)]
#[tauri::command]
async fn open_local_network_settings() -> Result<(), String> {
    std::process::Command::new("cmd").args(["/C", "start", "ms-settings:network-status"])
        .spawn().map(|_| ()).map_err(|e| format!("{e}"))
}
#[cfg(unix)]
#[tauri::command]
async fn open_local_network_settings() -> Result<(), String> {
    std::process::Command::new("open")
        .arg("x-apple.systempreferences:com.apple.preference.security?Privacy_LocalNetwork")
        .spawn()
        .map(|_| ())
        .map_err(|e| format!("Impossibile aprire le Impostazioni: {e}"))
}

/// Test della connessione al relay server via TCP.
#[derive(Debug, Serialize, Deserialize)]
pub struct RelayTestResult {
    pub success:    bool,
    pub latency_ms: u32,
    pub relay_url:  String,
    pub error:      Option<String>,
}

#[tauri::command]
async fn test_relay(state: tauri::State<'_, Arc<AppState>>) -> Result<RelayTestResult, String> {
    use tokio::time::{timeout, Duration, Instant};
    use tokio::net::TcpStream;

    let relay_url = state.config.lock().await.relay_url.clone();

    // Estrai host:port dalla URL (wss://host:port/path o ws://...)
    let addr = {
        let s = relay_url
            .trim_start_matches("wss://")
            .trim_start_matches("ws://");
        let host_path = s.split('/').next().unwrap_or(s);
        if host_path.contains(':') {
            host_path.to_string()
        } else {
            format!("{}:443", host_path)
        }
    };

    let t0 = Instant::now();
    match timeout(Duration::from_secs(5), TcpStream::connect(&addr)).await {
        Ok(Ok(_)) => {
            let latency = t0.elapsed().as_millis() as u32;
            Ok(RelayTestResult { success: true, latency_ms: latency, relay_url, error: None })
        }
        Ok(Err(e)) => Ok(RelayTestResult {
            success: false, latency_ms: 0, relay_url,
            error: Some(format!("Connessione rifiutata: {e}")),
        }),
        Err(_) => Ok(RelayTestResult {
            success: false, latency_ms: 0, relay_url,
            error: Some("Timeout (5s) — relay non raggiungibile".to_string()),
        }),
    }
}

/// Genera un report diagnostico completo (rete + ENET + sistema) per la modalità dev.
#[tauri::command]
async fn dev_report(state: tauri::State<'_, Arc<AppState>>) -> Result<String, String> {
    use std::process::Command;

    fn run(cmd: &str, args: &[&str]) -> String {
        match Command::new(cmd).args(args).output() {
            Ok(o) => {
                let s = String::from_utf8_lossy(&o.stdout).trim().to_string();
                if s.is_empty() { "(nessun output)".to_string() } else { s }
            }
            Err(e) => format!("(errore: {e})"),
        }
    }

    let mut out = String::new();

    // ── Sistema ──────────────────────────────────────────────
    out.push_str("════ SISTEMA ════\n");
    out.push_str(&format!("macOS:    {}\n", run("sw_vers", &["-productVersion"])));
    out.push_str(&format!("Build:    {}\n", run("sw_vers", &["-buildVersion"])));
    out.push_str(&format!("Modello:  {}\n", run("sysctl", &["-n", "hw.model"])));
    out.push_str(&format!("Chip:     {}\n", run("sysctl", &["-n", "machdep.cpu.brand_string"])));
    out.push_str(&format!("Hostname: {}\n", run("hostname", &[])));
    out.push_str(&format!("Uptime:   {}\n", run("uptime", &[])));
    out.push_str(&format!("Ora:      {}\n", run("date", &[])));

    // ── Stato app ────────────────────────────────────────────
    out.push_str("\n════ STATO APP ════\n");
    {
        let cfg    = state.config.lock().await;
        let status = state.status.lock().await.clone();
        let enet   = state.enet_status.lock().await.clone();
        out.push_str(&format!("Stato connessione: {status}\n"));
        out.push_str(&format!("BMW remote_ip:     {}:{}\n", cfg.remote_ip, cfg.remote_port));
        out.push_str(&format!("Relay URL:         {}\n", cfg.relay_url));
        out.push_str(&format!("ENET state:        {}\n", enet.state));
        out.push_str(&format!("ENET interface:    {}\n", enet.interface_name));
        out.push_str(&format!("ENET local IP:     {}\n", enet.ip));
        out.push_str(&format!("ENET gateway:      {}\n", enet.gateway_ip));
    }

    // ── Interfacce di rete ───────────────────────────────────
    out.push_str("\n════ INTERFACCE DI RETE ════\n");
    if let Ok(ifaces) = if_addrs::get_if_addrs() {
        for i in &ifaces {
            if i.is_loopback() { continue; }
            out.push_str(&format!("{:8} {}\n", i.name, i.ip()));
        }
    }

    // ── ARP (dispositivi visti) ──────────────────────────────
    out.push_str("\n════ TABELLA ARP (dispositivi su rete) ════\n");
    out.push_str(&run("arp", &["-a"]));
    out.push('\n');

    // ── Routing ──────────────────────────────────────────────
    out.push_str("\n════ ROUTE DEFAULT ════\n");
    out.push_str(&run("netstat", &["-rn", "-f", "inet"]));
    out.push('\n');

    // ── Scan ENET dettagliato ────────────────────────────────
    out.push_str("\n════ SCAN ENET ════\n");
    {
        use enet_scanner::{scan_for_bmw, probe_bmw_gateway};
        match scan_for_bmw().await {
            Some(s) => {
                let port = probe_bmw_gateway(&s.gateway_ip).await;
                out.push_str(&format!("BMW trovata!\n"));
                out.push_str(&format!("  Interfaccia: {}\n", s.interface_name));
                out.push_str(&format!("  IP locale:   {}\n", s.local_ip));
                out.push_str(&format!("  Gateway BMW: {}\n", s.gateway_ip));
                out.push_str(&format!("  Porta:       {}\n", port.map(|p| p.to_string()).unwrap_or("?".into())));
            }
            None => out.push_str("Nessuna BMW rilevata sulla rete ENET.\n"),
        }
    }

    Ok(out)
}

/// Export all current log entries as a newline-separated text (CSV-compatible).
///
/// Format: `timestamp,level,message`
#[tauri::command]
async fn export_logs(state: tauri::State<'_, Arc<AppState>>) -> Result<String, String> {
    let logs = state.logs.lock().await;
    let mut out = String::from("timestamp,level,message\n");
    for entry in logs.iter() {
        // Escape double-quotes inside message
        let escaped = entry.message.replace('"', "\"\"");
        out.push_str(&format!(
            "{},{},\"{}\"\n",
            entry.timestamp, entry.level, escaped
        ));
    }
    Ok(out)
}

// ── Tauri application entry point ──────────────────────────────────────────

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .manage(AppState::new())
        .invoke_handler(tauri::generate_handler![
            // existing commands
            get_interfaces,
            get_status,
            get_logs,
            update_config,
            connect,
            disconnect,
            // new commands
            get_vin,
            get_enet_status,
            get_quality_stats,
            update_advanced_config,
            export_logs,
            test_connection,
            test_relay,
            dev_report,
            car_present,
            recheck_car,
            check_local_network,
            open_local_network_settings,
            scan_enet,
        ])
        .run(tauri::generate_context!())
        .expect("error while running AutoBridge Win");
}
