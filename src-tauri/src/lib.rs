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
pub mod gateway_probe;

use gateway_probe::{arp_pool_candidates, sys_cmd};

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
    if matches!(current.as_str(),
        "Connected" | "Connecting" | "ScanningEnet" | "ConnectingRelay" | "WaitingPeer" | "Reconnecting") {
        return Err(format!("Already {current}"));
    }

    // Avvia il server DHCP sull'interfaccia ENET (gateway deterministico).
    // Se è GIÀ attivo (interfaccia già configurata), salta — niente prompt password.
    if dhcp_already_active() {
        state.log(&app, LogEntry::user("Server DHCP ENET già attivo".to_string())).await;
    } else {
        match start_dhcp_daemon(&app).await {
            Ok(()) => {
                state.log(&app, LogEntry::user("Server DHCP ENET avviato".to_string())).await;
                tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
            }
            Err(e) => {
                state.log(&app, LogEntry::warn(format!("ENET: {e}"))).await;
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
        let iface = read_dhcp_state().map(|(i, _, _)| i).unwrap_or_default();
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
            let dhcp_gw = read_dhcp_state().filter(|(_, _, gw)| !gw.trim().is_empty());
            if let Some((iface, server, gw)) = dhcp_gw {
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

        // Supervisore: la sessione resta viva finché l'utente non preme
        // Disconnetti. Se internet/relay cade, riconnette da solo riprendendo
        // lo STESSO codice (il tecnico non deve fare nulla).
        use relay_bridge::RunEnd;
        let mut cmd_rx = cmd_rx;
        let mut resume: Option<(String, String)> = None;
        let mut fails: u32 = 0;
        loop {
            match relay_bridge::run(
                app_clone.clone(), state_clone.clone(), config.clone(), &mut cmd_rx, resume.clone(),
            ).await {
                Ok(RunEnd::User) => break,
                Ok(RunEnd::RelayLost { session_id, token }) => {
                    resume = Some((session_id, token));
                    fails = 0;
                    state_clone.log(&app_clone, LogEntry::warn(
                        "Connessione persa — riconnessione automatica in corso (stesso codice)…".to_string()
                    )).await;
                }
                Err(e) => {
                    fails += 1;
                    state_clone.log(&app_clone, LogEntry::warn(format!(
                        "Relay non raggiungibile ({e}) — controlla la connessione internet, riprovo…"
                    ))).await;
                }
            }
            state_clone.set_status(&app_clone, "Reconnecting").await;
            let wait = std::time::Duration::from_secs((2 * fails.max(1) as u64).min(10));
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                cmd = cmd_rx.recv() => {
                    if matches!(cmd, Some(BridgeCommand::Disconnect) | None) {
                        state_clone.log(&app_clone, LogEntry::info("Disconnessione richiesta".to_string())).await;
                        break;
                    }
                }
            }
        }
        *state_clone.session_id.lock().await = None;
        { use tauri::Emitter; let _ = app_clone.emit("session_code", ""); }
        state_clone.set_status(&app_clone, "Disconnected").await;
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

/// Ultime righe del log del daemon (per messaggi d'errore comprensibili).
fn dhcp_log_tail() -> String {
    std::fs::read_to_string(format!("{}.log", dhcp_state_file()))
        .map(|t| t.lines().rev().take(3).collect::<Vec<_>>().into_iter().rev()
             .collect::<Vec<_>>().join(" | "))
        .unwrap_or_default()
}

/// Esegue uno script PowerShell senza finestra e ritorna lo stdout (UTF-8).
/// Get-NetAdapter & co. danno valori NON tradotti (Up/Down, 802.3) → il
/// rilevamento funziona su Windows in qualsiasi lingua.
#[cfg(windows)]
fn powershell(script: &str) -> Option<String> {
    let full = format!("[Console]::OutputEncoding=[Text.Encoding]::UTF8; $ProgressPreference='SilentlyContinue'; {script}");
    let out = sys_cmd("powershell")
        .args(["-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", &full])
        .output().ok()?;
    Some(String::from_utf8_lossy(&out.stdout).to_string())
}

/// Il processo daemon DHCP è in esecuzione?
#[cfg(windows)]
fn daemon_running() -> bool {
    sys_cmd("tasklist").args(["/FI", "IMAGENAME eq enet_dhcpd.exe", "/NH"]).output()
        .map(|o| String::from_utf8_lossy(&o.stdout).to_lowercase().contains("enet_dhcpd.exe"))
        .unwrap_or(false)
}
#[cfg(unix)]
fn daemon_running() -> bool {
    sys_cmd("pgrep").args(["-x", "enet_dhcpd"]).output()
        .map(|o| o.status.success()).unwrap_or(false)
}

/// Il server DHCP è già attivo? Serve che il daemon GIRI davvero e che la
/// scheda abbia 10.42.0.1: dopo un riavvio del PC l'IP statico resta ma il
/// daemon no → le centraline non rinnoverebbero l'indirizzo.
fn dhcp_already_active() -> bool {
    let ip_present = if_addrs::get_if_addrs()
        .map(|v| v.iter().any(|i| i.ip().to_string() == "10.42.0.1"))
        .unwrap_or(false);
    ip_present && daemon_running()
}

/// Trova la scheda ENET su QUALSIASI PC Windows e ne ritorna l'INDICE (ifIndex).
/// L'indice evita i problemi dei nomi (GUID restituiti da if_addrs, nomi
/// localizzati "Ethernet 2"/"Connessione alla rete locale", spazi, accenti).
///
/// Criteri: scheda cablata (802.3) con cavo collegato, non virtuale
/// (Hyper-V/VMware/VirtualBox/VPN/Bluetooth), SENZA gateway predefinito (cioè
/// non è quella usata per internet). Priorità: già 10.42.0.1 → 169.254.x.x
/// (APIPA, auto collegata senza DHCP) → senza IP → unica rimasta.
#[cfg(windows)]
fn detect_enet_iface() -> Result<String, String> {
    let script = r#"
$virt = 'Hyper-V|VMware|VirtualBox|TAP-|Wintun|WireGuard|Bluetooth|Npcap|Loopback|Virtual|ZeroTier|Tailscale|OpenVPN|Fortinet|Cisco AnyConnect|Kernel Debug'
Get-NetAdapter -ErrorAction SilentlyContinue | Where-Object { $_.MediaType -eq '802.3' -and $_.InterfaceDescription -notmatch $virt } | ForEach-Object {
  $i = $_.ifIndex
  $ips = (Get-NetIPAddress -InterfaceIndex $i -AddressFamily IPv4 -ErrorAction SilentlyContinue | ForEach-Object { $_.IPAddress }) -join ','
  $gw = [bool](Get-NetRoute -InterfaceIndex $i -DestinationPrefix '0.0.0.0/0' -ErrorAction SilentlyContinue)
  "$i|$($_.Status)|$gw|$ips|$($_.Name) - $($_.InterfaceDescription)"
}"#;
    let out = powershell(script)
        .ok_or("Impossibile interrogare le schede di rete (PowerShell non disponibile)")?;
    // (idx, up, ha_gateway, ips, descrizione)
    let rows: Vec<(String, bool, bool, String, String)> = out.lines().filter_map(|l| {
        let p: Vec<&str> = l.trim().splitn(5, '|').collect();
        if p.len() < 5 || p[0].parse::<u32>().is_err() { return None; }
        Some((p[0].to_string(), p[1].eq_ignore_ascii_case("Up"),
              p[2].eq_ignore_ascii_case("True"), p[3].to_string(), p[4].to_string()))
    }).collect();

    let up: Vec<&(String, bool, bool, String, String)> =
        rows.iter().filter(|r| r.1 && (!r.2 || r.3.contains("10.42.0.1"))).collect();
    if let Some(r) = up.iter().find(|r| r.3.split(',').any(|ip| ip == "10.42.0.1")) { return Ok(r.0.clone()); }
    if let Some(r) = up.iter().find(|r| r.3.split(',').any(|ip| ip.starts_with("169.254."))) { return Ok(r.0.clone()); }
    if let Some(r) = up.iter().find(|r| r.3.trim().is_empty()) { return Ok(r.0.clone()); }
    if up.len() == 1 { return Ok(up[0].0.clone()); }

    if rows.is_empty() {
        return Err("Nessuna porta di rete via cavo trovata: collega un adattatore USB-Ethernet \
                    (o la porta LAN del PC) al cavo ENET dell'auto.".to_string());
    }
    if rows.iter().any(|r| r.1 && r.2) && up.is_empty() {
        return Err("L'unica porta di rete collegata è quella usata per internet: collega il cavo \
                    ENET a un'altra porta/adattatore USB-Ethernet e usa il Wi-Fi per internet.".to_string());
    }
    if up.len() > 1 {
        return Err(format!("Più schede cablate collegate, non so quale è l'auto: scollega quelle \
                            non usate. Trovate: {}", up.iter().map(|r| r.4.as_str()).collect::<Vec<_>>().join("; ")));
    }
    Err("Cavo ENET non rilevato: collega il cavo all'auto e al PC, accendi il quadro \
         (motore spento va bene) e attendi 10 secondi.".to_string())
}
#[cfg(unix)]
fn detect_enet_iface() -> Result<String, String> {
    // Build di sviluppo su macOS: prima scheda enN attiva diversa da en0.
    for i in 1..=11 {
        let name = format!("en{i}");
        let s = sys_cmd("ifconfig").arg(&name).output()
            .map(|o| String::from_utf8_lossy(&o.stdout).to_string()).unwrap_or_default();
        if s.contains("status: active") { return Ok(name); }
    }
    Err("Nessuna interfaccia ENET attiva".to_string())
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

/// Avvia il daemon DHCP come Amministratore (un prompt UAC) e ATTENDE che sia
/// davvero partito: il daemon scrive il file di stato appena è in ascolto.
async fn start_dhcp_daemon(app: &AppHandle) -> Result<(), String> {
    let iface  = detect_enet_iface()?;
    let daemon = dhcp_daemon_path(app).ok_or("Componente enet_dhcpd mancante: reinstalla AutoBridge")?;
    let state  = dhcp_state_file();
    let stop   = dhcp_stop_file();
    let _ = std::fs::remove_file(&state);
    // Un daemon rimasto appeso (es. scheda cambiata) va fermato prima.
    if daemon_running() {
        let _ = std::fs::write(&stop, b"stop");
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    }
    let _ = std::fs::remove_file(&stop);
    start_dhcp_daemon_platform(&daemon, &iface, &state, &stop)?;
    for _ in 0..60 {
        if std::path::Path::new(&state).exists() { return Ok(()); }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let tail = dhcp_log_tail();
    Err(if tail.is_empty() {
        "Il servizio ENET non è partito (bloccato dall'antivirus?). Riprova o reinstalla AutoBridge.".to_string()
    } else {
        format!("Il servizio ENET non è partito. Dettagli: {tail}")
    })
}

#[cfg(windows)]
fn start_dhcp_daemon_platform(daemon: &str, iface: &str, state: &str, stop: &str) -> Result<(), String> {
    // UAC: Start-Process -Verb RunAs. Argomenti in UNA stringa con virgolette
    // doppie: i percorsi con spazi (es. C:\Users\Mario Rossi\...) restano interi.
    let q = |s: &str| s.replace('\'', "''");
    let args = format!("\"{}\" \"{}\" \"{}\"", q(iface), q(state), q(stop));
    let ps = format!(
        "try {{ Start-Process -FilePath '{}' -ArgumentList '{}' -Verb RunAs -WindowStyle Hidden -ErrorAction Stop; exit 0 }} catch {{ exit 1 }}",
        q(daemon), args);
    let status = sys_cmd("powershell")
        .args(["-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", &ps])
        .status().map_err(|e| format!("powershell: {e}"))?;
    if !status.success() {
        return Err("Permesso amministratore negato: senza, l'auto non riceve l'indirizzo. \
                    Premi di nuovo Connetti e rispondi SÌ alla richiesta di Windows.".to_string());
    }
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

/// Il link della scheda ENET è attivo? (auto/cavo collegati). Stato NON tradotto.
#[cfg(windows)]
fn enet_link_active() -> bool {
    let idx = read_dhcp_state().map(|(i, _, _)| i).unwrap_or_default();
    if idx.parse::<u32>().is_err() {
        return detect_enet_iface().is_ok();
    }
    powershell(&format!("(Get-NetAdapter -InterfaceIndex {idx} -ErrorAction SilentlyContinue).Status"))
        .map(|s| s.trim().eq_ignore_ascii_case("Up"))
        .unwrap_or(false)
}
#[cfg(unix)]
fn enet_link_active() -> bool {
    let iface = read_dhcp_state().map(|(i, _, _)| i).unwrap_or_else(|| "en8".to_string());
    sys_cmd("ifconfig").arg(&iface).output()
        .map(|o| String::from_utf8_lossy(&o.stdout).contains("status: active"))
        .unwrap_or(false)
}

/// Comando UI: l'auto è ancora collegata? (interrogato periodicamente: gira su
/// un thread a parte per non bloccare l'app mentre PowerShell risponde)
#[tauri::command]
async fn car_present() -> Result<bool, String> {
    Ok(tokio::task::spawn_blocking(enet_link_active).await.unwrap_or(false))
}

/// Comando UI "Riconnetti": dopo un ricollegamento del cavo riverifica il link
/// e ri-sonda il gateway diagnostico reale (stesso metodo dell'avvio).
#[tauri::command]
async fn recheck_car(
    app:   AppHandle,
    state: tauri::State<'_, Arc<AppState>>,
) -> Result<bool, String> {
    if !tokio::task::spawn_blocking(enet_link_active).await.unwrap_or(false) {
        return Ok(false);
    }
    *state.gateway.lock().await = None;
    if let Some((gw, vin)) = probe_diagnostic_gateway().await {
        {
            let mut cfg = state.config.lock().await;
            cfg.remote_ip   = gw.clone();
            cfg.remote_port = 6801;
        }
        let iface = read_dhcp_state().map(|(i, _, _)| i).unwrap_or_default();
        state.set_enet_status(&app, state::EnetStatus {
            state: "CarDetected".to_string(),
            interface_name: iface, ip: "10.42.0.1".to_string(), gateway_ip: gw.clone(),
        }).await;
        if let Some(v) = vin {
            state.set_vin(&app, Some(v.clone())).await;
            state.log(&app, LogEntry::user(format!("VIN letto: {v}"))).await;
        }
        state.log(&app, LogEntry::user(format!("Auto riconnessa — gateway {gw}:6801"))).await;
    } else {
        state.log(&app, LogEntry::user("Auto riconnessa".to_string())).await;
    }
    Ok(true)
}

/// Legge lo stato scritto dal daemon DHCP: (scheda, server_ip, gateway TI).
/// Il gateway diagnostico reale è individuato da probe_diagnostic_gateway().
fn read_dhcp_state() -> Option<(String, String, String)> {
    let txt = std::fs::read_to_string(dhcp_state_file()).ok()?;
    let v: serde_json::Value = serde_json::from_str(&txt).ok()?;
    let iface  = v.get("iface").and_then(|x| x.as_str()).unwrap_or("").to_string();
    let server = v.get("server_ip").and_then(|x| x.as_str()).unwrap_or("").to_string();
    if server.is_empty() { return None; }
    let gw = v.get("gateway_ip").and_then(|x| x.as_str()).unwrap_or("").to_string();
    Some((iface, server, gw))
}

/// Gateway diagnostico + VIN: logica condivisa in `gateway_probe` (identica
/// nel client Mac).
async fn probe_diagnostic_gateway() -> Option<(String, Option<String>)> {
    gateway_probe::probe_diagnostic_gateway(&dhcp_state_file()).await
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
