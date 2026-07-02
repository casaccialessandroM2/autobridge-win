//! Connection Manager — orchestratore centrale del flusso AutoBridge Mac.
//!
//! Coordina in sequenza:
//!   1. ENET scan (trova la BMW sulla rete locale)
//!   2. Lettura VIN via DoIP
//!   3. Routing Activation con l'ECU BMW
//!   4. Apertura WebSocket tunnel locale (porta configurabile, default 8765)
//!   5. Connessione al relay server
//!   6. Attesa peer Windows
//!   7. Forwarding bidirezionale: BMW ECU ↔ relay ↔ Windows

use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter};
use tokio::sync::mpsc;
use tokio::time::sleep;

use crate::state::{AppState, LogEntry};

// ── Tipi pubblici ──────────────────────────────────────────────────────────

/// Fase corrente del processo di connessione.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConnectionStep {
    Idle,
    ScanningEnet,
    ConnectingDoip,
    ReadingVin,
    ConnectingRelay,
    WaitingPeer,
    Connected,
    Disconnecting,
}

impl std::fmt::Display for ConnectionStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            ConnectionStep::Idle             => "Disconnected",
            ConnectionStep::ScanningEnet     => "ScanningEnet",
            ConnectionStep::ConnectingDoip   => "ConnectingDoip",
            ConnectionStep::ReadingVin       => "ReadingVin",
            ConnectionStep::ConnectingRelay  => "ConnectingRelay",
            ConnectionStep::WaitingPeer      => "WaitingPeer",
            ConnectionStep::Connected        => "Connected",
            ConnectionStep::Disconnecting    => "Disconnecting",
        };
        write!(f, "{s}")
    }
}

/// Comandi che il frontend può inviare al manager.
#[derive(Debug)]
pub enum ManagerCommand {
    Connect,
    Disconnect,
}

// ── Payload degli eventi Tauri ─────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnetStatusEvent {
    pub state:     String,
    pub interface: String,
    pub ip:        String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityStats {
    pub latency_ms:    f64,
    pub packets_sent:  u64,
    pub packets_recv:  u64,
    pub errors:        u64,
}

impl Default for QualityStats {
    fn default() -> Self {
        Self {
            latency_ms:   0.0,
            packets_sent: 0,
            packets_recv: 0,
            errors:       0,
        }
    }
}

// ── ConnectionManager ──────────────────────────────────────────────────────

pub struct ConnectionManager {
    state: Arc<AppState>,
    app:   AppHandle,
}

impl ConnectionManager {
    pub fn new(state: Arc<AppState>, app: AppHandle) -> Self {
        Self { state, app }
    }

    // ── Helper: emissione eventi ───────────────────────────────────────────

    fn emit_enet_status(&self, state: &str, interface: &str, ip: &str) {
        let _ = self.app.emit("enet_status", EnetStatusEvent {
            state:     state.to_string(),
            interface: interface.to_string(),
            ip:        ip.to_string(),
        });
    }

    fn emit_vin(&self, vin: &str) {
        let _ = self.app.emit("vin_detected", vin);
    }

    fn emit_connection_status(&self, status: &str) {
        let _ = self.app.emit("connection_status", status);
    }

    fn emit_quality_stats(&self, stats: &QualityStats) {
        let _ = self.app.emit("quality_stats", stats);
    }

    fn emit_session_id(&self, session_id: &str) {
        // Non mostrato all'utente — solo per debug avanzato
        let _ = self.app.emit("session_id", session_id);
    }

    async fn log_info(&self, msg: impl Into<String>) {
        let entry = LogEntry::info(msg);
        self.state.log(&self.app, entry).await;
    }

    async fn log_warn(&self, msg: impl Into<String>) {
        let entry = LogEntry::warn(msg);
        self.state.log(&self.app, entry).await;
    }

    async fn log_error(&self, msg: impl Into<String>) {
        let entry = LogEntry::error(msg);
        self.state.log(&self.app, entry).await;
    }

    // ── Loop principale ────────────────────────────────────────────────────

    /// Avvia il manager. Blocca finché non riceve `Disconnect` o si verifica
    /// un errore irrecuperabile.
    pub async fn run(self, mut cmd_rx: mpsc::Receiver<ManagerCommand>) -> Result<(), String> {
        self.log_info("ConnectionManager avviato").await;

        loop {
            // Attendi il comando Connect (o esci se il canale è chiuso)
            let cmd = cmd_rx.recv().await;
            match cmd {
                None => {
                    self.log_info("Canale comandi chiuso — ConnectionManager terminato").await;
                    return Ok(());
                }
                Some(ManagerCommand::Disconnect) => {
                    // Già disconnessi, ignora
                    continue;
                }
                Some(ManagerCommand::Connect) => {
                    self.log_info("Ricevuto comando Connect — avvio sequenza").await;
                }
            }

            // Esegui la sequenza di connessione; passa cmd_rx mutabilmente
            // in modo che Disconnect possa interrompere ogni fase.
            let result = self.run_connection_sequence(&mut cmd_rx).await;

            // Ripristina stato Idle
            self.emit_connection_status("Disconnected");
            self.emit_enet_status("Idle", "", "");
            self.state.set_status(&self.app, "Disconnected").await;

            match result {
                Ok(()) => {
                    self.log_info("Sessione terminata normalmente").await;
                }
                Err(e) => {
                    self.log_error(format!("Sessione terminata con errore: {e}")).await;
                }
            }
        }
    }

    // ── Sequenza completa di connessione ───────────────────────────────────

    async fn run_connection_sequence(
        &self,
        cmd_rx: &mut mpsc::Receiver<ManagerCommand>,
    ) -> Result<(), String> {
        // ── Fase 1: ENET scan ──────────────────────────────────────────────
        let (bmw_ip, iface_name) = self.phase_enet_scan(cmd_rx).await?;

        // ── Fase 2: Connessione DoIP ───────────────────────────────────────
        self.phase_connect_doip(&bmw_ip, cmd_rx).await?;

        // ── Fase 3: Lettura VIN ────────────────────────────────────────────
        let vin = self.phase_read_vin(&bmw_ip, cmd_rx).await?;
        self.log_info(format!("VIN letto: {vin}")).await;

        // ── Fase 4: WebSocket tunnel locale ───────────────────────────────
        let local_ws_port = {
            let cfg = self.state.config.lock().await;
            cfg.local_ws_port
        };
        self.phase_open_local_ws_tunnel(local_ws_port, cmd_rx).await?;

        // ── Fase 5: Connessione relay ──────────────────────────────────────
        let relay_url = self.relay_url().await;
        let session_id = self.phase_connect_relay(&relay_url, cmd_rx).await?;
        self.emit_session_id(&session_id);

        // ── Fase 6: Attesa peer Windows ────────────────────────────────────
        self.phase_wait_peer(cmd_rx).await?;

        // ── Fase 7: Forwarding bidirezionale ──────────────────────────────
        self.phase_forwarding(&bmw_ip, &iface_name, cmd_rx).await?;

        Ok(())
    }

    // ── Fase 1 — ENET scan ─────────────────────────────────────────────────

    async fn phase_enet_scan(
        &self,
        cmd_rx: &mut mpsc::Receiver<ManagerCommand>,
    ) -> Result<(String, String), String> {
        self.emit_connection_status("ScanningEnet");
        self.state.set_status(&self.app, "ScanningEnet").await;
        self.log_info("Fase 1: avvio scansione ENET per BMW…").await;

        let iface_name = {
            let cfg = self.state.config.lock().await;
            cfg.interface_name.clone()
        };

        loop {
            // Controlla se arriva Disconnect prima di ogni tentativo
            if let Ok(cmd) = cmd_rx.try_recv() {
                if let ManagerCommand::Disconnect = cmd {
                    self.log_info("Disconnessione richiesta durante ENET scan").await;
                    return Err("Disconnessione richiesta".into());
                }
            }

            self.emit_enet_status("Scanning", &iface_name, "");
            self.log_info(format!("Scansione ENET su interfaccia '{iface_name}'…")).await;

            // TODO: implementare enet_scanner::scan_for_bmw(&iface_name)
            // Stub: simula scan fallito per 3 tentativi poi successo
            // In produzione:
            //   match enet_scanner::scan_for_bmw(&iface_name).await {
            //       Ok(Some(info)) => { ... return Ok((info.ip, iface_name)); }
            //       Ok(None)       => { /* continua */ }
            //       Err(e)         => { self.log_warn(...).await; }
            //   }

            self.log_warn("TODO: enet_scanner::scan_for_bmw() non ancora implementato — stub attivo").await;

            // Stub: usa l'IP configurato se disponibile
            let configured_ip = {
                let cfg = self.state.config.lock().await;
                cfg.remote_ip.clone()
            };

            if !configured_ip.is_empty() {
                self.log_info(format!("BMW trovata (stub) a {configured_ip}")).await;
                self.emit_enet_status("Found", &iface_name, &configured_ip);
                return Ok((configured_ip, iface_name));
            }

            // Attendi 3 secondi prima del prossimo tentativo
            tokio::select! {
                _ = sleep(Duration::from_secs(3)) => {}
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(ManagerCommand::Disconnect) | None => {
                            self.log_info("Disconnessione richiesta durante attesa ENET scan").await;
                            return Err("Disconnessione richiesta".into());
                        }
                        Some(ManagerCommand::Connect) => {}
                    }
                }
            }
        }
    }

    // ── Fase 2 — Connessione DoIP ──────────────────────────────────────────

    async fn phase_connect_doip(
        &self,
        bmw_ip: &str,
        cmd_rx: &mut mpsc::Receiver<ManagerCommand>,
    ) -> Result<(), String> {
        self.emit_connection_status("ConnectingDoip");
        self.state.set_status(&self.app, "ConnectingDoip").await;
        self.log_info(format!("Fase 2: connessione DoIP a {bmw_ip}…")).await;

        // TODO: implementare routing activation DoIP
        // In produzione:
        //   let port = { cfg.remote_port };
        //   doip::connect_and_activate(bmw_ip, port, src_addr, tgt_addr).await?;

        self.log_warn("TODO: DoIP routing activation non ancora implementato — stub").await;

        tokio::select! {
            _ = sleep(Duration::from_millis(200)) => {}
            cmd = cmd_rx.recv() => {
                if matches!(cmd, Some(ManagerCommand::Disconnect) | None) {
                    return Err("Disconnessione richiesta".into());
                }
            }
        }

        self.log_info("DoIP routing activation completata (stub)").await;
        Ok(())
    }

    // ── Fase 3 — Lettura VIN ───────────────────────────────────────────────

    async fn phase_read_vin(
        &self,
        bmw_ip: &str,
        cmd_rx: &mut mpsc::Receiver<ManagerCommand>,
    ) -> Result<String, String> {
        self.emit_connection_status("ReadingVin");
        self.state.set_status(&self.app, "ReadingVin").await;
        self.log_info(format!("Fase 3: lettura VIN da {bmw_ip}…")).await;

        // TODO: implementare vin_reader::VinReader::new(bmw_ip).read().await
        // In produzione:
        //   let reader = vin_reader::VinReader::new(bmw_ip, port, src_addr, tgt_addr);
        //   let vin = reader.read().await?;

        self.log_warn("TODO: vin_reader::VinReader non ancora implementato — stub").await;

        tokio::select! {
            _ = sleep(Duration::from_millis(200)) => {}
            cmd = cmd_rx.recv() => {
                if matches!(cmd, Some(ManagerCommand::Disconnect) | None) {
                    return Err("Disconnessione richiesta".into());
                }
            }
        }

        let stub_vin = "WBA00000000000000".to_string();
        self.emit_vin(&stub_vin);
        Ok(stub_vin)
    }

    // ── Fase 4 — WebSocket tunnel locale ───────────────────────────────────

    async fn phase_open_local_ws_tunnel(
        &self,
        port: u16,
        cmd_rx: &mut mpsc::Receiver<ManagerCommand>,
    ) -> Result<(), String> {
        self.log_info(format!("Fase 4: apertura WebSocket tunnel locale su porta {port}…")).await;

        // TODO: avviare il listener WebSocket locale su 0.0.0.0:{port}
        // In produzione si userebbe crate::tunnel o tokio_tungstenite.
        // Il tunnel accetta connessioni dal client Windows locale (AutoBridge Win).

        self.log_warn("TODO: WebSocket tunnel locale non ancora implementato — stub").await;

        tokio::select! {
            _ = sleep(Duration::from_millis(100)) => {}
            cmd = cmd_rx.recv() => {
                if matches!(cmd, Some(ManagerCommand::Disconnect) | None) {
                    return Err("Disconnessione richiesta".into());
                }
            }
        }

        self.log_info(format!("WebSocket tunnel locale in ascolto su ws://0.0.0.0:{port} (stub)")).await;
        Ok(())
    }

    // ── Fase 5 — Connessione relay ─────────────────────────────────────────

    async fn phase_connect_relay(
        &self,
        relay_url: &str,
        cmd_rx: &mut mpsc::Receiver<ManagerCommand>,
    ) -> Result<String, String> {
        self.emit_connection_status("ConnectingRelay");
        self.state.set_status(&self.app, "ConnectingRelay").await;
        self.log_info(format!("Fase 5: connessione al relay server {relay_url}…")).await;

        // TODO: aprire connessione WebSocket verso relay_url
        // In produzione:
        //   let (ws, _) = tokio_tungstenite::connect_async(relay_url).await?;
        //   let session_id = negotiate_session(&ws).await?;

        self.log_warn("TODO: connessione relay non ancora implementata — stub").await;

        tokio::select! {
            _ = sleep(Duration::from_millis(200)) => {}
            cmd = cmd_rx.recv() => {
                if matches!(cmd, Some(ManagerCommand::Disconnect) | None) {
                    return Err("Disconnessione richiesta".into());
                }
            }
        }

        let stub_session_id = format!("session-stub-{}", chrono::Local::now().timestamp());
        self.log_info(format!("Connesso al relay (stub), session_id={stub_session_id}")).await;
        Ok(stub_session_id)
    }

    // ── Fase 6 — Attesa peer Windows ───────────────────────────────────────

    async fn phase_wait_peer(
        &self,
        cmd_rx: &mut mpsc::Receiver<ManagerCommand>,
    ) -> Result<(), String> {
        self.emit_connection_status("WaitingPeer");
        self.state.set_status(&self.app, "WaitingPeer").await;
        self.log_info("Fase 6: attesa connessione peer Windows…").await;

        // TODO: attendere il messaggio di join dal peer Windows tramite relay
        // In produzione si attende un frame specifico dal relay WS.

        self.log_warn("TODO: attesa peer Windows non ancora implementata — stub (timeout 1s)").await;

        tokio::select! {
            _ = sleep(Duration::from_secs(1)) => {
                self.log_info("Peer Windows connesso (stub)").await;
            }
            cmd = cmd_rx.recv() => {
                if matches!(cmd, Some(ManagerCommand::Disconnect) | None) {
                    return Err("Disconnessione richiesta".into());
                }
            }
        }

        Ok(())
    }

    // ── Fase 7 — Forwarding bidirezionale ─────────────────────────────────

    async fn phase_forwarding(
        &self,
        bmw_ip: &str,
        iface_name: &str,
        cmd_rx: &mut mpsc::Receiver<ManagerCommand>,
    ) -> Result<(), String> {
        self.emit_connection_status("Connected");
        self.state.set_status(&self.app, "Connected").await;
        self.log_info(format!(
            "Fase 7: forwarding attivo — BMW ECU ({bmw_ip}) ↔ relay ↔ peer Windows"
        )).await;
        self.emit_enet_status("Connected", iface_name, bmw_ip);

        // TODO: implementare il loop di forwarding bidirezionale:
        //   BMW ECU (DoIP TCP) ↔ relay WebSocket ↔ Windows peer
        //
        // Schema:
        //   loop {
        //       tokio::select! {
        //           frame = doip_rx.recv() => { relay_tx.send(frame).await?; stats.packets_sent += 1; }
        //           msg   = relay_rx.next() => { doip_tx.send(msg).await?;   stats.packets_recv += 1; }
        //           _     = quality_ticker.tick() => { self.emit_quality_stats(&stats); }
        //           cmd   = cmd_rx.recv() => { break; }
        //       }
        //   }

        self.log_warn("TODO: forwarding bidirezionale non ancora implementato — stub loop").await;

        let mut stats = QualityStats::default();
        let mut tick_count: u64 = 0;

        loop {
            tokio::select! {
                _ = sleep(Duration::from_secs(5)) => {
                    // Stub: aggiorna statistiche fittizie ogni 5 secondi
                    tick_count += 1;
                    stats.latency_ms    = 10.0 + (tick_count % 5) as f64;
                    stats.packets_sent  = tick_count * 12;
                    stats.packets_recv  = tick_count * 11;
                    self.emit_quality_stats(&stats);
                }
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(ManagerCommand::Disconnect) | None => {
                            self.emit_connection_status("Disconnecting");
                            self.state.set_status(&self.app, "Disconnecting").await;
                            self.log_info("Disconnessione richiesta — chiusura forwarding").await;
                            return Ok(());
                        }
                        Some(ManagerCommand::Connect) => {
                            // Ignora Connect mentre già connessi
                        }
                    }
                }
            }
        }
    }

    // ── Helper ─────────────────────────────────────────────────────────────

    async fn relay_url(&self) -> String {
        // TODO: leggere da AppConfig.relay_url una volta aggiunto il campo.
        // Per ora usa il default configurabile da advanced settings.
        "ws://localhost:3001".to_string()
    }
}
