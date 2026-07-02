//! Shared application state, log types, and inter-task commands.

use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tauri::{AppHandle, Emitter};
use serde::{Deserialize, Serialize};
use chrono::Local;

use crate::config::AppConfig;

// ── Bridge commands sent from UI → connection task ─────────────────────────

#[derive(Debug, Clone)]
pub enum BridgeCommand {
    Disconnect,
    SendDiagnostic(Vec<u8>),
}

// ── Log entry (serialised to frontend via Tauri event) ─────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub timestamp: String,
    pub level: String,
    pub message: String,
}

impl LogEntry {
    fn new(level: &str, message: impl Into<String>) -> Self {
        Self {
            timestamp: Local::now().format("%H:%M:%S%.3f").to_string(),
            level: level.to_string(),
            message: message.into(),
        }
    }

    pub fn info(msg: impl Into<String>)  -> Self { Self::new("INFO",  msg) }
    pub fn warn(msg: impl Into<String>)  -> Self { Self::new("WARN",  msg) }
    pub fn error(msg: impl Into<String>) -> Self { Self::new("ERROR", msg) }
    pub fn doip(msg: impl Into<String>)  -> Self { Self::new("DOIP",  msg) }
    pub fn debug(msg: impl Into<String>) -> Self { Self::new("DEBUG", msg) }
    /// Visible to the end user (non-technical message).
    pub fn user(msg: impl Into<String>)  -> Self { Self::new("USER",  msg) }
}

// ── ENET status ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnetStatus {
    pub state:          String,
    pub interface_name: String,
    pub ip:             String,
    pub gateway_ip:     String,
}

impl Default for EnetStatus {
    fn default() -> Self {
        Self {
            state:          "Disconnected".to_string(),
            interface_name: String::new(),
            ip:             String::new(),
            gateway_ip:     String::new(),
        }
    }
}

// ── Quality statistics ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityStats {
    pub latency_ms:      u32,
    pub packet_loss_pct: u8,
    pub uptime_secs:     u64,
    pub quality:         String,
}

impl Default for QualityStats {
    fn default() -> Self {
        Self {
            latency_ms:      0,
            packet_loss_pct: 0,
            uptime_secs:     0,
            quality:         "Unknown".to_string(),
        }
    }
}

// ── Shared mutable application state ──────────────────────────────────────

pub struct AppState {
    pub config:      Mutex<AppConfig>,
    pub status:      Mutex<String>,
    pub logs:        Mutex<Vec<LogEntry>>,
    /// Sender half to the active bridge task; None when disconnected.
    pub cmd_tx:      Mutex<Option<mpsc::Sender<BridgeCommand>>>,
    pub enet_status: Mutex<EnetStatus>,
    pub vin:         Mutex<Option<String>>,
    pub quality:     Mutex<QualityStats>,
    pub session_id:  Mutex<Option<String>>,
    /// IP del gateway diagnostico BMW (appreso/sondato), condiviso col bridge.
    pub gateway:     Arc<Mutex<Option<String>>>,
}

impl AppState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            config:      Mutex::new(AppConfig::default()),
            status:      Mutex::new("Disconnected".to_string()),
            logs:        Mutex::new(Vec::new()),
            cmd_tx:      Mutex::new(None),
            enet_status: Mutex::new(EnetStatus::default()),
            vin:         Mutex::new(None),
            quality:     Mutex::new(QualityStats::default()),
            session_id:  Mutex::new(None),
            gateway:     Arc::new(Mutex::new(None)),
        })
    }

    /// Append a log entry and emit it to the frontend.
    pub async fn log(&self, app: &AppHandle, entry: LogEntry) {
        {
            let mut logs = self.logs.lock().await;
            if logs.len() >= 1000 {
                logs.drain(0..100);
            }
            logs.push(entry.clone());
        }
        let _ = app.emit("log_entry", &entry);
    }

    /// Overwrite status and notify the frontend.
    pub async fn set_status(&self, app: &AppHandle, status: &str) {
        *self.status.lock().await = status.to_string();
        let _ = app.emit("connection_status", status);
    }

    /// Update Ethernet/DoIP interface status and emit to frontend.
    pub async fn set_enet_status(&self, app: &AppHandle, status: EnetStatus) {
        *self.enet_status.lock().await = status.clone();
        let _ = app.emit("enet_status", &status);
    }

    /// Update detected VIN and emit to frontend if Some.
    pub async fn set_vin(&self, app: &AppHandle, vin: Option<String>) {
        *self.vin.lock().await = vin.clone();
        if let Some(ref v) = vin {
            let _ = app.emit("vin_detected", v);
        }
    }

    /// Update connection quality stats and emit to frontend.
    pub async fn set_quality(&self, app: &AppHandle, stats: QualityStats) {
        *self.quality.lock().await = stats.clone();
        let _ = app.emit("quality_stats", &stats);
    }
}
