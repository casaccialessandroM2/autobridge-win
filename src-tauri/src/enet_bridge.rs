//! ENET bridge — transparent byte relay.
//!
//! Connects to the BMW gateway (DoIP port 13400 or HSFZ port 6801)
//! and relays raw bytes bidirectionally with the WebSocket relay tunnel.
//! Protocol-agnostic: no frame parsing.

use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc};
use tokio::time::timeout;
use tauri::AppHandle;

use crate::config::AppConfig;
use crate::state::{AppState, BridgeCommand, LogEntry};
use crate::tunnel;

/// Connect to the BMW gateway and relay bytes to/from the WebSocket tunnel.
pub async fn run_bridge(
    app:        AppHandle,
    state:      Arc<AppState>,
    config:     AppConfig,
    mut cmd_rx: mpsc::Receiver<BridgeCommand>,
) -> Result<(), String> {

    let addr = format!("{}:{}", config.remote_ip, config.remote_port);

    state.log(&app, LogEntry::info(format!("Connessione BMW a {addr}..."))).await;

    let stream = timeout(Duration::from_secs(10), TcpStream::connect(&addr))
        .await
        .map_err(|_| format!("Timeout connessione a {addr}"))?
        .map_err(|e| format!("TCP connect fallito: {e}"))?;

    state.log(&app, LogEntry::info(format!("BMW connessa: {addr}"))).await;
    state.set_status(&app, "Connected").await;

    let (mut tcp_rx, mut tcp_tx) = stream.into_split();

    // Canali interni
    let (from_bmw_tx, mut from_bmw_rx) = mpsc::channel::<Vec<u8>>(128);
    let (to_bmw_tx, mut to_bmw_rx)     = mpsc::channel::<Vec<u8>>(128);

    // Task: BMW → from_bmw_tx
    tokio::spawn(async move {
        let mut buf = vec![0u8; 65536];
        loop {
            match tcp_rx.read(&mut buf).await {
                Ok(0) | Err(_) => { let _ = from_bmw_tx.send(vec![]).await; break; }
                Ok(n)          => { if from_bmw_tx.send(buf[..n].to_vec()).await.is_err() { break; } }
            }
        }
    });

    // Task: to_bmw_rx → BMW
    tokio::spawn(async move {
        while let Some(data) = to_bmw_rx.recv().await {
            if tcp_tx.write_all(&data).await.is_err() { break; }
        }
    });

    // WebSocket tunnel server (relay ↔ Mac)
    let (tun_tx, mut tun_rx) = mpsc::channel::<Vec<u8>>(128);
    let (bcast_tx, bcast_dummy) = broadcast::channel::<Vec<u8>>(128);
    tokio::spawn(async move { let mut r = bcast_dummy; while r.recv().await.is_ok() {} });

    let ws_port  = config.local_ws_port;
    let app_cl   = app.clone();
    let state_cl = state.clone();
    let btx2     = bcast_tx.clone();
    tokio::spawn(async move {
        if let Err(e) = tunnel::run_ws_server(app_cl.clone(), state_cl.clone(), ws_port, tun_tx, btx2).await {
            state_cl.log(&app_cl, LogEntry::error(format!("WS server: {e}"))).await;
        }
    });

    state.log(&app, LogEntry::info(format!(
        "Relay tunnel attivo — ws://127.0.0.1:{ws_port}  ↔  BMW {addr}"
    ))).await;

    // Loop principale
    loop {
        tokio::select! {
            // Comando UI (Disconnect)
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(BridgeCommand::Disconnect) | None => {
                        state.log(&app, LogEntry::info("Disconnessione richiesta")).await;
                        break;
                    }
                    Some(BridgeCommand::SendDiagnostic(data)) => {
                        let _ = to_bmw_tx.send(data).await;
                    }
                }
            }

            // Dati dal tunnel relay → BMW
            data = tun_rx.recv() => {
                if let Some(data) = data {
                    state.log(&app, LogEntry::doip(format!("→ BMW [{} bytes]", data.len()))).await;
                    let _ = to_bmw_tx.send(data).await;
                }
            }

            // Dati da BMW → tunnel relay (broadcast a tutti i client WS)
            data = from_bmw_rx.recv() => {
                match data {
                    Some(bytes) if !bytes.is_empty() => {
                        state.log(&app, LogEntry::doip(format!("← BMW [{} bytes]", bytes.len()))).await;
                        let _ = bcast_tx.send(bytes);
                    }
                    _ => {
                        state.log(&app, LogEntry::error("Connessione BMW persa")).await;
                        break;
                    }
                }
            }
        }
    }

    state.set_status(&app, "Disconnected").await;
    state.log(&app, LogEntry::info("Disconnesso dalla BMW")).await;
    Ok(())
}
