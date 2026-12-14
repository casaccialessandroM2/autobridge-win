use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use futures_util::stream::{SplitSink, SplitStream};
use tokio_tungstenite::WebSocketStream;
use tokio::net::TcpStream;
use tokio_tungstenite::MaybeTlsStream;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayMessage {
    pub r#type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enet_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peer_platform: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<String>,
}

pub struct RelayClient {
    pub relay_url: String,
    pub device_id: String,
}

impl RelayClient {
    pub fn new(relay_url: String) -> Self {
        let device_id = format!(
            "{:016x}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        RelayClient { relay_url, device_id }
    }

    /// Registrazione con RIPRESA: se `resume` è presente il relay riassegna lo
    /// stesso codice sessione (token di sicurezza). Ritorna
    /// (codice, token_ripresa, ripresa_riuscita, tecnico_già_presente, tx, rx).
    #[allow(clippy::type_complexity)]
    pub async fn register_resumable(
        relay_url: &str,
        device_id: &str,
        vin: &str,
        resume: Option<(String, String)>,
    ) -> Result<
        (
            String, String, bool, bool,
            SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
            SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
        ),
        String,
    > {
        use tokio::time::{timeout, Duration};
        let (ws_stream, _) = timeout(Duration::from_secs(10), connect_async(relay_url))
            .await
            .map_err(|_| "timeout connessione al relay (10s)".to_string())?
            .map_err(|e| format!("relay non raggiungibile: {e}"))?;
        let (mut write, mut read) = ws_stream.split();

        let mut reg = serde_json::json!({
            "type": "register", "platform": "mac",
            "device_id": device_id, "app_version": env!("CARGO_PKG_VERSION"),
            "vin": vin, "enet_status": "connected",
        });
        if let Some((sid, tok)) = &resume {
            reg["resume_session_id"] = serde_json::Value::String(sid.clone());
            reg["resume_token"]      = serde_json::Value::String(tok.clone());
        }
        write.send(Message::Text(reg.to_string().into())).await
            .map_err(|e| format!("invio registrazione fallito: {e}"))?;

        let wait = async {
            while let Some(msg) = read.next().await {
                match msg.map_err(|e| format!("errore lettura relay: {e}"))? {
                    Message::Text(text) => {
                        let v: serde_json::Value = match serde_json::from_str(&text) { Ok(v) => v, Err(_) => continue };
                        if v.get("type").and_then(|t| t.as_str()) == Some("session_created") {
                            let sid = v.get("session_id").and_then(|x| x.as_str())
                                .ok_or("session_created senza codice")?.to_string();
                            let tok = v.get("resume_token").and_then(|x| x.as_str()).unwrap_or("").to_string();
                            let resumed = v.get("resumed").and_then(|x| x.as_bool()).unwrap_or(false);
                            let peer = v.get("status").and_then(|x| x.as_str()) == Some("connected");
                            return Ok((sid, tok, resumed, peer));
                        }
                    }
                    Message::Close(_) => return Err("relay chiuso prima della registrazione".to_string()),
                    _ => {}
                }
            }
            Err("relay chiuso prima della registrazione".to_string())
        };
        let (sid, tok, resumed, peer) = timeout(Duration::from_secs(10), wait).await
            .map_err(|_| "timeout registrazione sul relay (10s)".to_string())??;
        Ok((sid, tok, resumed, peer, write, read))
    }

    pub async fn connect_and_register(
        relay_url: &str,
        platform: &str,
        device_id: &str,
        vin: &str,
        enet_status: &str,
    ) -> Result<
        (
            String,
            SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
            SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
        ),
        String,
    > {
        let url = relay_url.parse::<String>().map_err(|e| format!("Invalid relay URL: {}", e))?;

        let (ws_stream, _) = connect_async(url)
            .await
            .map_err(|e| format!("WebSocket connection failed: {}", e))?;

        let (mut write, mut read) = ws_stream.split();

        let register_msg = RelayMessage {
            r#type: "register".to_string(),
            session_id: None,
            platform: Some(platform.to_string()),
            device_id: Some(device_id.to_string()),
            app_version: Some("0.1.0".to_string()),
            vin: Some(vin.to_string()),
            enet_status: Some(enet_status.to_string()),
            status: None,
            peer_platform: None,
            payload: None,
        };

        let register_json = serde_json::to_string(&register_msg)
            .map_err(|e| format!("Failed to serialize register message: {}", e))?;

        write
            .send(Message::Text(register_json))
            .await
            .map_err(|e| format!("Failed to send register message: {}", e))?;

        // Wait for session_created response
        while let Some(msg) = read.next().await {
            let msg = msg.map_err(|e| format!("WebSocket read error: {}", e))?;
            match msg {
                Message::Text(text) => {
                    let relay_msg: RelayMessage = serde_json::from_str(&text)
                        .map_err(|e| format!("Failed to parse relay message: {}", e))?;
                    if relay_msg.r#type == "session_created" {
                        let session_id = relay_msg
                            .session_id
                            .ok_or_else(|| "session_created missing session_id".to_string())?;
                        return Ok((session_id, write, read));
                    }
                }
                Message::Close(_) => {
                    return Err("WebSocket closed before session_created".to_string());
                }
                _ => {}
            }
        }

        Err("WebSocket stream ended before session_created".to_string())
    }

    pub async fn send_heartbeat(
        write: &mut SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
        session_id: &str,
    ) -> Result<(), String> {
        let msg = RelayMessage {
            r#type: "heartbeat".to_string(),
            session_id: Some(session_id.to_string()),
            platform: None,
            device_id: None,
            app_version: None,
            vin: None,
            enet_status: None,
            status: None,
            peer_platform: None,
            payload: None,
        };
        let json = serde_json::to_string(&msg)
            .map_err(|e| format!("Failed to serialize heartbeat: {}", e))?;
        write
            .send(Message::Text(json))
            .await
            .map_err(|e| format!("Failed to send heartbeat: {}", e))
    }

    pub async fn send_data(
        write: &mut SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
        session_id: &str,
        payload: &[u8],
    ) -> Result<(), String> {
        use base64::Engine;
        let encoded = base64::engine::general_purpose::STANDARD.encode(payload);
        let msg = RelayMessage {
            r#type: "data".to_string(),
            session_id: Some(session_id.to_string()),
            platform: None,
            device_id: None,
            app_version: None,
            vin: None,
            enet_status: None,
            status: None,
            peer_platform: None,
            payload: Some(encoded),
        };
        let json = serde_json::to_string(&msg)
            .map_err(|e| format!("Failed to serialize data message: {}", e))?;
        write
            .send(Message::Text(json))
            .await
            .map_err(|e| format!("Failed to send data message: {}", e))
    }

    pub async fn send_disconnect(
        write: &mut SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
        session_id: &str,
    ) -> Result<(), String> {
        let msg = RelayMessage {
            r#type: "disconnect".to_string(),
            session_id: Some(session_id.to_string()),
            platform: None,
            device_id: None,
            app_version: None,
            vin: None,
            enet_status: None,
            status: None,
            peer_platform: None,
            payload: None,
        };
        let json = serde_json::to_string(&msg)
            .map_err(|e| format!("Failed to serialize disconnect: {}", e))?;
        write
            .send(Message::Text(json))
            .await
            .map_err(|e| format!("Failed to send disconnect: {}", e))
    }
}
