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
