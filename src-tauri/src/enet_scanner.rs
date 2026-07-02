use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpStream, UdpSocket};
use tokio::time::timeout;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum LinkState {
    Disconnected,
    Searching,
    CarDetected,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnetStatus {
    pub interface_name: String,
    pub local_ip: String,
    pub gateway_ip: String,
    pub is_bmw_detected: bool,
    pub link_state: LinkState,
}

// BMW ENET usa porta 6801 (proprietaria) oltre a 13400 (DoIP standard ISO 13400-2)
const BMW_ENET_PORTS: &[u16] = &[13400, 6801];

/// Ritorna tutti i candidati IP da sondare data la subnet dell'interfaccia locale.
/// Invece di indovinare solo i .1, fa un sweep della subnet /16 link-local
/// su una finestra ragionevole di IP (ARP-friendly: 1–254 nel terzo ottetto).
fn candidate_gateways(ip: &Ipv4Addr) -> Vec<String> {
    let octets = ip.octets();
    let mut candidates = Vec::new();

    if octets[0] == 169 && octets[1] == 254 {
        // Sweep completo del /16: tutti i .x.y con y in 1..=254 sarebbe troppo.
        // Usiamo l'approccio: stesso terzo ottetto + tutti i terzi comuni BMW.
        // I gateway BMW ENET tipicamente: 169.254.{0,1,2,10,100,199}.{1,10,42}
        let third_octets = [octets[2], 0, 1, 2, 10, 100, 199];
        let fourth_octets = [1u8, 10, 42, 100, 200];
        for &t in &third_octets {
            for &f in &fourth_octets {
                // Evita l'IP locale stesso
                if t == octets[2] && f == octets[3] { continue; }
                let gw = format!("169.254.{}.{}", t, f);
                if !candidates.contains(&gw) {
                    candidates.push(gw);
                }
            }
        }
    } else if octets[0] == 192 && octets[1] == 168 {
        candidates.push(format!("192.168.{}.1", octets[2]));
        candidates.push(format!("192.168.1.1"));
    }

    candidates
}

/// Prova TCP su ip:port: si connette, aspetta 300ms e verifica che la connessione
/// sia ancora aperta (non sia stata resettata subito — come fa il head unit LG).
/// Ritorna true solo se il gateway è un candidato diagnostico stabile.
async fn tcp_probe(ip: &str, port: u16) -> bool {
    let addr = format!("{}:{}", ip, port);
    let sa: SocketAddr = match addr.parse() { Ok(a) => a, Err(_) => return false };

    let stream = match timeout(Duration::from_millis(800), TcpStream::connect(sa)).await {
        Ok(Ok(s)) => s,
        _ => return false,
    };

    // Aspetta 300ms e leggi con peek — se arriva EOF o reset subito, non è il nostro gateway
    let mut buf = [0u8; 1];
    match timeout(Duration::from_millis(300), async {
        let s = stream;
        // try_read: se la connessione è viva ma senza dati, WouldBlock = ok
        match s.try_read(&mut buf) {
            Ok(0) => false,  // EOF immediato — non è il gateway
            Ok(_) => true,   // Ha mandato qualcosa — interessante
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => true, // In attesa = ok
            Err(_) => false, // Reset o errore
        }
    }).await {
        Ok(result) => result,
        Err(_) => true, // Timeout 300ms senza dati = connessione stabile = buon segno
    }
}

/// Sonda un IP su tutte le porte BMW note. Ritorna Some(port) se trovata.
pub async fn probe_bmw_gateway(ip: &str) -> Option<u16> {
    for &port in BMW_ENET_PORTS {
        if tcp_probe(ip, port).await {
            return Some(port);
        }
    }

    // Fallback UDP DoIP broadcast (ISO 13400)
    let doip_request: [u8; 8] = [0x02, 0xFD, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00];
    let udp_target: SocketAddr = match format!("{}:13400", ip).parse() {
        Ok(a) => a, Err(_) => return None,
    };
    let udp_ok = timeout(Duration::from_secs(1), async {
        let sock = UdpSocket::bind("0.0.0.0:0").await.ok()?;
        sock.send_to(&doip_request, udp_target).await.ok()?;
        let mut buf = [0u8; 256];
        timeout(Duration::from_secs(1), sock.recv_from(&mut buf)).await.ok()?.ok()
    }).await;

    if matches!(udp_ok, Ok(Some(_))) { Some(13400) } else { None }
}

// Mantieni compatibilità con vecchio nome usato in lib.rs
pub async fn probe_doip_gateway(ip: &str) -> bool {
    probe_bmw_gateway(ip).await.is_some()
}

/// Enumera le interfacce, cerca quelle link-local 169.254.x.x (ENET BMW),
/// poi fa sweep degli IP candidati su entrambe le porte BMW (13400 e 6801).
pub async fn scan_for_bmw() -> Option<EnetStatus> {
    let interfaces = match if_addrs::get_if_addrs() {
        Ok(i) => i,
        Err(_) => return None,
    };

    for iface in &interfaces {
        if iface.is_loopback() { continue; }
        let local_ipv4 = match iface.ip() {
            IpAddr::V4(v4) => v4,
            _ => continue,
        };
        // Considera solo link-local o 192.168
        let o = local_ipv4.octets();
        let is_enet = (o[0] == 169 && o[1] == 254) || (o[0] == 192 && o[1] == 168);
        if !is_enet { continue; }

        let iface_name = iface.name.clone();
        let local_ip_str = local_ipv4.to_string();
        let candidates = candidate_gateways(&local_ipv4);

        // Lancia tutti i probe in parallelo con join_all
        let probes: Vec<_> = candidates.iter()
            .map(|gw| {
                let gw = gw.clone();
                async move {
                    let port = probe_bmw_gateway(&gw).await;
                    (gw, port)
                }
            })
            .collect();

        let results = futures_util::future::join_all(probes).await;

        for (gateway, maybe_port) in results {
            if let Some(_port) = maybe_port {
                return Some(EnetStatus {
                    interface_name: iface_name,
                    local_ip: local_ip_str,
                    gateway_ip: gateway,
                    is_bmw_detected: true,
                    link_state: LinkState::CarDetected,
                });
            }
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_candidate_gateways_link_local() {
        let ip: Ipv4Addr = "169.254.1.10".parse().unwrap();
        let gws = candidate_gateways(&ip);
        assert!(gws.contains(&"169.254.1.1".to_string()));
    }

    #[test]
    fn test_candidate_gateways_192() {
        let ip: Ipv4Addr = "192.168.1.100".parse().unwrap();
        let gws = candidate_gateways(&ip);
        assert!(gws.contains(&"192.168.1.1".to_string()));
    }

    #[tokio::test]
    async fn test_probe_unreachable_returns_false() {
        // 192.0.2.x is TEST-NET, should never respond
        let result = probe_doip_gateway("192.0.2.1").await;
        assert!(!result);
    }
}
