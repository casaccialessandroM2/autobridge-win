//! Ricerca del gateway diagnostico BMW e lettura del telaio (VIN).
//!
//! Modulo CONDIVISO, identico in AutoBridge Mac e AutoBridge Win (client):
//! modificarlo in un progetto e copiarlo nell'altro.
//!
//! Il gateway diagnostico è il nodo ENET che RISPONDE alla richiesta UDS
//! 22 F190 (VIN). Il nodo Texas Instruments (IP fisso 10.42.0.10) accetta la
//! connessione su 6801 ma la resetta: non è il gateway e va provato per ultimo.

use std::net::Ipv4Addr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{timeout, Duration, Instant};

/// Comando di sistema senza finestra console (su Windows ogni `netsh`/`arp`
/// lanciato da un'app grafica farebbe lampeggiare una finestra nera).
pub fn sys_cmd(program: &str) -> std::process::Command {
    #[allow(unused_mut)]
    let mut c = std::process::Command::new(program);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        c.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    }
    c
}

/// IP 10.42.0.x presenti nella tabella ARP (escl. server .1 e broadcast .255).
/// Formati gestiti: macOS `? (10.42.0.50) at …`, Windows `  10.42.0.50   d0-b2-… dynamic`.
pub fn arp_pool_candidates() -> Vec<String> {
    let args: &[&str] = if cfg!(windows) { &["-a"] } else { &["-an"] };
    let out = match sys_cmd("arp").args(args).output() {
        Ok(o) => o,
        Err(_) => return Vec::new(),
    };
    let text = String::from_utf8_lossy(&out.stdout);
    let mut v: Vec<String> = Vec::new();
    for tok in text.split_whitespace() {
        let t = tok.trim_matches(|c| c == '(' || c == ')');
        if t.starts_with("10.42.0.") && t != "10.42.0.1" && t != "10.42.0.255"
            && t.parse::<Ipv4Addr>().is_ok() && !v.iter().any(|x| x == t)
        {
            v.push(t.to_string());
        }
    }
    v
}

/// IP dai lease scritti dal daemon DHCP (se il file esiste).
fn lease_candidates(state_file: &str) -> Vec<String> {
    let mut v = Vec::new();
    if let Ok(txt) = std::fs::read_to_string(state_file) {
        if let Ok(j) = serde_json::from_str::<serde_json::Value>(&txt) {
            if let Some(arr) = j.get("leases").and_then(|x| x.as_array()) {
                for l in arr {
                    if let Some(ip) = l.get("ip").and_then(|x| x.as_str()) {
                        v.push(ip.to_string());
                    }
                }
            }
        }
    }
    v
}

fn last_octet(ip: &str) -> u8 {
    ip.rsplit('.').next().and_then(|x| x.parse().ok()).unwrap_or(0)
}

/// Frame HSFZ "leggi VIN": [len=5][ctrl 00 01][tester F4][target 10][22 F1 90].
/// ATTENZIONE: len conta SOLO il payload (esclusa la control word), altrimenti
/// il gateway resetta la connessione.
fn vin_frame() -> Vec<u8> {
    let body = [0xF4u8, 0x10, 0x22, 0xF1, 0x90];
    let mut f = (body.len() as u32).to_be_bytes().to_vec();
    f.extend_from_slice(&[0x00, 0x01]);
    f.extend_from_slice(&body);
    f
}

/// Cerca "62 F1 90" + VIN (17 caratteri alfanumerici) in un buffer.
pub fn extract_vin(buf: &[u8]) -> Option<String> {
    let p = buf.windows(3).position(|w| w == [0x62, 0xF1, 0x90])?;
    let s: String = buf[p + 3..].iter().take(17)
        .filter(|b| b.is_ascii_alphanumeric())
        .map(|&b| b as char).collect();
    if s.len() >= 11 { Some(s) } else { None }
}

/// Esito per nodo: VIN letto, risposta HSFZ senza VIN, o niente.
enum Probe { Vin(String), Answered, Nothing }

async fn probe_one(ip: &str) -> Probe {
    let mut stream = match timeout(Duration::from_millis(1200), TcpStream::connect((ip, 6801))).await {
        Ok(Ok(s)) => s,
        _ => return Probe::Nothing,
    };
    let _ = stream.set_nodelay(true);
    if stream.write_all(&vin_frame()).await.is_err() { return Probe::Nothing; }
    let mut acc: Vec<u8> = Vec::new();
    let mut buf = vec![0u8; 2048];
    let deadline = Instant::now() + Duration::from_millis(1500);
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() { break; }
        match timeout(rem, stream.read(&mut buf)).await {
            Ok(Ok(n)) if n > 0 => {
                acc.extend_from_slice(&buf[..n]);
                if let Some(v) = extract_vin(&acc) { return Probe::Vin(v); }
            }
            _ => break,
        }
    }
    if acc.len() >= 8 { Probe::Answered } else { Probe::Nothing }
}

/// Trova il gateway diagnostico e legge il VIN. Ritorna (ip_gateway, vin).
///
/// Candidati = lease del daemon + tabella ARP + pool tipico (10, 50..=70), così
/// funziona anche quando file lease e ARP sono vuoti (daemon/PC appena riavviati:
/// le centraline mantengono l'IP e non rifanno subito il DHCP).
/// Fase 1: test TCP 6801 in PARALLELO (meno di 1,5s). Fase 2: VIN sui nodi aperti.
pub async fn probe_diagnostic_gateway(state_file: &str) -> Option<(String, Option<String>)> {
    let mut ips: Vec<String> = Vec::new();
    let pool = std::iter::once(10u8).chain(50..=70).map(|o| format!("10.42.0.{o}"));
    for ip in lease_candidates(state_file).into_iter().chain(arp_pool_candidates()).chain(pool) {
        if !ips.contains(&ip) { ips.push(ip); }
    }

    // Fase 1: quali nodi hanno la porta diagnostica aperta?
    let mut set = tokio::task::JoinSet::new();
    for ip in ips {
        set.spawn(async move {
            let ok = matches!(
                timeout(Duration::from_millis(1200), TcpStream::connect((ip.as_str(), 6801))).await,
                Ok(Ok(_))
            );
            (ip, ok)
        });
    }
    let mut open: Vec<String> = Vec::new();
    while let Some(res) = set.join_next().await {
        if let Ok((ip, true)) = res { open.push(ip); }
    }
    if open.is_empty() { return None; }
    // Il nodo TI .10 per ultimo (resetta), gli altri in ordine di IP.
    open.sort_by_key(|ip| (ip == "10.42.0.10", last_octet(ip)));

    // Fase 2: il primo che risponde con il VIN è il gateway diagnostico.
    let mut fallback: Option<String> = None;
    for ip in open {
        match probe_one(&ip).await {
            Probe::Vin(v) => return Some((ip, Some(v))),
            Probe::Answered => { if fallback.is_none() { fallback = Some(ip); } }
            Probe::Nothing => {}
        }
    }
    fallback.map(|ip| (ip, None))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn vin_da_risposta_uds() {
        let mut r = vec![0, 0, 0, 0x16, 0, 1, 0x10, 0xF4, 0x62, 0xF1, 0x90];
        r.extend_from_slice(b"WBS21DM0008G30783");
        assert_eq!(extract_vin(&r).as_deref(), Some("WBS21DM0008G30783"));
    }
    #[test]
    fn frame_vin_corretto() {
        assert_eq!(vin_frame(), vec![0, 0, 0, 5, 0, 1, 0xF4, 0x10, 0x22, 0xF1, 0x90]);
    }
    #[test]
    fn ordine_ti_per_ultimo() {
        let mut v = vec!["10.42.0.10".to_string(), "10.42.0.53".into(), "10.42.0.50".into()];
        v.sort_by_key(|ip| (ip == "10.42.0.10", last_octet(ip)));
        assert_eq!(v, vec!["10.42.0.50", "10.42.0.53", "10.42.0.10"]);
    }
}
