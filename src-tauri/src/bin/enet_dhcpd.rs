//! enet_dhcpd — server DHCP minimale per la rete ENET BMW (Windows + macOS).
//!
//! Mette il PC come DHCP server sulla scheda ENET: le centraline BMW chiedono
//! un IP e noi gliene diamo uno su una subnet nota (10.42.0.0/24), così il
//! gateway diagnostico è raggiungibile in modo deterministico.
//!
//! Va eseguito come Amministratore/root (porta 67 + configurazione scheda).
//! Uso:  enet_dhcpd <scheda> <file_stato> <file_stop>
//!   <scheda> = su Windows l'INDICE numerico (ifIndex) della scheda — evita
//!              problemi di nomi con spazi/accenti/lingua; su macOS il nome (en8).
//!
//! Robustezza:
//! - log su file accanto al file di stato (<stato>.log) per la diagnosi;
//! - stato scritto SUBITO all'avvio (anche senza lease);
//! - rispetta l'IP già in uso dalla centralina (riavvio daemon/PC senza
//!   rinumerare la rete) e ricicla il pool (niente esaurimento dopo molte auto);
//! - su Windows apre da sé il firewall per DHCP e per la subnet ENET.

use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::net::{Ipv4Addr, UdpSocket};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

const SERVER_IP: Ipv4Addr = Ipv4Addr::new(10, 42, 0, 1);
const NETMASK:   Ipv4Addr = Ipv4Addr::new(255, 255, 255, 0);
const POOL_FIRST: u8 = 50;
const POOL_LAST:  u8 = 250;
const GATEWAY_IP: Ipv4Addr = Ipv4Addr::new(10, 42, 0, 10);
const LEASE_SECS: u32 = 3600;

const OUI_TI: [u8; 3] = [0x04, 0x25, 0xe8]; // Texas Instruments (nodo fisso .10)
const OUI_LG: [u8; 3] = [0xb4, 0xe3, 0xd0]; // LG = head unit

struct Lease { ip: Ipv4Addr, is_gateway: bool }

static LOG: OnceLock<Mutex<Option<fs::File>>> = OnceLock::new();

/// Log su stderr + file (<stato>.log): il daemon gira nascosto, senza file non
/// ci sarebbe modo di capire cosa succede su un PC del cliente.
macro_rules! elog {
    ($($t:tt)*) => {{
        let line = format!($($t)*);
        eprintln!("{line}");
        if let Some(m) = LOG.get() {
            if let Ok(mut g) = m.lock() {
                if let Some(f) = g.as_mut() { let _ = writeln!(f, "{line}"); }
            }
        }
    }};
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let iface = args.get(1).cloned().unwrap_or_default();
    let state_file = args.get(2).cloned().unwrap_or_default();
    let stop_file = args.get(3).cloned().unwrap_or_default();

    if !state_file.is_empty() {
        let f = fs::OpenOptions::new().create(true).write(true).truncate(true)
            .open(format!("{state_file}.log")).ok();
        let _ = LOG.set(Mutex::new(f));
    }
    elog!("[enet_dhcpd] v{} scheda '{iface}', stato -> {state_file}", env!("CARGO_PKG_VERSION"));
    if iface.is_empty() {
        elog!("[enet_dhcpd] ERRORE: nessuna scheda indicata");
        std::process::exit(2);
    }

    // Configura la scheda ENET con l'IP server e attendi che sia attivo.
    configure_iface(&iface);
    wait_for_server_ip();
    open_firewall();
    elog!("[enet_dhcpd] {iface} = {SERVER_IP}/{NETMASK}");

    // Porta 67: tutte le schede (riceve i broadcast); se occupata (es. servizio
    // Condivisione connessione Internet / Hyper-V) ripiega sull'IP della scheda ENET.
    let sock = match UdpSocket::bind(("0.0.0.0", 67)) {
        Ok(s) => s,
        Err(e) => {
            elog!("[enet_dhcpd] bind 0.0.0.0:67 fallito ({e}) — provo {SERVER_IP}:67");
            match UdpSocket::bind((SERVER_IP, 67)) {
                Ok(s) => s,
                Err(e2) => {
                    elog!("[enet_dhcpd] ERRORE: porta DHCP 67 occupata ({e2}). Chiudi altri server DHCP / disattiva Condivisione connessione Internet.");
                    std::process::exit(3);
                }
            }
        }
    };
    sock.set_broadcast(true).ok();
    sock.set_read_timeout(Some(Duration::from_millis(800))).ok();

    // CRUCIALE: forza l'uscita delle risposte sulla scheda ENET, non su quella
    // di default (Wi-Fi/LAN). Senza, l'OFFER non raggiunge la centralina.
    bind_socket_to_iface(&sock, &iface);

    let mut leases: HashMap<[u8; 6], Lease> = HashMap::new();
    let mut buf = [0u8; 2048];

    // Stato subito su disco: l'app vede il daemon attivo anche senza lease.
    write_state(&state_file, &iface, &leases);

    elog!("[enet_dhcpd] in ascolto su porta 67...");
    loop {
        if !stop_file.is_empty() && std::path::Path::new(&stop_file).exists() {
            elog!("[enet_dhcpd] stop richiesto — ripristino {iface}");
            reset_iface(&iface);
            let _ = fs::remove_file(&stop_file);
            let _ = fs::remove_file(&state_file);
            return;
        }

        let (n, _from) = match sock.recv_from(&mut buf) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if n < 240 || buf[0] != 1 { continue; } // solo BOOTREQUEST
        let pkt = &buf[..n];
        let xid = [pkt[4], pkt[5], pkt[6], pkt[7]];
        let bflag = pkt[10] & 0x80 != 0;
        let ciaddr = Ipv4Addr::new(pkt[12], pkt[13], pkt[14], pkt[15]);
        let mut mac = [0u8; 6];
        mac.copy_from_slice(&pkt[28..34]);
        let opts = parse_opts(pkt);
        let mtype = opts.get(&53).and_then(|v| v.first().copied()).unwrap_or(0);
        // IP che la centralina chiede/usa già (opzione 50 o ciaddr nei rinnovi).
        let wanted = opts.get(&50).filter(|v| v.len() == 4)
            .map(|v| Ipv4Addr::new(v[0], v[1], v[2], v[3]))
            .or(if ciaddr.is_unspecified() { None } else { Some(ciaddr) });

        let entry_ip = match leases.get(&mac) {
            Some(l) => l.ip,
            None => {
                let is_gw = mac[0..3] == OUI_TI;
                let ip = if is_gw { GATEWAY_IP } else { allocate(&leases, wanted) };
                leases.insert(mac, Lease { ip, is_gateway: is_gw });
                ip
            }
        };

        let vendor = oui_name(&mac);
        match mtype {
            1 => {
                elog!("← DISCOVER {}  [{vendor}] bcast_flag={} -> OFFER {entry_ip}", mac_str(&mac), bflag);
                let reply = build_reply(&xid, &mac, 2, bflag, entry_ip);
                send_reply(&sock, &reply, bflag, entry_ip, &iface, &mac);
                write_state(&state_file, &iface, &leases);
            }
            3 => {
                elog!("← REQUEST {}  [{vendor}] -> ACK {entry_ip}", mac_str(&mac));
                let reply = build_reply(&xid, &mac, 5, bflag, entry_ip);
                send_reply(&sock, &reply, bflag, entry_ip, &iface, &mac);
                write_state(&state_file, &iface, &leases);
            }
            _ => {}
        }
    }
}

/// Sceglie l'IP per una nuova centralina: quello che già usa/chiede (se valido
/// e libero), altrimenti il primo libero del pool. Mai .255, mai esaurimento.
fn allocate(leases: &HashMap<[u8; 6], Lease>, wanted: Option<Ipv4Addr>) -> Ipv4Addr {
    let taken = |ip: Ipv4Addr| leases.values().any(|l| l.ip == ip);
    if let Some(w) = wanted {
        let o = w.octets();
        if o[0] == 10 && o[1] == 42 && o[2] == 0 && (POOL_FIRST..=POOL_LAST).contains(&o[3]) && !taken(w) {
            return w;
        }
    }
    for last in POOL_FIRST..=POOL_LAST {
        let ip = Ipv4Addr::new(10, 42, 0, last);
        if !taken(ip) { return ip; }
    }
    // Pool pieno (oltre 200 centraline viste): riusa ciclicamente.
    Ipv4Addr::new(10, 42, 0, POOL_FIRST + (leases.len() % (POOL_LAST - POOL_FIRST + 1) as usize) as u8)
}

/// Attende (max 8s) che l'IP server sia effettivamente assegnato alla scheda.
fn wait_for_server_ip() {
    for _ in 0..40 {
        if UdpSocket::bind((SERVER_IP, 0)).is_ok() { return; }
        std::thread::sleep(Duration::from_millis(200));
    }
    elog!("[enet_dhcpd] ATTENZIONE: {SERVER_IP} non risulta assegnato alla scheda");
}

fn send_reply(sock: &UdpSocket, reply: &[u8], bflag: bool, ip: Ipv4Addr, iface: &str, mac: &[u8; 6]) {
    let _ = sock.send_to(reply, ("255.255.255.255", 68));
    if !bflag {
        add_static_arp(iface, ip, mac);
        let _ = sock.send_to(reply, (ip, 68));
    }
}

// ─────────────────────────── Windows ────────────────────────────
/// Esegue un comando di sistema senza finestre console, loggando gli errori.
#[cfg(windows)]
fn run(cmd: &str, args: &[&str]) -> bool {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    match std::process::Command::new(cmd).args(args).creation_flags(CREATE_NO_WINDOW).output() {
        Ok(o) if o.status.success() => true,
        Ok(o) => {
            elog!("[enet_dhcpd] '{cmd} {}' fallito: {}{}", args.join(" "),
                String::from_utf8_lossy(&o.stdout).trim(), String::from_utf8_lossy(&o.stderr).trim());
            false
        }
        Err(e) => { elog!("[enet_dhcpd] '{cmd}' non eseguibile: {e}"); false }
    }
}
/// Indice della scheda: numerico (passato dall'app) oppure ricavato dal nome.
#[cfg(windows)]
fn iface_index(iface: &str) -> Option<u32> {
    if let Ok(i) = iface.trim().parse::<u32>() { return Some(i); }
    iface_index_windows(iface)
}
/// Argomento "name=" per netsh: con l'indice nessun problema di spazi/lingua.
#[cfg(windows)]
fn netsh_name(iface: &str) -> String {
    format!("name={}", iface_index(iface).map(|i| i.to_string()).unwrap_or_else(|| iface.to_string()))
}
#[cfg(windows)]
fn configure_iface(iface: &str) {
    let name = netsh_name(iface);
    if !run("netsh", &["interface", "ipv4", "set", "address", &name, "static",
                       &SERVER_IP.to_string(), &NETMASK.to_string()]) {
        elog!("[enet_dhcpd] ERRORE: impossibile assegnare {SERVER_IP} alla scheda {iface}");
    }
}
#[cfg(windows)]
fn reset_iface(iface: &str) {
    let name = netsh_name(iface);
    let idx = iface_index(iface).map(|i| i.to_string()).unwrap_or_else(|| iface.to_string());
    run("netsh", &["interface", "ipv4", "delete", "neighbors", &idx]);
    run("netsh", &["interface", "ipv4", "set", "address", &name, "source=dhcp"]);
}
#[cfg(windows)]
fn add_static_arp(iface: &str, ip: Ipv4Addr, mac: &[u8; 6]) {
    // store=active: voce NON persistente (sparisce al riavvio, niente residui).
    let idx = iface_index(iface).map(|i| i.to_string()).unwrap_or_else(|| iface.to_string());
    let ip_s = ip.to_string();
    let mac_s = mac_str_dash(mac);
    if !run("netsh", &["interface", "ipv4", "add", "neighbors", &idx, &ip_s, &mac_s, "store=active"]) {
        run("netsh", &["interface", "ipv4", "set", "neighbors", &idx, &ip_s, &mac_s, "store=active"]);
    }
}
/// Regole firewall (idempotenti): DHCP in ingresso + tutto il traffico dalla
/// subnet ENET. La rete dell'auto è "non identificata" (profilo Pubblico),
/// senza regole Windows bloccherebbe le richieste della centralina.
#[cfg(windows)]
fn open_firewall() {
    run("netsh", &["advfirewall", "firewall", "delete", "rule", "name=AutoBridge ENET"]);
    run("netsh", &["advfirewall", "firewall", "add", "rule", "name=AutoBridge ENET",
                   "dir=in", "action=allow", "protocol=UDP", "localport=67", "profile=any", "enable=yes"]);
    run("netsh", &["advfirewall", "firewall", "add", "rule", "name=AutoBridge ENET",
                   "dir=in", "action=allow", "remoteip=10.42.0.0/24", "profile=any", "enable=yes"]);
}
#[cfg(windows)]
fn bind_socket_to_iface(sock: &UdpSocket, iface: &str) {
    use std::os::windows::io::AsRawSocket;
    const IPPROTO_IP: i32 = 0;
    const IP_UNICAST_IF: i32 = 31; // ws2ipdef.h
    let idx = match iface_index(iface) {
        Some(i) => i,
        None => { elog!("[enet_dhcpd] indice scheda '{iface}' non trovato"); return; }
    };
    // IP_UNICAST_IF vuole l'indice in NETWORK byte order (big-endian).
    let be = idx.to_be();
    unsafe {
        let r = win_setsockopt(
            sock.as_raw_socket() as usize, IPPROTO_IP, IP_UNICAST_IF,
            &be as *const u32 as *const u8, core::mem::size_of::<u32>() as i32,
        );
        if r != 0 { elog!("[enet_dhcpd] IP_UNICAST_IF fallito"); }
        else { elog!("[enet_dhcpd] socket legato alla scheda idx {idx}"); }
    }
}
#[cfg(windows)]
#[link(name = "Ws2_32")]
extern "system" {
    #[link_name = "setsockopt"]
    fn win_setsockopt(s: usize, level: i32, optname: i32, optval: *const u8, optlen: i32) -> i32;
}
/// Ricava l'indice di interfaccia dal nome amichevole via `netsh` (fallback).
#[cfg(windows)]
fn iface_index_windows(iface: &str) -> Option<u32> {
    use std::os::windows::process::CommandExt;
    let out = std::process::Command::new("netsh")
        .args(["interface", "ipv4", "show", "interfaces"])
        .creation_flags(0x0800_0000).output().ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    for line in text.lines() {
        // colonne: Idx  Met  MTU  Stato  Nome...
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() >= 5 {
            if let Ok(idx) = cols[0].parse::<u32>() {
                if cols[4..].join(" ") == iface { return Some(idx); }
            }
        }
    }
    None
}


// ─────────────────────────── Unix (macOS) ────────────────────────────
#[cfg(unix)]
fn open_firewall() {} // macOS: nessun firewall in ingresso da configurare
#[cfg(unix)]
fn configure_iface(iface: &str) {
    let _ = std::process::Command::new("ifconfig")
        .args([iface, "inet", &SERVER_IP.to_string(), "netmask", &NETMASK.to_string()])
        .status();
}
#[cfg(unix)]
fn reset_iface(iface: &str) {
    let _ = std::process::Command::new("ifconfig").args([iface, "inet", "0.0.0.0"]).status();
}
#[cfg(unix)]
fn add_static_arp(_iface: &str, ip: Ipv4Addr, mac: &[u8; 6]) {
    let _ = std::process::Command::new("arp").args(["-s", &ip.to_string(), &mac_str(mac)]).status();
}
#[cfg(unix)]
fn bind_socket_to_iface(sock: &UdpSocket, iface: &str) {
    use std::os::unix::io::AsRawFd;
    const IPPROTO_IP: i32 = 0;
    const IP_BOUND_IF: i32 = 25;
    let cname = match std::ffi::CString::new(iface) { Ok(c) => c, Err(_) => return };
    unsafe {
        let idx = unix_if_nametoindex(cname.as_ptr());
        if idx == 0 { return; }
        let r = unix_setsockopt(sock.as_raw_fd(), IPPROTO_IP, IP_BOUND_IF,
            &idx as *const u32 as *const core::ffi::c_void, core::mem::size_of::<u32>() as u32);
        if r != 0 { elog!("[enet_dhcpd] IP_BOUND_IF fallito"); }
    }
}
#[cfg(unix)]
extern "C" {
    #[link_name = "if_nametoindex"]
    fn unix_if_nametoindex(ifname: *const core::ffi::c_char) -> u32;
    #[link_name = "setsockopt"]
    fn unix_setsockopt(fd: i32, level: i32, name: i32, val: *const core::ffi::c_void, len: u32) -> i32;
}

// ─────────────────────────── Comune ────────────────────────────
fn oui_name(mac: &[u8; 6]) -> &'static str {
    if mac[0..3] == OUI_TI { "Texas Instruments / gateway" }
    else if mac[0..3] == OUI_LG { "LG / head unit" }
    else { "sconosciuto" }
}
fn mac_str(m: &[u8; 6]) -> String {
    m.iter().map(|b| format!("{b:02x}")).collect::<Vec<_>>().join(":")
}
#[cfg(windows)]
fn mac_str_dash(m: &[u8; 6]) -> String {
    m.iter().map(|b| format!("{b:02x}")).collect::<Vec<_>>().join("-")
}

fn parse_opts(pkt: &[u8]) -> HashMap<u8, Vec<u8>> {
    let mut out = HashMap::new();
    let mut i = 240;
    while i < pkt.len() {
        let t = pkt[i];
        if t == 255 { break; }
        if t == 0 { i += 1; continue; }
        if i + 1 >= pkt.len() { break; }
        let l = pkt[i + 1] as usize;
        if i + 2 + l > pkt.len() { break; }
        out.insert(t, pkt[i + 2..i + 2 + l].to_vec());
        i += 2 + l;
    }
    out
}

fn build_reply(xid: &[u8; 4], mac: &[u8; 6], mtype: u8, bflag: bool, yiaddr: Ipv4Addr) -> Vec<u8> {
    let mut p = Vec::with_capacity(300);
    p.extend_from_slice(&[0x02, 0x01, 0x06, 0x00]);
    p.extend_from_slice(xid);
    p.extend_from_slice(&[0x00, 0x00]);
    p.extend_from_slice(if bflag { &[0x80, 0x00] } else { &[0x00, 0x00] });
    p.extend_from_slice(&Ipv4Addr::UNSPECIFIED.octets());
    p.extend_from_slice(&yiaddr.octets());
    p.extend_from_slice(&SERVER_IP.octets());
    p.extend_from_slice(&Ipv4Addr::UNSPECIFIED.octets());
    p.extend_from_slice(mac);
    p.extend_from_slice(&[0u8; 10]);
    p.extend_from_slice(&[0u8; 64]);
    p.extend_from_slice(&[0u8; 128]);
    p.extend_from_slice(&[99, 130, 83, 99]);
    p.extend_from_slice(&[53, 1, mtype]);
    p.extend_from_slice(&[54, 4]); p.extend_from_slice(&SERVER_IP.octets());
    p.extend_from_slice(&[51, 4]); p.extend_from_slice(&LEASE_SECS.to_be_bytes());
    p.extend_from_slice(&[1, 4]);  p.extend_from_slice(&NETMASK.octets());
    p.extend_from_slice(&[3, 4]);  p.extend_from_slice(&SERVER_IP.octets());
    p.push(255);
    p
}

fn write_state(path: &str, iface: &str, leases: &HashMap<[u8; 6], Lease>) {
    let mut gw = String::new();
    let mut items = Vec::new();
    for (mac, l) in leases {
        if l.is_gateway { gw = l.ip.to_string(); }
        items.push(format!("{{\"mac\":\"{}\",\"ip\":\"{}\",\"gateway\":{}}}", mac_str(mac), l.ip, l.is_gateway));
    }
    let json = format!(
        "{{\"iface\":\"{iface}\",\"server_ip\":\"{SERVER_IP}\",\"gateway_ip\":\"{gw}\",\"leases\":[{}]}}",
        items.join(",")
    );
    if path.is_empty() { return; }
    // Scrittura atomica: l'app non legge mai un file a metà.
    let tmp = format!("{path}.tmp");
    if fs::write(&tmp, &json).is_ok() && fs::rename(&tmp, path).is_err() {
        let _ = fs::write(path, &json);
    }
    elog!("[enet_dhcpd] stato aggiornato — {} lease, gateway TI = {gw}", leases.len());
}
