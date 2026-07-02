//! enet_dhcpd — server DHCP minimale per la rete ENET BMW (versione Windows).
//!
//! Mette il PC come DHCP server sull'interfaccia ENET: la centralina BMW
//! richiede un IP e noi gliene assegniamo uno NOTO su una subnet routable
//! (10.42.0.0/24). Così l'IP del gateway è deterministico.
//!
//! Va eseguito come Amministratore (porta 67 + configurazione interfaccia).
//! Uso:  enet_dhcpd <interfaccia> <file_stato> <file_stop>
//!
//! Le operazioni di sistema (config IP, ARP, binding interfaccia) hanno una
//! implementazione per Windows e una per Unix (macOS) per poter compilare/testare
//! su entrambe; la versione di produzione è Windows.

use std::collections::HashMap;
use std::fs;
use std::net::{Ipv4Addr, UdpSocket};
use std::time::Duration;

const SERVER_IP: Ipv4Addr = Ipv4Addr::new(10, 42, 0, 1);
const NETMASK:   Ipv4Addr = Ipv4Addr::new(255, 255, 255, 0);
const POOL_BASE: u8 = 50;
const GATEWAY_IP: Ipv4Addr = Ipv4Addr::new(10, 42, 0, 10);
const LEASE_SECS: u32 = 3600;

const OUI_TI: [u8; 3] = [0x04, 0x25, 0xe8]; // Texas Instruments = gateway BMW (ZGW)
const OUI_LG: [u8; 3] = [0xb4, 0xe3, 0xd0]; // LG = head unit

struct Lease { ip: Ipv4Addr, is_gateway: bool }

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let iface = args.get(1).cloned().unwrap_or_default();
    let state_file = args.get(2).cloned().unwrap_or_default();
    let stop_file = args.get(3).cloned().unwrap_or_default();

    eprintln!("[enet_dhcpd] interfaccia '{iface}', stato -> {state_file}");

    // Configura l'interfaccia ENET con l'IP server.
    configure_iface(&iface);
    eprintln!("[enet_dhcpd] {iface} = {SERVER_IP}/{NETMASK}");

    let sock = UdpSocket::bind(("0.0.0.0", 67)).expect("bind UDP 67 (serve Amministratore)");
    sock.set_broadcast(true).ok();
    sock.set_read_timeout(Some(Duration::from_millis(800))).ok();

    // CRUCIALE: forza l'output delle risposte sull'interfaccia ENET, non su
    // quella di default (Wi-Fi). Senza, l'OFFER non raggiunge la centralina.
    bind_socket_to_iface(&sock, &iface);

    let mut leases: HashMap<[u8; 6], Lease> = HashMap::new();
    let mut next_pool: u8 = POOL_BASE;
    let mut buf = [0u8; 2048];

    eprintln!("[enet_dhcpd] in ascolto su porta 67...");
    loop {
        if !stop_file.is_empty() && std::path::Path::new(&stop_file).exists() {
            eprintln!("[enet_dhcpd] stop richiesto — ripristino {iface}");
            reset_iface(&iface);
            let _ = fs::remove_file(&stop_file);
            let _ = fs::remove_file(&state_file);
            return;
        }

        let (n, _from) = match sock.recv_from(&mut buf) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if n < 240 { continue; }
        let pkt = &buf[..n];
        let xid = [pkt[4], pkt[5], pkt[6], pkt[7]];
        let bflag = pkt[10] & 0x80 != 0;
        let mut mac = [0u8; 6];
        mac.copy_from_slice(&pkt[28..34]);
        let opts = parse_opts(pkt);
        let mtype = opts.get(&53).and_then(|v| v.first().copied()).unwrap_or(0);

        let entry_ip = {
            if let Some(l) = leases.get(&mac) { l.ip } else {
                let is_gw = mac[0..3] == OUI_TI;
                let ip = if is_gw { GATEWAY_IP } else {
                    let ip = Ipv4Addr::new(10, 42, 0, next_pool);
                    next_pool = next_pool.saturating_add(1);
                    ip
                };
                leases.insert(mac, Lease { ip, is_gateway: is_gw });
                ip
            }
        };

        let vendor = oui_name(&mac);
        match mtype {
            1 => {
                eprintln!("← DISCOVER {}  [{vendor}] bcast_flag={} -> OFFER {entry_ip}", mac_str(&mac), bflag);
                let reply = build_reply(&xid, &mac, 2, bflag, entry_ip);
                send_reply(&sock, &reply, bflag, entry_ip, &iface, &mac);
            }
            3 => {
                eprintln!("← REQUEST {}  [{vendor}] -> ACK {entry_ip}", mac_str(&mac));
                let reply = build_reply(&xid, &mac, 5, bflag, entry_ip);
                send_reply(&sock, &reply, bflag, entry_ip, &iface, &mac);
                write_state(&state_file, &iface, &leases);
            }
            _ => {}
        }
    }
}

fn send_reply(sock: &UdpSocket, reply: &[u8], bflag: bool, ip: Ipv4Addr, iface: &str, mac: &[u8; 6]) {
    let _ = sock.send_to(reply, ("255.255.255.255", 68));
    if !bflag {
        add_static_arp(iface, ip, mac);
        let _ = sock.send_to(reply, (ip, 68));
    }
}

// ─────────────────────────── Windows ────────────────────────────
#[cfg(windows)]
fn configure_iface(iface: &str) {
    // netsh interface ipv4 set address name="<iface>" static <ip> <mask>
    let _ = std::process::Command::new("netsh")
        .args(["interface", "ipv4", "set", "address",
               &format!("name={iface}"), "static",
               &SERVER_IP.to_string(), &NETMASK.to_string()])
        .status();
}
#[cfg(windows)]
fn reset_iface(iface: &str) {
    let _ = std::process::Command::new("netsh")
        .args(["interface", "ipv4", "set", "address",
               &format!("name={iface}"), "source=dhcp"])
        .status();
}
#[cfg(windows)]
fn add_static_arp(iface: &str, ip: Ipv4Addr, mac: &[u8; 6]) {
    // netsh interface ipv4 add neighbors "<iface>" <ip> <aa-bb-cc-dd-ee-ff>
    let _ = std::process::Command::new("netsh")
        .args(["interface", "ipv4", "add", "neighbors",
               iface, &ip.to_string(), &mac_str_dash(mac)])
        .status();
}
#[cfg(windows)]
fn bind_socket_to_iface(sock: &UdpSocket, iface: &str) {
    use std::os::windows::io::AsRawSocket;
    const IPPROTO_IP: i32 = 0;
    const IP_UNICAST_IF: i32 = 31; // ws2ipdef.h
    let idx = match iface_index_windows(iface) {
        Some(i) => i,
        None => { eprintln!("[enet_dhcpd] indice interfaccia '{iface}' non trovato"); return; }
    };
    // IP_UNICAST_IF vuole l'indice in NETWORK byte order (big-endian).
    let be = idx.to_be();
    unsafe {
        let r = win_setsockopt(
            sock.as_raw_socket() as usize, IPPROTO_IP, IP_UNICAST_IF,
            &be as *const u32 as *const u8, core::mem::size_of::<u32>() as i32,
        );
        if r != 0 { eprintln!("[enet_dhcpd] IP_UNICAST_IF fallito"); }
        else { eprintln!("[enet_dhcpd] socket legato a '{iface}' (idx {idx})"); }
    }
}
#[cfg(windows)]
#[link(name = "Ws2_32")]
extern "system" {
    #[link_name = "setsockopt"]
    fn win_setsockopt(s: usize, level: i32, optname: i32, optval: *const u8, optlen: i32) -> i32;
}
/// Ricava l'indice di interfaccia dal nome amichevole via `netsh`.
#[cfg(windows)]
fn iface_index_windows(iface: &str) -> Option<u32> {
    let out = std::process::Command::new("netsh")
        .args(["interface", "ipv4", "show", "interfaces"]).output().ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    for line in text.lines() {
        // colonne: Idx  Met  MTU  State  Name...
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() >= 5 {
            if let Ok(idx) = cols[0].parse::<u32>() {
                // Il nome è tutto ciò che segue la 5ª colonna (può avere spazi)
                let name = line.splitn(5, char::is_whitespace)
                    .nth(4).map(|s| s.trim()).unwrap_or("");
                // gestisci nomi con spazi: ricostruisci dai cols dalla 5ª in poi
                let name_full = cols[4..].join(" ");
                if name == iface || name_full == iface {
                    return Some(idx);
                }
            }
        }
    }
    None
}

// ─────────────────────────── Unix (macOS) ────────────────────────────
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
        if r != 0 { eprintln!("[enet_dhcpd] IP_BOUND_IF fallito"); }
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
    let _ = fs::write(path, json);
    eprintln!("[enet_dhcpd] stato aggiornato — gateway = {gw}");
}
