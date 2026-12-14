import { useState, useEffect, useRef } from "react";
import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";

// ── Types ──────────────────────────────────────────────────────────────────────
interface QualityStats {
  latency_ms: number;
  packet_loss_pct: number;
  uptime_secs: number;
  quality: "Excellent" | "Good" | "Unstable" | "Critical";
}
type EnetState = "Disconnected" | "Searching" | "CarDetected";
type ConnStatus =
  | "Disconnected"
  | "ScanningEnet"
  | "ConnectingDoip"
  | "ReadingVin"
  | "ConnectingRelay"
  | "WaitingPeer"
  | "Reconnecting"
  | "Connected";

interface LogEntry {
  timestamp: string;
  level: string;
  message: string;
}

interface TestResult {
  success: boolean;
  pings_sent: number;
  pings_received: number;
  packet_loss_pct: number;
  latency_min_ms: number;
  latency_max_ms: number;
  latency_avg_ms: number;
  jitter_ms: number;
  download_mbps: number;
  upload_mbps: number;
  rating: "Eccellente" | "Buona" | "Scarsa" | "Assente";
  error: string | null;
}

interface AdvancedConfig {
  relay_url: string;
  ws_port: number;
  doip_port: number;
  src_addr: string;
  tgt_addr: string;
  manual_interface: string;
  debug_mode: boolean;
}

// Password modalità sviluppatore (cambiala qui)
const DEV_PASSWORD = "bmw-dev";

// ── Helpers ────────────────────────────────────────────────────────────────────
function enetStateColor(s: EnetState): string {
  if (s === "Disconnected") return "#ff4060";
  if (s === "Searching") return "#ffaa00";
  return "#00e87a";
}
function enetStateLabel(s: EnetState): string {
  if (s === "Disconnected") return "Auto non rilevata";
  if (s === "Searching") return "Ricerca ENET...";
  return "Auto rilevata";
}
function connStatusColor(s: ConnStatus): string {
  if (s === "Disconnected") return "#ff4060";
  if (s === "Connected") return "#00e87a";
  return "#ffaa00";
}
function connStatusLabel(s: ConnStatus): string {
  if (s === "Disconnected") return "Non connesso";
  if (s === "Connected") return "Tecnico connesso";
  if (s === "WaitingPeer") return "In attesa del tecnico";
  if (s === "Reconnecting") return "Riconnessione...";
  return "Connessione in corso...";
}
function qualityLabel(q: QualityStats["quality"]): string {
  if (q === "Excellent") return "Ottima";
  if (q === "Good") return "Buona";
  if (q === "Unstable") return "Instabile";
  return "Critica";
}
function formatUptime(secs: number): string {
  const h = Math.floor(secs / 3600);
  const m = Math.floor((secs % 3600) / 60);
  const s = secs % 60;
  return [h, m, s].map((v) => String(v).padStart(2, "0")).join(":");
}
function logLevelColor(level: string): string {
  if (level === "ERROR") return "#ff4060";
  if (level === "WARN") return "#ffaa00";
  if (level === "INFO") return "#00e87a";
  return "#8899aa";
}

// Le strisce BMW M coprono tutto lo sfondo (stile wallpaper ufficiale).
// Tre bande parallele oblique a ~35°, larghezza uguale, che si ripetono.
// Sotto l'UI c'è un overlay scuro semi-trasparente per la leggibilità.

// ── Styles (inline) ────────────────────────────────────────────────────────────
const styles: Record<string, React.CSSProperties> = {
  root: {
    height: "100vh",
    // Sfondo nero puro con le 3 strisce BMW M che attraversano in diagonale (-45°)
    // Colori esatti: azzurro chiaro #5BB8E4 | blu scuro #1B3F94 | rosso #DC0A1E
    // Le strisce occupano la parte centrale-destra, nero sul resto (come il wallpaper)
    background: `
      linear-gradient(
        -45deg,
        #000 27%,
        #5BB8E4 27%, #5BB8E4 45%,
        #1B3F94 45%, #1B3F94 56%,
        #DC0A1E 56%, #DC0A1E 66%,
        #000 66%
      )
    `,
    color: "#e6edf3",
    fontFamily: "'Inter', 'Segoe UI', system-ui, sans-serif",
    display: "flex",
    flexDirection: "column",
    boxSizing: "border-box",
    overflow: "hidden",
    position: "relative" as const,
  },
  // Overlay leggero solo per uniformare la leggibilità nei pannelli
  bgOverlay: {
    position: "absolute" as const,
    inset: 0,
    background: "rgba(0, 0, 0, 0.55)",
    zIndex: 0,
  },
  card: {
    flex: 1,
    display: "flex",
    flexDirection: "column",
    gap: "13px",
    position: "relative" as const,
    zIndex: 1,
    padding: "22px 22px 18px",
    overflow: "hidden",
  },
  header: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    marginBottom: "4px",
  },
  logoRow: {
    display: "flex",
    alignItems: "center",
    gap: "10px",
  },
  logoMark: {
    width: "32px",
    height: "32px",
    borderRadius: "8px",
    background: "linear-gradient(135deg, #5BB8E4, #1B3F94)",
    display: "flex",
    alignItems: "center",
    justifyContent: "center",
    fontSize: "14px",
    fontWeight: 800,
    color: "#fff",
    letterSpacing: "-0.5px",
    flexShrink: 0,
  },
  logoText: {
    fontSize: "20px",
    fontWeight: 700,
    letterSpacing: "-0.5px",
    color: "#e6edf3",
  },
  badge: {
    fontSize: "9px",
    fontWeight: 700,
    letterSpacing: "0.8px",
    color: "#1C69D4",
    border: "1px solid #5BB8E433",
    borderRadius: "5px",
    padding: "2px 7px",
    background: "#5BB8E410",
    textTransform: "uppercase" as const,
  },
  gearBtn: {
    background: "none",
    border: "1px solid #1e2535",
    color: "#566375",
    fontSize: "16px",
    cursor: "pointer",
    padding: "6px 8px",
    borderRadius: "10px",
    transition: "color 0.2s, border-color 0.2s, background 0.2s",
    lineHeight: 1,
  },
  divider: {
    height: "1px",
    background: "linear-gradient(90deg, transparent, #1e2535 30%, #1e2535 70%, transparent)",
    margin: "2px 0",
  },
  vinPanel: {
    background: "linear-gradient(135deg, rgba(15,21,32,0.90) 0%, rgba(19,28,43,0.90) 100%)",
    borderRadius: "14px",
    padding: "18px 22px",
    display: "flex",
    flexDirection: "column",
    alignItems: "center",
    gap: "5px",
    border: "1px solid #5BB8E418",
    boxShadow: "0 0 0 1px #5BB8E408 inset",
    position: "relative" as const,
    overflow: "hidden",
  },
  vinGlow: {
    position: "absolute" as const,
    top: "-40px",
    left: "50%",
    transform: "translateX(-50%)",
    width: "200px",
    height: "100px",
    background: "radial-gradient(ellipse, #5BB8E418 0%, transparent 70%)",
    pointerEvents: "none",
  },
  vinLabel: {
    fontSize: "9px",
    fontWeight: 700,
    letterSpacing: "2px",
    color: "#566375",
    textTransform: "uppercase" as const,
  },
  vinText: {
    fontSize: "16px",
    fontWeight: 600,
    letterSpacing: "3px",
    fontFamily: "'JetBrains Mono', 'Fira Code', 'Courier New', monospace",
    color: "#e6edf3",
    textShadow: "0 0 20px #5BB8E440",
  },
  vinShimmer: {
    fontSize: "16px",
    fontWeight: 600,
    letterSpacing: "3px",
    fontFamily: "'JetBrains Mono', 'Fira Code', 'Courier New', monospace",
    color: "#566375",
    animation: "shimmer 1.5s ease-in-out infinite",
  },
  vinBrand: {
    fontSize: "11px",
    color: "#566375",
    marginTop: "1px",
    letterSpacing: "1px",
  },
  statusRow: {
    display: "flex",
    gap: "10px",
  },
  statusCard: {
    flex: 1,
    background: "rgba(10,13,20,0.88)",
    border: "1px solid #1e2535",
    borderRadius: "12px",
    padding: "12px 14px",
    display: "flex",
    flexDirection: "column",
    gap: "7px",
    transition: "border-color 0.3s",
  },
  statusCardLabel: {
    fontSize: "9px",
    fontWeight: 700,
    letterSpacing: "1.5px",
    color: "#3d4a5a",
    textTransform: "uppercase" as const,
  },
  statusIndicatorRow: {
    display: "flex",
    alignItems: "center",
    gap: "8px",
  },
  dot: {
    width: "7px",
    height: "7px",
    borderRadius: "50%",
    flexShrink: 0,
  },
  statusText: {
    fontSize: "12px",
    fontWeight: 500,
    color: "#c9d1d9",
  },
  connectBtn: {
    width: "100%",
    height: "54px",
    borderRadius: "27px",
    border: "none",
    fontSize: "15px",
    fontWeight: 700,
    letterSpacing: "0.8px",
    cursor: "pointer",
    display: "flex",
    alignItems: "center",
    justifyContent: "center",
    gap: "10px",
    transition: "opacity 0.2s, transform 0.1s, box-shadow 0.2s",
    textTransform: "uppercase" as const,
  },
  qualityBar: {
    background: "rgba(10,13,20,0.88)",
    border: "1px solid #1e2535",
    borderRadius: "12px",
    padding: "12px 18px",
    display: "grid",
    gridTemplateColumns: "1fr 1fr 1fr 1fr",
    gap: "6px",
  },
  qualityItem: {
    display: "flex",
    flexDirection: "column",
    alignItems: "center",
    gap: "4px",
  },
  qualityItemLabel: {
    fontSize: "8px",
    fontWeight: 700,
    letterSpacing: "0.5px",
    color: "#3d4a5a",
    textTransform: "uppercase" as const,
  },
  qualityItemValue: {
    fontSize: "13px",
    fontWeight: 700,
    color: "#e6edf3",
    fontFamily: "monospace",
  },
  logBox: {
    background: "rgba(7,9,14,0.90)",
    border: "1px solid #1e2535",
    borderRadius: "12px",
    padding: "10px 14px",
    flex: 1,
    minHeight: "60px",
    overflowY: "auto" as const,
    display: "flex",
    flexDirection: "column",
    gap: "3px",
  },
  logLine: {
    display: "flex",
    gap: "8px",
    fontSize: "10px",
    lineHeight: "1.6",
    fontFamily: "'JetBrains Mono', 'Fira Code', monospace",
  },
  logTs: {
    color: "#2d3748",
    flexShrink: 0,
  },
  logMsg: {
    color: "#566375",
    wordBreak: "break-all" as const,
  },
  overlay: {
    position: "fixed" as const,
    inset: 0,
    background: "#060810cc",
    backdropFilter: "blur(12px)",
    display: "flex",
    alignItems: "center",
    justifyContent: "center",
    zIndex: 100,
    padding: "16px",
  },
  advPanel: {
    background: "#0f1520",
    border: "1px solid #1e2535",
    borderRadius: "20px",
    padding: "28px 28px 24px",
    width: "100%",
    maxWidth: "420px",
    maxHeight: "90vh",
    overflowY: "auto" as const,
    display: "flex",
    flexDirection: "column",
    gap: "18px",
    boxShadow: "0 32px 100px #00000080",
  },
  advHeader: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    marginBottom: "4px",
  },
  advTitle: {
    fontSize: "16px",
    fontWeight: 700,
    color: "#e6edf3",
  },
  closeBtn: {
    background: "none",
    border: "1px solid #1e2535",
    color: "#566375",
    fontSize: "18px",
    cursor: "pointer",
    padding: "3px 8px",
    borderRadius: "8px",
    lineHeight: 1,
  },
  fieldGroup: {
    display: "flex",
    flexDirection: "column",
    gap: "6px",
  },
  fieldLabel: {
    fontSize: "10px",
    fontWeight: 700,
    letterSpacing: "0.8px",
    color: "#566375",
    textTransform: "uppercase" as const,
  },
  input: {
    background: "#080c14",
    border: "1px solid #1e2535",
    borderRadius: "10px",
    padding: "10px 14px",
    color: "#e6edf3",
    fontSize: "14px",
    fontFamily: "inherit",
    outline: "none",
    width: "100%",
    boxSizing: "border-box" as const,
    transition: "border-color 0.2s",
  },
  toggleRow: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
  },
  toggleLabel: {
    fontSize: "14px",
    color: "#c9d1d9",
    fontWeight: 500,
  },
  saveBtn: {
    width: "100%",
    height: "44px",
    borderRadius: "22px",
    border: "none",
    background: "linear-gradient(135deg, #5BB8E4, #1B3F94)",
    color: "#fff",
    fontSize: "14px",
    fontWeight: 700,
    cursor: "pointer",
    transition: "opacity 0.2s",
    marginTop: "4px",
    letterSpacing: "0.5px",
  },
  exportBtn: {
    width: "100%",
    height: "40px",
    borderRadius: "10px",
    border: "1px solid #1e2535",
    background: "none",
    color: "#566375",
    fontSize: "13px",
    fontWeight: 600,
    cursor: "pointer",
    transition: "border-color 0.2s, color 0.2s",
  },
};

// ── Spinner ────────────────────────────────────────────────────────────────────
function Spinner() {
  return (
    <span
      style={{
        display: "inline-block",
        width: "18px",
        height: "18px",
        border: "2px solid #0d111766",
        borderTop: "2px solid #0d1117",
        borderRadius: "50%",
        animation: "spin 0.7s linear infinite",
      }}
    />
  );
}

// ── Toggle ─────────────────────────────────────────────────────────────────────
function Toggle({ checked, onChange }: { checked: boolean; onChange: (v: boolean) => void }) {
  return (
    <div
      onClick={() => onChange(!checked)}
      style={{
        width: "44px",
        height: "24px",
        borderRadius: "12px",
        background: checked ? "#00c8ff" : "#30363d",
        position: "relative",
        cursor: "pointer",
        transition: "background 0.2s",
        flexShrink: 0,
      }}
    >
      <div
        style={{
          position: "absolute",
          top: "3px",
          left: checked ? "23px" : "3px",
          width: "18px",
          height: "18px",
          borderRadius: "50%",
          background: "#fff",
          transition: "left 0.2s",
        }}
      />
    </div>
  );
}

// ── App ────────────────────────────────────────────────────────────────────────
export default function App() {
  const [enetState, setEnetState] = useState<EnetState>("Disconnected");
  const [gatewayIp, setGatewayIp] = useState<string | null>(null);
  const [connStatus, setConnStatus] = useState<ConnStatus>("Disconnected");
  const [vin, setVin] = useState<string | null>(null);
  const [sessionCode, setSessionCode] = useState<string>("");
  const [carUnplugged, setCarUnplugged] = useState(false);
  const [isReconnecting, setIsReconnecting] = useState(false);
  const [quality, setQuality] = useState<QualityStats | null>(null);
  const [logs, setLogs] = useState<LogEntry[]>([]);
  const [showAdvanced, setShowAdvanced] = useState(false);
  const [isConnecting, setIsConnecting] = useState(false);
  const [testResult, setTestResult] = useState<TestResult | null>(null);
  const [isTesting, setIsTesting] = useState(false);
  const [relayResult, setRelayResult] = useState<{ success: boolean; latency_ms: number; relay_url: string; error: string | null } | null>(null);
  const [isTestingRelay, setIsTestingRelay] = useState(false);
  const [netPerm, setNetPerm] = useState<"granted" | "unknown" | "denied" | "checking">("checking");
  const [netBannerDismissed, setNetBannerDismissed] = useState(false);
  const [report, setReport] = useState<string | null>(null);
  const [isGeneratingReport, setIsGeneratingReport] = useState(false);
  const [devUnlocked, setDevUnlocked] = useState(false);
  const [devPwInput, setDevPwInput] = useState("");
  const [devError, setDevError] = useState(false);
  const logRef = useRef<HTMLDivElement>(null);

  const [config, setConfig] = useState<AdvancedConfig>({
    relay_url: "ws://localhost:3001",
    ws_port: 8765,
    doip_port: 13400,
    src_addr: "0x0E00",
    tgt_addr: "0x0001",
    manual_interface: "",
    debug_mode: false,
  });

  const isConnected = connStatus === "Connected";
  // Sessione aperta (anche in attesa del tecnico o in riconnessione): il
  // pulsante deve permettere di DISCONNETTERE, non restare bloccato.
  const sessionActive = isConnected || !!sessionCode ||
    connStatus === "WaitingPeer" || connStatus === "Reconnecting";
  const isReadingVin = connStatus === "ReadingVin";

  useEffect(() => {
    const unlisten: Array<() => void> = [];

    listen<{ state: EnetState; interface_name?: string; ip?: string; gateway_ip?: string }>("enet_status", (e) => {
      setEnetState(e.payload.state);
      if (e.payload.gateway_ip) setGatewayIp(`${e.payload.gateway_ip}:6801`);
      else setGatewayIp(null);
    }).then((u) => unlisten.push(u));

    listen<string>("vin_detected", (e) => {
      setVin(e.payload);
    }).then((u) => unlisten.push(u));

    listen<string>("session_code", (e) => {
      setSessionCode(e.payload);
    }).then((u) => unlisten.push(u));

    listen<ConnStatus>("connection_status", (e) => {
      setConnStatus(e.payload);
      if (e.payload === "Connected" || e.payload === "Disconnected" ||
          e.payload === "WaitingPeer" || e.payload === "Reconnecting") {
        setIsConnecting(false);
      }
    }).then((u) => unlisten.push(u));

    listen<QualityStats>("quality_stats", (e) => {
      setQuality(e.payload);
    }).then((u) => unlisten.push(u));

    listen<LogEntry>("log_entry", (e) => {
      setLogs((prev) => [...prev.slice(-99), e.payload]);
    }).then((u) => unlisten.push(u));

    return () => unlisten.forEach((u) => u());
  }, []);

  // Nessuna scansione automatica: il rilevamento ENET avviene solo quando
  // l'utente preme "Connetti" (vedi handleConnect). Lo stato ENET viene poi
  // aggiornato dagli eventi "enet_status" emessi dal backend durante connect().

  // Controllo permesso Rete Locale all'avvio
  async function checkNetPerm() {
    setNetPerm("checking");
    try {
      const r = await invoke<string>("check_local_network");
      setNetPerm((r as "granted" | "unknown" | "denied") ?? "unknown");
    } catch {
      setNetPerm("unknown");
    }
  }
  useEffect(() => { checkNetPerm(); }, []);

  // Durante una sessione attiva controlla che l'auto resti collegata.
  useEffect(() => {
    if (!sessionCode) { setCarUnplugged(false); return; }
    let stop = false;
    async function check() {
      try {
        const present = await invoke<boolean>("car_present");
        if (!stop) setCarUnplugged(!present);
      } catch {}
    }
    check();
    const t = setInterval(check, 4000);
    return () => { stop = true; clearInterval(t); };
  }, [sessionCode]);

  async function handleReconnect() {
    setIsReconnecting(true);
    try {
      const ok = await invoke<boolean>("recheck_car");
      if (ok) setCarUnplugged(false);
    } catch {}
    finally { setIsReconnecting(false); }
  }

  useEffect(() => {
    if (logRef.current) {
      logRef.current.scrollTop = logRef.current.scrollHeight;
    }
  }, [logs]);

  async function handleConnect() {
    if (sessionActive) {
      try { await invoke("disconnect"); } catch { /* già disconnesso */ }
      setIsConnecting(false);
    } else {
      setIsConnecting(true);
      try {
        await invoke("connect");
      } catch (e) {
        setIsConnecting(false);
        setLogs((prev) => [...prev.slice(-99), {
          timestamp: new Date().toISOString(), level: "ERROR", message: String(e),
        } as LogEntry]);
      }
    }
  }

  async function handleSaveConfig() {
    await invoke("update_advanced_config", {
      relay_url: config.relay_url,
      ws_port: config.ws_port,
      doip_port: config.doip_port,
      src_addr: config.src_addr,
      tgt_addr: config.tgt_addr,
      manual_interface: config.manual_interface,
      debug_mode: config.debug_mode,
    });
    setShowAdvanced(false);
  }

  async function handleExportLogs() {
    await invoke("export_logs");
  }

  async function handleTestConnection() {
    setIsTesting(true);
    setTestResult(null);
    try {
      const result = await invoke<TestResult>("test_connection");
      setTestResult(result);
    } catch (e) {
      setTestResult({
        success: false,
        pings_sent: 0,
        pings_received: 0,
        packet_loss_pct: 100,
        latency_min_ms: 0,
        latency_max_ms: 0,
        latency_avg_ms: 0,
        jitter_ms: 0,
        download_mbps: 0,
        upload_mbps: 0,
        rating: "Assente",
        error: String(e),
      });
    } finally {
      setIsTesting(false);
    }
  }

  function handleDevUnlock() {
    if (devPwInput === DEV_PASSWORD) {
      setDevUnlocked(true);
      setDevError(false);
      setDevPwInput("");
    } else {
      setDevError(true);
    }
  }

  async function handleDevReport() {
    setIsGeneratingReport(true);
    setReport(null);
    try {
      const r = await invoke<string>("dev_report");
      setReport(r);
    } catch (e) {
      setReport(`Errore generazione report:\n${String(e)}`);
    } finally {
      setIsGeneratingReport(false);
    }
  }

  async function handleTestRelay() {
    setIsTestingRelay(true);
    setRelayResult(null);
    try {
      const result = await invoke<{ success: boolean; latency_ms: number; relay_url: string; error: string | null }>("test_relay");
      setRelayResult(result);
    } catch (e) {
      setRelayResult({ success: false, latency_ms: 0, relay_url: "", error: String(e) });
    } finally {
      setIsTestingRelay(false);
    }
  }

  const busy = isConnecting && !sessionActive;
  const connectBtnBg = sessionActive
    ? "#C0272D"
    : busy
    ? "linear-gradient(135deg, #0f1a2e, #1a1030)"
    : "linear-gradient(135deg, #5BB8E4 0%, #1B3F94 50%, #DC0A1E 100%)";
  const connectBtnColor = busy ? "#566375" : "#fff";
  const connectBtnText = sessionActive ? "DISCONNETTI" : busy ? "CONNESSIONE..." : "CONNETTI";
  const connectBtnShadow = sessionActive
    ? "0 8px 24px #DC0A1E33"
    : busy
    ? "none"
    : "0 8px 32px #5BB8E440, 0 2px 8px #1B3F9430";

  // Mostra solo i messaggi rilevanti per l'utente; nascondi il rumore tecnico
  // (INFO / DOIP / DEBUG) dalla vista utente.
  const visibleLogs = logs
    .filter((e) => e.level === "USER" || e.level === "WARN" || e.level === "ERROR")
    .slice(-8);

  return (
    <>
      <style>{`
        @keyframes spin { to { transform: rotate(360deg); } }
        @keyframes pulse { 0%,100% { box-shadow: 0 0 0 0 #5BB8E440, 0 8px 32px #5BB8E418; } 50% { box-shadow: 0 0 0 14px #5BB8E400, 0 8px 32px #1B3F9420; } }
        @keyframes shimmer { 0%,100% { opacity: 1; } 50% { opacity: 0.35; } }
        @keyframes dotpulse { 0%,100% { opacity:1; } 50% { opacity:0.3; } }
        * { box-sizing: border-box; margin: 0; padding: 0; }
        body { background: #0a0e17; }
        ::-webkit-scrollbar { width: 4px; }
        ::-webkit-scrollbar-track { background: transparent; }
        ::-webkit-scrollbar-thumb { background: #1e2535; border-radius: 4px; }
        input:focus { border-color: #1C69D4 !important; outline: none; }
        button:hover { opacity: 0.88; }
      `}</style>

      <div style={styles.root}>
      <div style={styles.bgOverlay} />
      <div style={styles.card}>

          {/* Header */}
          <div style={styles.header}>
            <div style={styles.logoRow}>
              <div style={styles.logoMark}>AB</div>
              <span style={styles.logoText}>AutoBridge <span style={{ color: "#5BB8E4" }}>Win</span></span>
              <span style={styles.badge}>ENET · Cliente</span>
            </div>
            <button
              style={styles.gearBtn}
              onClick={() => setShowAdvanced(true)}
              title="Impostazioni avanzate"
            >
              ⚙
            </button>
          </div>

          <div style={styles.divider} />

          {/* Banner permesso Rete Locale */}
          {netPerm !== "granted" && netPerm !== "checking" && !netBannerDismissed && (
            <div style={{
              background: "rgba(255,170,0,0.08)",
              border: "1px solid rgba(255,170,0,0.35)",
              borderRadius: "12px",
              padding: "12px 14px",
              display: "flex",
              flexDirection: "column",
              gap: "8px",
            }}>
              <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}>
                <span style={{ fontSize: "13px", fontWeight: 700, color: "#ffaa00" }}>
                  ⚠ Permesso Rete Locale non confermato
                </span>
                <button
                  onClick={() => setNetBannerDismissed(true)}
                  style={{ background: "none", border: "none", color: "#8899aa",
                           fontSize: "14px", cursor: "pointer", lineHeight: 1 }}
                >✕</button>
              </div>
              <span style={{ fontSize: "11.5px", color: "#c8b890", lineHeight: 1.5 }}>
                Senza questo permesso macOS blocca il rilevamento della BMW via cavo ENET.
                Apri Impostazioni → Privacy e sicurezza → Rete locale e attiva
                <b> AutoBridge Win</b>, poi premi Riprova.
              </span>
              <div style={{ display: "flex", gap: "8px" }}>
                <button
                  onClick={() => invoke("open_local_network_settings")}
                  style={{
                    flex: 1, padding: "8px 0", borderRadius: "9px",
                    border: "1px solid rgba(255,170,0,0.45)", background: "rgba(255,170,0,0.12)",
                    color: "#ffaa00", fontSize: "12px", fontWeight: 600, cursor: "pointer",
                  }}
                >Apri Impostazioni</button>
                <button
                  onClick={checkNetPerm}
                  style={{
                    flex: 1, padding: "8px 0", borderRadius: "9px",
                    border: "1px solid #30363d", background: "none",
                    color: "#8899aa", fontSize: "12px", fontWeight: 600, cursor: "pointer",
                  }}
                >↻ Riprova</button>
              </div>
            </div>
          )}

          {/* Codice sessione (da comunicare al tecnico Windows) */}
          {sessionCode && (
            <div style={{
              background: "linear-gradient(135deg, rgba(91,184,228,0.12), rgba(27,63,148,0.12))",
              border: "1px solid rgba(91,184,228,0.4)",
              borderRadius: "14px",
              padding: "14px 18px",
              display: "flex",
              flexDirection: "column",
              gap: "6px",
              alignItems: "center",
            }}>
              <span style={{ fontSize: "10px", color: "#8db8d8", fontWeight: 700,
                             letterSpacing: "1px", textTransform: "uppercase" }}>
                Codice sessione — comunicalo al tecnico
              </span>
              <span style={{ fontSize: "34px", fontWeight: 800, letterSpacing: "8px",
                             fontFamily: "'SF Mono', Menlo, monospace", color: "#5BB8E4",
                             textShadow: "0 0 18px rgba(91,184,228,0.5)" }}>
                {sessionCode}
              </span>
            </div>
          )}

          {/* Avviso auto scollegata */}
          {carUnplugged && (
            <div style={{
              background: "rgba(255,64,96,0.10)",
              border: "1px solid rgba(255,64,96,0.45)",
              borderRadius: "12px",
              padding: "12px 14px",
              display: "flex",
              flexDirection: "column",
              gap: "8px",
            }}>
              <span style={{ fontSize: "13px", fontWeight: 700, color: "#ff4060" }}>
                ⚠ Auto scollegata
              </span>
              <span style={{ fontSize: "11.5px", color: "#e0a0aa", lineHeight: 1.5 }}>
                Il cavo ENET è stato scollegato. Ricollegalo all'auto e premi Riconnetti
                per riprendere la sessione (senza reinserire il codice su Windows).
              </span>
              <button
                onClick={handleReconnect}
                disabled={isReconnecting}
                style={{
                  padding: "9px 0", borderRadius: "10px",
                  border: "1px solid rgba(255,64,96,0.5)", background: "rgba(255,64,96,0.15)",
                  color: "#ff6070", fontSize: "13px", fontWeight: 700,
                  cursor: isReconnecting ? "not-allowed" : "pointer",
                  display: "flex", alignItems: "center", justifyContent: "center", gap: "8px",
                }}
              >
                {isReconnecting ? (
                  <>
                    <span style={{ display: "inline-block", width: "14px", height: "14px",
                      border: "2px solid rgba(255,64,96,0.3)", borderTop: "2px solid #ff6070",
                      borderRadius: "50%", animation: "spin 0.7s linear infinite" }} />
                    Riconnessione...
                  </>
                ) : "↻ Riconnetti"}
              </button>
            </div>
          )}

          {/* VIN Panel */}
          <div style={styles.vinPanel}>
            <div style={styles.vinGlow} />
            <span style={styles.vinLabel}>Veicolo rilevato</span>
            {isReadingVin && !vin ? (
              <span style={styles.vinShimmer}>Lettura VIN...</span>
            ) : (
              <span style={styles.vinText}>{vin ?? "— — — — — — — — —"}</span>
            )}
            <span style={styles.vinBrand}>BMW</span>
          </div>

          {/* Status Row */}
          <div style={styles.statusRow}>
            <div style={styles.statusCard}>
              <span style={styles.statusCardLabel}>ENET</span>
              <div style={styles.statusIndicatorRow}>
                <div
                  style={{
                    ...styles.dot,
                    background: carUnplugged ? "#ff4060" : enetStateColor(enetState),
                    boxShadow: `0 0 6px ${(carUnplugged ? "#ff4060" : enetStateColor(enetState))}88`,
                  }}
                />
                <span style={{ ...styles.statusText, color: carUnplugged ? "#ff4060" : undefined }}>
                  {carUnplugged ? "Auto scollegata" : enetStateLabel(enetState)}
                </span>
              </div>
              {gatewayIp && enetState === "CarDetected" && !carUnplugged && (
                <span style={{ fontSize: "9px", color: "#00e87a", fontFamily: "monospace", marginTop: "2px" }}>
                  {gatewayIp}
                </span>
              )}
            </div>
            <div style={styles.statusCard}>
              <span style={styles.statusCardLabel}>Connessione</span>
              <div style={styles.statusIndicatorRow}>
                <div
                  style={{
                    ...styles.dot,
                    background: connStatusColor(connStatus),
                    boxShadow: `0 0 6px ${connStatusColor(connStatus)}88`,
                  }}
                />
                <span style={styles.statusText}>{connStatusLabel(connStatus)}</span>
              </div>
            </div>
          </div>

          {/* Connect Button */}
          <button
            style={{
              ...styles.connectBtn,
              background: connectBtnBg,
              color: connectBtnColor,
              boxShadow: connectBtnShadow,
              border: busy ? "1px solid #1e2535" : "none",
              animation: busy ? "pulse 1.6s ease-in-out infinite" : "none",
            }}
            onClick={handleConnect}
          >
            {busy ? <Spinner /> : null}
            {connectBtnText}
          </button>

          {/* Quality Stats */}
          {isConnected && quality && (
            <div style={styles.qualityBar}>
              <div style={styles.qualityItem}>
                <span style={styles.qualityItemLabel}>Latenza</span>
                <span style={styles.qualityItemValue}>{quality.latency_ms} ms</span>
              </div>
              <div style={styles.qualityItem}>
                <span style={styles.qualityItemLabel}>Pacchetti</span>
                <span style={styles.qualityItemValue}>{quality.packet_loss_pct}%</span>
              </div>
              <div style={styles.qualityItem}>
                <span style={styles.qualityItemLabel}>Tempo</span>
                <span style={styles.qualityItemValue}>{formatUptime(quality.uptime_secs)}</span>
              </div>
              <div style={styles.qualityItem}>
                <span style={styles.qualityItemLabel}>Qualità</span>
                <span
                  style={{
                    ...styles.qualityItemValue,
                    color:
                      quality.quality === "Excellent"
                        ? "#00e87a"
                        : quality.quality === "Good"
                        ? "#00c8ff"
                        : quality.quality === "Unstable"
                        ? "#ffaa00"
                        : "#ff4060",
                  }}
                >
                  {qualityLabel(quality.quality)}
                </span>
              </div>
            </div>
          )}

          {/* Avviso sessione attiva */}
          {isConnected && (
            <div style={{
              border: "2px solid #ffaa00",
              borderRadius: "10px",
              padding: "10px 14px",
              background: "rgba(255,170,0,0.08)",
              display: "flex",
              alignItems: "center",
              gap: "10px",
            }}>
              <span style={{ fontSize: "18px", flexShrink: 0 }}>⚠</span>
              <span style={{
                fontSize: "11px",
                fontWeight: 800,
                color: "#ffaa00",
                letterSpacing: "0.6px",
                lineHeight: "1.4",
                textTransform: "uppercase",
              }}>
                Non chiudere questa finestra durante la sessione di controllo
              </span>
            </div>
          )}

          {/* Log */}
          <div style={styles.logBox} ref={logRef}>
            {visibleLogs.length === 0 ? (
              <span style={{ ...styles.logMsg, fontSize: "11px" }}>Nessun log disponibile.</span>
            ) : (
              visibleLogs.map((entry, i) => (
                <div key={i} style={styles.logLine}>
                  <span style={styles.logTs}>{entry.timestamp.slice(11, 19)}</span>
                  <span style={{ color: logLevelColor(entry.level), flexShrink: 0, fontWeight: 600 }}>
                    {entry.level.padEnd(5)}
                  </span>
                  <span style={styles.logMsg}>{entry.message}</span>
                </div>
              ))
            )}
          </div>

          {/* Test Connessione */}
          <button
            onClick={handleTestConnection}
            disabled={isTesting}
            style={{
              width: "100%",
              height: "42px",
              borderRadius: "21px",
              border: "1px solid #30363d",
              background: "none",
              color: isTesting ? "#8899aa" : "#00c8ff",
              fontSize: "13px",
              fontWeight: 600,
              cursor: isTesting ? "not-allowed" : "pointer",
              display: "flex",
              alignItems: "center",
              justifyContent: "center",
              gap: "8px",
              transition: "border-color 0.2s, color 0.2s",
              letterSpacing: "0.3px",
            }}
          >
            {isTesting ? (
              <>
                <span style={{
                  display: "inline-block",
                  width: "14px",
                  height: "14px",
                  border: "2px solid #30363d",
                  borderTop: "2px solid #8899aa",
                  borderRadius: "50%",
                  animation: "spin 0.7s linear infinite",
                }} />
                Test in corso (ping + velocità)...
              </>
            ) : (
              <>◎ Test Connessione</>
            )}
          </button>

          {/* Risultato test */}
          {testResult && (
            <div style={{
              background: testResult.success ? "#0d2518" : "#1a0d10",
              border: `1px solid ${testResult.success ? "#1f4a31" : "#4a1f24"}`,
              borderRadius: "14px",
              padding: "16px 20px",
              display: "flex",
              flexDirection: "column",
              gap: "12px",
            }}>
              {/* Intestazione risultato */}
              <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}>
                <span style={{
                  fontSize: "15px",
                  fontWeight: 700,
                  color: testResult.success ? "#00e87a" : "#ff4060",
                }}>
                  {testResult.success ? "✓ Connessione Internet OK" : "✗ Nessuna connessione Internet"}
                </span>
                {testResult.success && (
                  <span style={{
                    fontSize: "11px",
                    fontWeight: 700,
                    padding: "2px 8px",
                    borderRadius: "6px",
                    background: testResult.rating === "Eccellente" ? "rgba(0,232,122,0.15)"
                              : testResult.rating === "Buona"      ? "rgba(255,170,0,0.15)"
                              : "rgba(255,64,96,0.15)",
                    color: testResult.rating === "Eccellente" ? "#00e87a"
                         : testResult.rating === "Buona"      ? "#ffaa00"
                         : "#ff4060",
                    letterSpacing: "0.4px",
                  }}>
                    {testResult.rating}
                  </span>
                )}
              </div>

              {testResult.error && (
                <span style={{ fontSize: "12px", color: "#ff4060", fontFamily: "monospace" }}>
                  {testResult.error}
                </span>
              )}

              {testResult.success && (
                <div style={{
                  display: "grid",
                  gridTemplateColumns: "1fr 1fr",
                  gap: "10px",
                }}>
                  {[
                    { label: "Download",            value: `${testResult.download_mbps} Mbps`,
                      color: testResult.download_mbps > 50 ? "#00e87a"
                           : testResult.download_mbps > 10 ? "#ffaa00" : "#ff4060" },
                    { label: "Upload",              value: `${testResult.upload_mbps} Mbps`,
                      color: testResult.upload_mbps > 10 ? "#00e87a"
                           : testResult.upload_mbps > 2  ? "#ffaa00" : "#ff4060" },
                    { label: "Ping medio",          value: `${testResult.latency_avg_ms} ms`,
                      color: testResult.latency_avg_ms < 40 ? "#00e87a"
                           : testResult.latency_avg_ms < 120 ? "#ffaa00" : "#ff4060" },
                    { label: "Jitter",              value: `${testResult.jitter_ms} ms`,
                      color: testResult.jitter_ms < 10 ? "#00e87a"
                           : testResult.jitter_ms < 30 ? "#ffaa00" : "#ff4060" },
                    { label: "Perdita pacchetti",   value: `${testResult.packet_loss_pct}%`,
                      color: testResult.packet_loss_pct === 0 ? "#00e87a"
                           : testResult.packet_loss_pct < 20  ? "#ffaa00" : "#ff4060" },
                    { label: "Ping min / max",      value: `${testResult.latency_min_ms} / ${testResult.latency_max_ms} ms` },
                  ].map(({ label, value, color }) => (
                    <div key={label} style={{ display: "flex", flexDirection: "column", gap: "2px" }}>
                      <span style={{ fontSize: "10px", color: "#8899aa", fontWeight: 600,
                                     letterSpacing: "0.5px", textTransform: "uppercase" }}>
                        {label}
                      </span>
                      <span style={{ fontSize: "15px", fontWeight: 700, fontFamily: "monospace",
                                     color: color ?? "#e6edf3" }}>
                        {value}
                      </span>
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}

      </div>
      </div>

      {/* Advanced Overlay */}
      {showAdvanced && (
        <div
          style={styles.overlay}
          onClick={(e) => e.target === e.currentTarget && setShowAdvanced(false)}
        >
          <div style={styles.advPanel}>
            <div style={styles.advHeader}>
              <span style={styles.advTitle}>Impostazioni avanzate</span>
              <button style={styles.closeBtn} onClick={() => setShowAdvanced(false)}>
                ✕
              </button>
            </div>

            <div style={styles.fieldGroup}>
              <label style={styles.fieldLabel}>Server Relay URL</label>
              <input
                style={styles.input}
                type="text"
                value={config.relay_url}
                onChange={(e) => setConfig((c) => ({ ...c, relay_url: e.target.value }))}
                placeholder="ws://localhost:3001"
              />
            </div>

            <div style={styles.fieldGroup}>
              <label style={styles.fieldLabel}>WebSocket Port locale</label>
              <input
                style={styles.input}
                type="number"
                value={config.ws_port}
                onChange={(e) => setConfig((c) => ({ ...c, ws_port: Number(e.target.value) }))}
              />
            </div>

            <div style={styles.fieldGroup}>
              <label style={styles.fieldLabel}>DoIP Port</label>
              <input
                style={styles.input}
                type="number"
                value={config.doip_port}
                onChange={(e) => setConfig((c) => ({ ...c, doip_port: Number(e.target.value) }))}
              />
            </div>

            <div style={styles.fieldGroup}>
              <label style={styles.fieldLabel}>Source Address (hex)</label>
              <input
                style={styles.input}
                type="text"
                value={config.src_addr}
                onChange={(e) => setConfig((c) => ({ ...c, src_addr: e.target.value }))}
                placeholder="0x0E00"
              />
            </div>

            <div style={styles.fieldGroup}>
              <label style={styles.fieldLabel}>Target Address (hex)</label>
              <input
                style={styles.input}
                type="text"
                value={config.tgt_addr}
                onChange={(e) => setConfig((c) => ({ ...c, tgt_addr: e.target.value }))}
                placeholder="0x0001"
              />
            </div>

            <div style={styles.fieldGroup}>
              <label style={styles.fieldLabel}>Manual Interface Override</label>
              <input
                style={styles.input}
                type="text"
                value={config.manual_interface}
                onChange={(e) => setConfig((c) => ({ ...c, manual_interface: e.target.value }))}
                placeholder="lascia vuoto per auto"
              />
            </div>

            <div style={styles.toggleRow}>
              <span style={styles.toggleLabel}>Debug Mode</span>
              <Toggle
                checked={config.debug_mode}
                onChange={(v) => setConfig((c) => ({ ...c, debug_mode: v }))}
              />
            </div>

            <button style={styles.saveBtn} onClick={handleSaveConfig}>
              Salva impostazioni
            </button>

            <button style={styles.exportBtn} onClick={handleExportLogs}>
              Esporta log
            </button>

            {/* ── Modalità sviluppatore ─────────────────────────────── */}
            <div style={{
              marginTop: "18px",
              paddingTop: "16px",
              borderTop: "1px solid #1e2535",
            }}>
              <div style={{ display: "flex", alignItems: "center", gap: "8px", marginBottom: "12px" }}>
                <span style={{ fontSize: "13px", fontWeight: 700, color: "#a08cf0", letterSpacing: "0.3px" }}>
                  ⚙ Modalità sviluppatore
                </span>
                {devUnlocked && (
                  <span style={{
                    fontSize: "9px", fontWeight: 700, padding: "2px 7px", borderRadius: "5px",
                    background: "rgba(160,140,240,0.15)", color: "#a08cf0",
                    textTransform: "uppercase", letterSpacing: "0.5px",
                  }}>
                    Attiva
                  </span>
                )}
              </div>

              {!devUnlocked ? (
                <div style={{ display: "flex", flexDirection: "column", gap: "8px" }}>
                  <div style={{ display: "flex", gap: "8px" }}>
                    <input
                      style={{ ...styles.input, flex: 1, borderColor: devError ? "#4a1f24" : undefined }}
                      type="password"
                      value={devPwInput}
                      onChange={(e) => { setDevPwInput(e.target.value); setDevError(false); }}
                      onKeyDown={(e) => e.key === "Enter" && handleDevUnlock()}
                      placeholder="Password sviluppatore"
                    />
                    <button
                      onClick={handleDevUnlock}
                      style={{
                        padding: "0 18px", borderRadius: "10px", border: "1px solid #a08cf055",
                        background: "rgba(160,140,240,0.12)", color: "#a08cf0",
                        fontSize: "13px", fontWeight: 600, cursor: "pointer", whiteSpace: "nowrap",
                      }}
                    >
                      Sblocca
                    </button>
                  </div>
                  {devError && (
                    <span style={{ fontSize: "11px", color: "#ff4060" }}>Password errata</span>
                  )}
                </div>
              ) : (
                <div style={{ display: "flex", flexDirection: "column", gap: "12px" }}>
                  {/* Test Relay */}
                  <button
                    onClick={handleTestRelay}
                    disabled={isTestingRelay}
                    style={{
                      width: "100%", height: "42px", borderRadius: "21px",
                      border: "1px solid #30363d", background: "none",
                      color: isTestingRelay ? "#8899aa" : "#a08cf0",
                      fontSize: "13px", fontWeight: 600,
                      cursor: isTestingRelay ? "not-allowed" : "pointer",
                      display: "flex", alignItems: "center", justifyContent: "center",
                      gap: "8px", transition: "border-color 0.2s, color 0.2s", letterSpacing: "0.3px",
                    }}
                  >
                    {isTestingRelay ? (
                      <>
                        <span style={{
                          display: "inline-block", width: "14px", height: "14px",
                          border: "2px solid #30363d", borderTop: "2px solid #a08cf0",
                          borderRadius: "50%", animation: "spin 0.7s linear infinite",
                        }} />
                        Test relay in corso...
                      </>
                    ) : (
                      <>◎ Test Relay</>
                    )}
                  </button>

                  {/* Risultato test relay */}
                  {relayResult && (
                    <div style={{
                      background: relayResult.success ? "#0d1a28" : "#1a0d10",
                      border: `1px solid ${relayResult.success ? "#1f3566" : "#4a1f24"}`,
                      borderRadius: "14px", padding: "16px 20px",
                      display: "flex", flexDirection: "column", gap: "10px",
                    }}>
                      <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}>
                        <span style={{
                          fontSize: "15px", fontWeight: 700,
                          color: relayResult.success ? "#a08cf0" : "#ff4060",
                        }}>
                          {relayResult.success ? "✓ Relay raggiungibile" : "✗ Relay non raggiungibile"}
                        </span>
                        {relayResult.success && (
                          <span style={{
                            fontSize: "12px", fontWeight: 700, fontFamily: "monospace",
                            color: relayResult.latency_ms < 100 ? "#a08cf0" : relayResult.latency_ms < 300 ? "#ffaa00" : "#ff4060",
                          }}>
                            {relayResult.latency_ms} ms
                          </span>
                        )}
                      </div>
                      {relayResult.error && (
                        <span style={{ fontSize: "12px", color: "#ff4060", fontFamily: "monospace" }}>
                          {relayResult.error}
                        </span>
                      )}
                      {relayResult.success && (
                        <span style={{ fontSize: "11px", color: "#566375", fontFamily: "monospace",
                                       overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                          {relayResult.relay_url}
                        </span>
                      )}
                    </div>
                  )}

                  {/* Report diagnostico */}
                  <button
                    onClick={handleDevReport}
                    disabled={isGeneratingReport}
                    style={{
                      width: "100%", height: "42px", borderRadius: "21px",
                      border: "1px solid #30363d", background: "none",
                      color: isGeneratingReport ? "#8899aa" : "#a08cf0",
                      fontSize: "13px", fontWeight: 600,
                      cursor: isGeneratingReport ? "not-allowed" : "pointer",
                      display: "flex", alignItems: "center", justifyContent: "center",
                      gap: "8px", transition: "border-color 0.2s, color 0.2s", letterSpacing: "0.3px",
                    }}
                  >
                    {isGeneratingReport ? (
                      <>
                        <span style={{
                          display: "inline-block", width: "14px", height: "14px",
                          border: "2px solid #30363d", borderTop: "2px solid #a08cf0",
                          borderRadius: "50%", animation: "spin 0.7s linear infinite",
                        }} />
                        Generazione report...
                      </>
                    ) : (
                      <>▦ Report diagnostico</>
                    )}
                  </button>

                  {report && (
                    <div style={{ display: "flex", flexDirection: "column", gap: "8px" }}>
                      <pre style={{
                        background: "#0a0e16",
                        border: "1px solid #1e2535",
                        borderRadius: "12px",
                        padding: "14px 16px",
                        margin: 0,
                        fontSize: "11px",
                        lineHeight: 1.5,
                        color: "#c8d4e0",
                        fontFamily: "'SF Mono', Menlo, monospace",
                        whiteSpace: "pre-wrap",
                        wordBreak: "break-word",
                        maxHeight: "320px",
                        overflowY: "auto",
                      }}>
                        {report}
                      </pre>
                      <button
                        onClick={() => navigator.clipboard.writeText(report)}
                        style={{
                          alignSelf: "flex-end", padding: "6px 14px", borderRadius: "8px",
                          border: "1px solid #30363d", background: "none", color: "#8899aa",
                          fontSize: "12px", fontWeight: 600, cursor: "pointer",
                        }}
                      >
                        ⧉ Copia
                      </button>
                    </div>
                  )}
                </div>
              )}
            </div>

            {/* Diritti d'autore */}
            <div style={{
              marginTop: "16px", paddingTop: "14px",
              borderTop: "1px solid #1e2535",
              textAlign: "center",
            }}>
              <span style={{ fontSize: "11px", color: "#566375" }}>
                AutoBridge Win v0.2.0 · © 2026 Alessandro Casaccia
              </span>
            </div>
          </div>
        </div>
      )}
    </>
  );
}
