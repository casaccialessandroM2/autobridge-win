export interface InterfaceInfo {
  name: string;
  description: string;
  ip_addresses: string[];
  is_up: boolean;
}

export interface AppConfig {
  interface_name: string;
  remote_ip: string;
  remote_port: number;
  session_code: string;
  local_ws_port: number;
  doip_source_address: number;
  doip_target_address: number;
  relay_url: string;
  debug_mode: boolean;
}

export interface AdvancedConfig {
  relay_url: string;
  ws_port: number;
  doip_port: number;
  src_addr: string;
  tgt_addr: string;
  manual_interface: string;
  debug_mode: boolean;
}

export interface LogEntry {
  timestamp: string;
  level: "INFO" | "WARN" | "ERROR" | "DEBUG" | "DOIP";
  message: string;
}

export interface QualityStats {
  latency_ms: number;
  packet_loss_pct: number;
  uptime_secs: number;
  quality: "Excellent" | "Good" | "Unstable" | "Critical";
}

export interface EnetStatusEvent {
  state: "Disconnected" | "Searching" | "CarDetected";
  interface_name: string;
  ip: string;
  gateway_ip: string;
}

export type ConnectionStatus =
  | "Disconnected"
  | "ScanningEnet"
  | "ConnectingDoip"
  | "ReadingVin"
  | "ConnectingRelay"
  | "WaitingPeer"
  | "Connected";
