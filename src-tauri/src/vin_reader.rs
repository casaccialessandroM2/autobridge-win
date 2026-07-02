use tokio::net::TcpStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{timeout, Duration};

const DOIP_VERSION: u8 = 0x02;
const DOIP_INV_VERSION: u8 = 0xFD;
const PT_ROUTING_ACT_REQ: u16 = 0x0005;
const PT_ROUTING_ACT_RES: u16 = 0x0006;
const PT_DIAG_MSG: u16 = 0x4001;

pub struct VinReader {
    pub gateway_ip: String,
    pub gateway_port: u16,
    pub src_addr: u16,
    pub tgt_addr: u16,
}

impl VinReader {
    pub fn new(gateway_ip: String, gateway_port: u16, src_addr: u16, tgt_addr: u16) -> Self {
        Self {
            gateway_ip,
            gateway_port,
            src_addr,
            tgt_addr,
        }
    }

    pub async fn read_vin(&self) -> Result<String, String> {
        let addr = format!("{}:{}", self.gateway_ip, self.gateway_port);
        let mut stream = timeout(Duration::from_secs(5), TcpStream::connect(&addr))
            .await
            .map_err(|_| "Timeout connessione TCP".to_string())?
            .map_err(|e| format!("Errore connessione TCP: {}", e))?;

        // Step 2: Routing Activation Request
        let routing_req = self.build_routing_activation_request();
        timeout(Duration::from_secs(5), stream.write_all(&routing_req))
            .await
            .map_err(|_| "Timeout invio Routing Activation Request".to_string())?
            .map_err(|e| format!("Errore invio Routing Activation Request: {}", e))?;

        // Step 3: Aspetta Routing Activation Response
        self.wait_routing_activation_response(&mut stream).await?;

        // Step 4: Invia Diagnostic Message UDS ReadDataByIdentifier
        let diag_req = self.build_diag_message();
        timeout(Duration::from_secs(5), stream.write_all(&diag_req))
            .await
            .map_err(|_| "Timeout invio Diagnostic Message".to_string())?
            .map_err(|e| format!("Errore invio Diagnostic Message: {}", e))?;

        // Step 5-6: Aspetta risposta e estrai VIN
        let vin = self.wait_diag_response(&mut stream).await?;

        Ok(vin)
    }

    fn build_routing_activation_request(&self) -> Vec<u8> {
        let src_hi = (self.src_addr >> 8) as u8;
        let src_lo = (self.src_addr & 0xFF) as u8;
        // Header: 02 FD 00 05 00 00 00 07
        // Payload: src_addr(2) + 0x00 + 0x00 0x00 0x00 0x00
        vec![
            DOIP_VERSION,
            DOIP_INV_VERSION,
            ((PT_ROUTING_ACT_REQ >> 8) & 0xFF) as u8,
            (PT_ROUTING_ACT_REQ & 0xFF) as u8,
            0x00, 0x00, 0x00, 0x07, // length = 7
            src_hi, src_lo,          // src_addr
            0x00,                    // activation type
            0x00, 0x00, 0x00, 0x00, // reserved
        ]
    }

    async fn wait_routing_activation_response(&self, stream: &mut TcpStream) -> Result<(), String> {
        let mut buf = [0u8; 256];
        let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .map_err(|_| "Timeout Routing Activation Response".to_string())?
            .map_err(|e| format!("Errore lettura Routing Activation Response: {}", e))?;

        if n < 9 {
            return Err(format!("Routing Activation Response troppo corta: {} byte", n));
        }

        let payload_type = ((buf[2] as u16) << 8) | (buf[3] as u16);
        if payload_type != PT_ROUTING_ACT_RES {
            return Err(format!(
                "Payload type inatteso: 0x{:04X}, atteso 0x{:04X}",
                payload_type, PT_ROUTING_ACT_RES
            ));
        }

        // Il codice di risposta si trova al byte 8 (offset nel payload = 4, dopo i 4 byte di src e tgt)
        // Struttura payload: logical_addr(2) + entity_addr(2) + response_code(1) + ...
        let response_code = buf[8];
        if response_code != 0x10 && response_code != 0x11 {
            return Err(format!(
                "Routing Activation Response code inatteso: 0x{:02X}",
                response_code
            ));
        }

        Ok(())
    }

    fn build_diag_message(&self) -> Vec<u8> {
        let src_hi = (self.src_addr >> 8) as u8;
        let src_lo = (self.src_addr & 0xFF) as u8;
        let tgt_hi = (self.tgt_addr >> 8) as u8;
        let tgt_lo = (self.tgt_addr & 0xFF) as u8;

        // UDS ReadDataByIdentifier: 22 F1 90
        // Payload: src(2) + tgt(2) + UDS(3) = 7 byte
        let payload_len: u32 = 7;

        vec![
            DOIP_VERSION,
            DOIP_INV_VERSION,
            ((PT_DIAG_MSG >> 8) & 0xFF) as u8,
            (PT_DIAG_MSG & 0xFF) as u8,
            ((payload_len >> 24) & 0xFF) as u8,
            ((payload_len >> 16) & 0xFF) as u8,
            ((payload_len >> 8) & 0xFF) as u8,
            (payload_len & 0xFF) as u8,
            src_hi, src_lo,
            tgt_hi, tgt_lo,
            0x22, 0xF1, 0x90, // UDS ReadDataByIdentifier, DID F190
        ]
    }

    async fn wait_diag_response(&self, stream: &mut TcpStream) -> Result<String, String> {
        let mut buf = [0u8; 512];
        let n = timeout(Duration::from_secs(10), stream.read(&mut buf))
            .await
            .map_err(|_| "Timeout risposta Diagnostic Message".to_string())?
            .map_err(|e| format!("Errore lettura risposta Diagnostic Message: {}", e))?;

        if n < 8 {
            return Err(format!("Risposta diagnostica troppo corta: {} byte", n));
        }

        let payload_type = ((buf[2] as u16) << 8) | (buf[3] as u16);
        if payload_type != PT_DIAG_MSG {
            return Err(format!(
                "Payload type inatteso nella risposta: 0x{:04X}, atteso 0x{:04X}",
                payload_type, PT_DIAG_MSG
            ));
        }

        // Il payload inizia a byte 8
        // Struttura payload: src(2) + tgt(2) + UDS_response
        // UDS response dovrebbe iniziare con 62 F1 90
        if n < 11 {
            return Err("Risposta diagnostica payload troppo corta".to_string());
        }

        // byte 8-9: src address (ECU), byte 10-11: tgt address
        // byte 12: UDS response SID (0x62 = risposta positiva a 0x22)
        // byte 13-14: DID F1 90
        if buf[12] != 0x62 || buf[13] != 0xF1 || buf[14] != 0x90 {
            return Err(format!(
                "Risposta UDS inattesa: {:02X} {:02X} {:02X}, atteso 62 F1 90",
                buf[12], buf[13], buf[14]
            ));
        }

        // Step 6: Estrai i 17 byte del VIN dal payload (byte 7..24 del payload DoIP)
        // payload DoIP = da byte 8 in poi
        // byte 7..24 del payload = buf[8+7..8+24] = buf[15..32]
        if n < 32 {
            return Err(format!(
                "Risposta troppo corta per contenere il VIN: {} byte totali",
                n
            ));
        }

        let vin_bytes = &buf[15..32];
        let vin = std::str::from_utf8(vin_bytes)
            .map_err(|_| "VIN non e' UTF-8 valido".to_string())?
            .to_string();

        // Step 7: Valida VIN
        if !validate_vin(&vin) {
            return Err(format!("VIN non valido: {}", vin));
        }

        Ok(vin)
    }
}

pub fn validate_vin(vin: &str) -> bool {
    if vin.len() != 17 {
        return false;
    }

    for ch in vin.chars() {
        match ch {
            'I' | 'O' | 'Q' => return false,
            'A'..='Z' | '0'..='9' => {}
            _ => return false,
        }
    }

    true
}
