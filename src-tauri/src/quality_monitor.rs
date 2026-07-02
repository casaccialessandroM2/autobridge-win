use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

const SAMPLE_WINDOW: usize = 10;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum QualityLevel {
    Excellent,
    Good,
    Unstable,
    Critical,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityStats {
    pub latency_ms: u32,
    pub packet_loss_pct: u8,
    pub uptime_secs: u64,
    pub quality: QualityLevel,
}

pub struct QualityMonitor {
    pending_pings: std::collections::HashMap<u32, Instant>,
    rtt_samples: VecDeque<u32>,
    ping_sent_count: usize,
    pong_received_count: usize,
    loss_window: VecDeque<bool>,
    connected_at: Option<Instant>,
    total_uptime: Duration,
}

impl QualityMonitor {
    pub fn new() -> Self {
        Self {
            pending_pings: std::collections::HashMap::new(),
            rtt_samples: VecDeque::with_capacity(SAMPLE_WINDOW),
            ping_sent_count: 0,
            pong_received_count: 0,
            loss_window: VecDeque::with_capacity(SAMPLE_WINDOW),
            connected_at: None,
            total_uptime: Duration::ZERO,
        }
    }

    pub fn record_ping_sent(&mut self, id: u32) {
        self.pending_pings.insert(id, Instant::now());
        self.ping_sent_count += 1;

        if self.loss_window.len() >= SAMPLE_WINDOW {
            self.loss_window.pop_front();
        }
        self.loss_window.push_back(false);
    }

    pub fn record_pong_received(&mut self, id: u32, sent_at: std::time::Instant) {
        let rtt = sent_at.elapsed().as_millis() as u32;

        self.pending_pings.remove(&id);
        self.pong_received_count += 1;

        if self.rtt_samples.len() >= SAMPLE_WINDOW {
            self.rtt_samples.pop_front();
        }
        self.rtt_samples.push_back(rtt);

        if let Some(last) = self.loss_window.back_mut() {
            *last = true;
        }
    }

    pub fn set_connected(&mut self) {
        self.connected_at = Some(Instant::now());
    }

    pub fn set_disconnected(&mut self) {
        if let Some(start) = self.connected_at.take() {
            self.total_uptime += start.elapsed();
        }
    }

    pub fn get_stats(&self) -> QualityStats {
        let latency_ms = if self.rtt_samples.is_empty() {
            0
        } else {
            let sum: u32 = self.rtt_samples.iter().sum();
            sum / self.rtt_samples.len() as u32
        };

        let packet_loss_pct = if self.loss_window.is_empty() {
            0u8
        } else {
            let lost = self.loss_window.iter().filter(|&&received| !received).count();
            ((lost * 100) / self.loss_window.len()) as u8
        };

        let uptime_secs = self.current_uptime().as_secs();

        let quality = Self::compute_quality(latency_ms, packet_loss_pct);

        QualityStats {
            latency_ms,
            packet_loss_pct,
            uptime_secs,
            quality,
        }
    }

    pub fn format_uptime(&self) -> String {
        let total = self.current_uptime().as_secs();
        let hours = total / 3600;
        let minutes = (total % 3600) / 60;
        let seconds = total % 60;
        format!("{:02}:{:02}:{:02}", hours, minutes, seconds)
    }

    fn current_uptime(&self) -> Duration {
        let extra = self
            .connected_at
            .map(|start| start.elapsed())
            .unwrap_or(Duration::ZERO);
        self.total_uptime + extra
    }

    fn compute_quality(latency_ms: u32, packet_loss_pct: u8) -> QualityLevel {
        if latency_ms < 50 && packet_loss_pct == 0 {
            QualityLevel::Excellent
        } else if latency_ms < 150 && packet_loss_pct < 5 {
            QualityLevel::Good
        } else if latency_ms < 500 && packet_loss_pct < 20 {
            QualityLevel::Unstable
        } else {
            QualityLevel::Critical
        }
    }
}
