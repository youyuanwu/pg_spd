use std::time::{Duration, Instant};

pub const BUCKETS: usize = 56;
pub const OWNER_STAGES: [&str; 4] = [
    "pre_send_owner_token",
    "pre_send_server_id",
    "pending_owner_token",
    "pending_server_id",
];
pub const CLIENT_STAGES: [&str; 12] = [
    "exchange_total",
    "wait_preparation",
    "encoding",
    OWNER_STAGES[0],
    OWNER_STAGES[1],
    OWNER_STAGES[2],
    OWNER_STAGES[3],
    "request_loan",
    "request_send",
    "notification",
    "response_poll",
    "host_wait",
];
pub const READ_COPY_BYTES: usize = 128 * 1024;
pub const READ_COPY_STAGES: [&str; 3] = [
    "read_128k_chunk",
    "read_128k_typed_exchange",
    "read_128k_direct_scatter",
];
pub const SERVER_STAGES: [&str; 6] = [
    "queue",
    "prepare",
    "worker_queue",
    "file_job",
    "completion_and_reply",
    "total",
];

/// Accumulate elapsed time when sampling, without reading the clock otherwise.
pub fn timed<T>(elapsed: Option<&mut Duration>, operation: impl FnOnce() -> T) -> T {
    let started = elapsed.as_ref().map(|_| Instant::now());
    let result = operation();
    if let Some((elapsed, started)) = elapsed.zip(started) {
        *elapsed += started.elapsed();
    }
    result
}

#[derive(Clone, Copy)]
pub struct Histogram {
    pub samples: u64,
    pub total_ns: u64,
    pub buckets: [u64; BUCKETS],
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            samples: 0,
            total_ns: 0,
            buckets: [0; BUCKETS],
        }
    }
}

impl Histogram {
    pub fn observe(&mut self, elapsed: Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).expect("profile duration overflow");
        let micros = nanos.div_ceil(1000).max(1);
        let bucket = micros.next_power_of_two().trailing_zeros() as usize;
        self.samples = self
            .samples
            .checked_add(1)
            .expect("profile sample overflow");
        self.total_ns = self
            .total_ns
            .checked_add(nanos)
            .expect("profile total overflow");
        self.buckets[bucket] = self.buckets[bucket]
            .checked_add(1)
            .expect("profile bucket overflow");
    }

    /// Histogram percentiles are bucket upper bounds, not exact sample percentiles.
    pub fn percentile_upper_us(&self, percentile: u32) -> Option<u64> {
        assert!((1..=100).contains(&percentile));
        if self.samples == 0 {
            return None;
        }
        let rank = (u128::from(self.samples) * u128::from(percentile)).div_ceil(100);
        let mut cumulative = 0u128;
        for (index, count) in self.buckets.iter().enumerate() {
            cumulative += u128::from(*count);
            if cumulative >= rank {
                return Some(1u64 << index);
            }
        }
        panic!("profile histogram count mismatch");
    }
}

#[derive(Clone, Copy)]
pub struct ProfileData<const N: usize> {
    pub attempted: [u64; 2],
    pub failed: [u64; 2],
    pub stages: [[Histogram; N]; 2],
}

impl<const N: usize> Default for ProfileData<N> {
    fn default() -> Self {
        Self {
            attempted: [0; 2],
            failed: [0; 2],
            stages: [[Histogram::default(); N]; 2],
        }
    }
}

impl<const N: usize> ProfileData<N> {
    pub fn begin(&mut self, operation: usize) {
        self.attempted[operation] = self.attempted[operation]
            .checked_add(1)
            .expect("profile attempt overflow");
    }

    pub fn finish(&mut self, operation: usize, durations: [Option<Duration>; N], failed: bool) {
        if failed {
            self.failed[operation] = self.failed[operation]
                .checked_add(1)
                .expect("profile failure overflow");
        }
        for (histogram, elapsed) in self.stages[operation].iter_mut().zip(durations) {
            if let Some(elapsed) = elapsed {
                histogram.observe(elapsed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_preserves_totals_and_reports_upper_bounds() {
        let mut histogram = Histogram::default();
        assert_eq!(histogram.percentile_upper_us(50), None);
        for nanos in [0, 1000, 1001, 3000] {
            histogram.observe(Duration::from_nanos(nanos));
        }
        assert_eq!(histogram.total_ns, 5001);
        assert_eq!(histogram.percentile_upper_us(50), Some(1));
        assert_eq!(histogram.percentile_upper_us(95), Some(4));
        assert_eq!(histogram.buckets.iter().sum::<u64>(), histogram.samples);
    }

    #[test]
    fn unfinished_and_partial_samples_are_not_success_shaped() {
        let mut data = ProfileData::<2>::default();
        data.begin(0);
        data.begin(0);
        data.finish(0, [Some(Duration::from_micros(3)), None], true);
        assert_eq!(data.attempted[0], 2);
        assert_eq!(data.failed[0], 1);
        assert_eq!(data.stages[0][0].samples, 1);
        assert_eq!(data.stages[0][1].samples, 0);
    }
}
