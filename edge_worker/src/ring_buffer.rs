use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct LogSlice {
    pub chunk: String,
    pub offset: u64,
    pub next_offset: u64,
    pub dropped_bytes: u64,
    pub total_bytes: u64,
}

pub struct RingBuffer {
    capacity: usize,
    buf: Vec<u8>,
    total_written: u64,
}

impl RingBuffer {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be positive");
        Self {
            capacity,
            buf: Vec::new(),
            total_written: 0,
        }
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_written
    }

    pub fn append(&mut self, data: &[u8]) -> u64 {
        if data.is_empty() {
            return self.total_written;
        }
        self.total_written += data.len() as u64;
        if data.len() >= self.capacity {
            let start = data.len() - self.capacity;
            self.buf.clear();
            self.buf.extend_from_slice(&data[start..]);
        } else {
            self.buf.extend_from_slice(data);
            if self.buf.len() > self.capacity {
                let overflow = self.buf.len() - self.capacity;
                self.buf.drain(0..overflow);
            }
        }
        self.total_written
    }

    pub fn read_from(&self, req_offset: u64, max_bytes: usize) -> LogSlice {
        let total = self.total_written;
        let base = total.saturating_sub(self.buf.len() as u64);
        let (dropped, effective_start) = if req_offset < base {
            (base - req_offset, base)
        } else {
            (0, req_offset.min(total))
        };
        let rel_start = (effective_start - base) as usize;
        let available = self.buf.len().saturating_sub(rel_start);
        let take = available.min(max_bytes);
        let slice = &self.buf[rel_start..rel_start + take];
        let chunk = String::from_utf8_lossy(slice).into_owned();
        LogSlice {
            chunk,
            offset: effective_start,
            next_offset: effective_start + take as u64,
            dropped_bytes: dropped,
            total_bytes: total,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RingBuffer;

    #[test]
    fn wraparound_tracks_dropped_bytes() {
        let mut rb = RingBuffer::new(10);
        rb.append(b"012345");
        rb.append(b"6789abcdef");
        assert_eq!(rb.total_bytes(), 16);
        let s1 = rb.read_from(0, 100);
        assert_eq!(s1.offset, 6);
        assert_eq!(s1.dropped_bytes, 6);
        assert_eq!(s1.chunk, "6789abcdef");
        assert_eq!(s1.next_offset, 16);

        let s2 = rb.read_from(12, 2);
        assert_eq!(s2.dropped_bytes, 0);
        assert_eq!(s2.chunk, "cd");
        assert_eq!(s2.next_offset, 14);
    }

    #[test]
    fn oversize_single_append_caps_to_capacity() {
        let mut rb = RingBuffer::new(4);
        rb.append(b"abcdefghij");
        let s = rb.read_from(0, 16);
        assert_eq!(s.chunk, "ghij");
        assert_eq!(s.dropped_bytes, 6);
        assert_eq!(s.total_bytes, 10);
    }
}
