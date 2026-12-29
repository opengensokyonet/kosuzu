use alloc::collections::VecDeque;
use bytes::Bytes;
use iku_semantics::field::FieldIndexing;

use crate::{Field, static_table};

pub(super) const OVERHEAD: usize = 32;
const FIRST_DYNAMIC: u64 = static_table::ENTRIES.len() as u64 + 1;

// Saturate above every possible HTTP/2 capacity, even on 32-bit targets.
fn cost(name: &[u8], value: &[u8]) -> u64 {
    (name.len() as u64)
        .saturating_add(value.len() as u64)
        .saturating_add(OVERHEAD as u64)
}

/// The newest entry is always at offset zero. No storage is reserved
/// based on the peer's advertised maximum.
#[derive(Clone)]
pub(super) struct Table {
    entries: VecDeque<Field>,
    size: u32,
    maximum: u32,
}

impl Table {
    pub fn new(maximum: u32) -> Self {
        Self {
            entries: VecDeque::new(),
            size: 0,
            maximum,
        }
    }

    pub fn size(&self) -> u32 {
        self.size
    }

    pub fn maximum(&self) -> u32 {
        self.maximum
    }

    pub fn resize(&mut self, maximum: u32) {
        self.maximum = maximum;
        self.evict_to(maximum);
        if self.entries.len() <= self.entries.capacity() / 4 {
            self.entries.shrink_to_fit();
        }
    }

    fn evict_to(&mut self, target: u32) {
        while self.size > target {
            // Only resident entries contribute to size, and each fits u32.
            let old = self
                .entries
                .pop_back()
                .expect("positive size implies an entry");
            self.size -= cost(&old.name, &old.value) as u32;
        }
    }

    pub fn fits(&self, field: Field<&[u8]>) -> bool {
        cost(field.name, field.value) <= u64::from(self.maximum)
    }

    pub fn insert(&mut self, field: Field) {
        let size = cost(&field.name, &field.value);
        if size > u64::from(self.maximum) {
            // RFC 7541 §4.4 also applies when the maximum is zero.
            self.evict_to(0);
            return;
        }
        let size = size as u32;
        self.evict_to(self.maximum - size);
        self.entries.push_front(field);
        self.size += size;
    }

    pub fn get(&self, index: u64) -> Option<Field> {
        if let Some(entry) = static_table::get(index) {
            return Some(Field {
                name: Bytes::from_static(entry.name),
                value: Bytes::from_static(entry.value),
                indexing: FieldIndexing::Allow,
            });
        }
        let offset = index.checked_sub(FIRST_DYNAMIC)?;
        self.entries.get(usize::try_from(offset).ok()?).cloned()
    }

    pub fn find(&self, name: &[u8], value: &[u8]) -> Option<u64> {
        static_table::find(name, value).map(u64::from).or_else(|| {
            self.entries
                .iter()
                .position(|e| e.name == name && e.value == value)
                .map(|offset| FIRST_DYNAMIC + offset as u64)
        })
    }

    pub fn find_name(&self, name: &[u8]) -> Option<u64> {
        static_table::find_name(name).map(u64::from).or_else(|| {
            self.entries
                .iter()
                .position(|e| e.name == name)
                .map(|offset| FIRST_DYNAMIC + offset as u64)
        })
    }
}
