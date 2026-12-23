//! K-way min-heap merge iterator over sorted `(InternalKey, ValueEntry)` streams.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::error::Result;
use crate::types::{InternalKey, ValueEntry};

pub type EntryIter = Box<dyn Iterator<Item = Result<(InternalKey, ValueEntry)>>>;

struct HeapItem {
    key: InternalKey,
    value: ValueEntry,
    source_idx: usize,
}

impl Eq for HeapItem {}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.source_idx == other.source_idx
    }
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order so BinaryHeap behaves as a min-heap over InternalKey.
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.source_idx.cmp(&self.source_idx))
    }
}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Lazily merges multiple sorted streams into a single stream ordered by [`InternalKey`].
pub struct MergeIter {
    sources: Vec<EntryIter>,
    heap: BinaryHeap<HeapItem>,
    failed: bool,
}

impl MergeIter {
    /// Initialize a k-way merge iterator; surfaces any eager initialization error.
    pub fn new(mut sources: Vec<EntryIter>) -> Result<Self> {
        let mut heap = BinaryHeap::with_capacity(sources.len());
        for (idx, src) in sources.iter_mut().enumerate() {
            if let Some(item) = src.next() {
                let (key, value) = item?;
                heap.push(HeapItem {
                    key,
                    value,
                    source_idx: idx,
                });
            }
        }
        Ok(Self {
            sources,
            heap,
            failed: false,
        })
    }
}

impl Iterator for MergeIter {
    type Item = Result<(InternalKey, ValueEntry)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let item = self.heap.pop()?;
        if let Some(next_res) = self.sources[item.source_idx].next() {
            match next_res {
                Ok((key, value)) => {
                    self.heap.push(HeapItem {
                        key,
                        value,
                        source_idx: item.source_idx,
                    });
                }
                Err(err) => {
                    self.failed = true;
                    return Some(Err(err));
                }
            }
        }
        Some(Ok((item.key, item.value)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_multiple_sorted_mvcc_streams() {
        let s1: EntryIter = Box::new(
            vec![
                Ok((InternalKey::new(b"a", 5), ValueEntry::Put(b"a5".to_vec()))),
                Ok((InternalKey::new(b"c", 2), ValueEntry::Put(b"c2".to_vec()))),
            ]
            .into_iter(),
        );
        let s2: EntryIter = Box::new(
            vec![
                Ok((InternalKey::new(b"a", 3), ValueEntry::Put(b"a3".to_vec()))),
                Ok((InternalKey::new(b"b", 4), ValueEntry::Delete)),
            ]
            .into_iter(),
        );
        let merged: Vec<_> = MergeIter::new(vec![s1, s2])
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let summary: Vec<(&[u8], u64)> = merged
            .iter()
            .map(|(k, _)| (k.user_key.as_slice(), k.seq))
            .collect();
        assert_eq!(
            summary,
            vec![(&b"a"[..], 5), (b"a", 3), (b"b", 4), (b"c", 2)]
        );
    }
}
