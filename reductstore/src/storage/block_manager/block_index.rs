// Copyright 2021-2026 ReductSoftware UG
// Licensed under the Apache License, Version 2.0

use bytes::Bytes;
use crc64fast::Digest;
use prost::Message;
use reduct_base::error::ReductError;
use reduct_base::internal_server_error;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Read, SeekFrom, Write};
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::core::file_cache::FILE_CACHE;
use crate::storage::block_manager::block::Block;
use crate::storage::block_manager::{COMPRESSED_DESCRIPTOR_FILE_EXT, DESCRIPTOR_FILE_EXT};
use crate::storage::proto::block_index::Block as BlockEntry;
use crate::storage::proto::{
    ts_to_us, us_to_ts, Block as BlockProto, BlockIndex as BlockIndexProto, MinimalBlock,
};

type BlockId = u64;
type Timestamp = u64;
type LastRecordIndex = BTreeMap<BlockId, Timestamp>;

#[derive(Debug)]
pub(in crate::storage) struct BlockIndex {
    path_buf: PathBuf,
    index_info: HashMap<BlockId, BlockEntry>,
    index: BTreeSet<BlockId>,
    last_record_index: LastRecordIndex,
    /// Sum of `size + metadata_size` over `index_info`, kept up to date on every change so
    /// readers do not have to walk the blocks or hold the block manager lock.
    size: Arc<AtomicU64>,
}

/// A mutable block entry that updates the index's size when it is dropped.
pub(in crate::storage) struct BlockEntryMut<'a> {
    block: &'a mut BlockEntry,
    index_size: &'a AtomicU64,
    bytes_before: u64,
}

impl Deref for BlockEntryMut<'_> {
    type Target = BlockEntry;

    fn deref(&self) -> &Self::Target {
        self.block
    }
}

impl DerefMut for BlockEntryMut<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.block
    }
}

impl Drop for BlockEntryMut<'_> {
    fn drop(&mut self) {
        let bytes_after = block_bytes(self.block);
        if bytes_after != self.bytes_before {
            let size = self.index_size.load(Ordering::Acquire);
            debug_assert!(size >= self.bytes_before, "index size below a block's size");
            self.index_size.store(
                size.saturating_sub(self.bytes_before) + bytes_after,
                Ordering::Release,
            );
        }
    }
}

fn block_bytes(block: &BlockEntry) -> u64 {
    block.size + block.metadata_size
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::storage) struct BlockIndexSummary {
    pub size: u64,
    pub record_count: u64,
    pub block_count: u64,
    pub oldest_record: u64,
    pub latest_record: u64,
}

impl Into<BlockEntry> for MinimalBlock {
    fn into(self) -> BlockEntry {
        BlockEntry {
            block_id: ts_to_us(&self.begin_time.unwrap()),
            size: self.size,
            record_count: self.record_count,
            metadata_size: self.metadata_size,
            latest_record_time: self.latest_record_time,
            crc64: None,
            compression: None,
            corrupted: self.corrupted,
            version: self.version,
        }
    }
}

impl Into<BlockEntry> for BlockProto {
    fn into(self) -> BlockEntry {
        BlockEntry {
            block_id: ts_to_us(&self.begin_time.unwrap()),
            size: self.size,
            record_count: self.record_count,
            metadata_size: self.metadata_size,
            latest_record_time: self.latest_record_time,
            crc64: None,
            compression: None,
            corrupted: self.corrupted,
            version: self.version,
        }
    }
}

impl Into<BlockEntry> for Block {
    fn into(self) -> BlockEntry {
        BlockEntry {
            block_id: self.block_id(),
            size: self.size(),
            record_count: self.record_count(),
            metadata_size: self.metadata_size(),
            latest_record_time: Some(us_to_ts(&self.latest_record_time())),
            crc64: None,
            compression: None,
            corrupted: None,
            version: None,
        }
    }
}

impl BlockIndex {
    pub fn new(path_buf: PathBuf) -> Self {
        let index = BlockIndex {
            path_buf,
            index_info: HashMap::new(),
            index: BTreeSet::new(),
            last_record_index: BTreeMap::new(),
            size: Arc::new(AtomicU64::new(0)),
        };

        index
    }

    /// Insert  or update a new block entry into the index.
    ///
    /// # Arguments
    ///
    /// * `entry` - The block entry to insert.
    ///
    pub fn insert_or_update<T>(&mut self, entry: T)
    where
        T: Into<BlockEntry>,
    {
        self.insert(entry.into());
    }

    /// Insert or update a new block entry into the index with CRC.
    ///
    /// Must be used when the block is written to disk.
    ///
    /// # Arguments
    ///
    /// * `entry` - The block entry to insert.
    /// * `crc` - The CRC value.
    ///
    pub fn insert_or_update_with_crc<T>(&mut self, entry: T, crc: u64)
    where
        T: Into<BlockEntry>,
    {
        let mut block = entry.into();
        block.crc64 = Some(crc);
        self.insert(block);
    }

    pub fn get_block(&self, block_id: u64) -> Option<&BlockEntry> {
        self.index_info.get(&block_id)
    }

    pub fn get_block_mut(&mut self, block_id: u64) -> Option<BlockEntryMut<'_>> {
        let index_size = self.size.as_ref();
        self.index_info
            .get_mut(&block_id)
            .map(|block| BlockEntryMut {
                bytes_before: block_bytes(block),
                block,
                index_size,
            })
    }

    pub fn remove_block(&mut self, block_id: u64) -> Option<BlockEntry> {
        let block = self.index_info.remove(&block_id);
        self.index.remove(&block_id);
        self.last_record_index.remove(&block_id);

        if let Some(block) = &block {
            self.add_size(0, block_bytes(block));
        }
        block
    }

    pub fn is_corrupted(&self, block_id: u64) -> bool {
        self.index_info
            .get(&block_id)
            .is_some_and(|block| block.corrupted == Some(true))
    }

    pub fn mark_corrupted(&mut self, block_id: u64) {
        if let Some(block) = self.index_info.get_mut(&block_id) {
            block.corrupted = Some(true);
        }
    }

    pub fn corrupted_block_count(&self) -> usize {
        self.corrupted_block_ids().len()
    }

    pub fn corrupted_block_ids(&self) -> Vec<u64> {
        self.index
            .iter()
            .copied()
            .filter(|block_id| self.is_corrupted(*block_id))
            .collect()
    }

    pub fn active_tree(&self) -> BTreeSet<u64> {
        self.index
            .iter()
            .copied()
            .filter(|block_id| !self.is_corrupted(*block_id))
            .collect()
    }

    pub async fn try_load(path: PathBuf) -> Result<Self, ReductError> {
        if !FILE_CACHE.try_exists(&path).await? {
            return Err(internal_server_error!("Block index {:?} not found", path));
        }

        let mut lock = FILE_CACHE.read(&path, SeekFrom::Start(0)).await?;
        let mut buf = Vec::new();
        if let Err(err) = lock.read_to_end(&mut buf) {
            return Err(internal_server_error!(
                "Failed to read block index {:?}: {}",
                path,
                err
            ));
        };

        if lock.metadata()?.len() == 0 {
            // If the index file is empty, check if there are any block descriptors.
            // If there are, the index file is corrupted.
            let has_block_descriptors = FILE_CACHE
                .read_dir(&path.parent().unwrap().into())
                .await?
                .iter()
                .any(|path| {
                    path.ends_with(DESCRIPTOR_FILE_EXT)
                        || path.ends_with(COMPRESSED_DESCRIPTOR_FILE_EXT)
                });

            if has_block_descriptors {
                return Err(internal_server_error!("Block index {:?} is empty", path));
            }
        }

        let block_index_proto = BlockIndexProto::decode(Bytes::from(buf)).map_err(|err| {
            internal_server_error!("Failed to decode block index {:?}: {}", path, err)
        })?;

        let block_index: BlockIndex = BlockIndex::from_proto(path, block_index_proto)?;
        Ok(block_index)
    }

    pub fn from_proto(path: PathBuf, value: BlockIndexProto) -> Result<Self, ReductError> {
        let mut block_index = BlockIndex {
            path_buf: path.clone(),
            index_info: HashMap::new(),
            index: BTreeSet::new(),
            last_record_index: BTreeMap::new(),
            size: Arc::new(AtomicU64::new(0)),
        };

        let mut crc = Digest::new();
        value.blocks.into_iter().for_each(|block| {
            let latest_record_time = ts_to_us(block.latest_record_time.as_ref().unwrap());

            crc.write(&block.block_id.to_be_bytes());
            crc.write(&block.size.to_be_bytes());
            crc.write(&block.record_count.to_be_bytes());
            crc.write(&block.metadata_size.to_be_bytes());
            crc.write(&latest_record_time.to_be_bytes());

            if let Some(crc64) = block.crc64 {
                crc.write(&crc64.to_be_bytes());
            }

            if let Some(corrupted) = block.corrupted {
                crc.write(&(corrupted as u8).to_be_bytes());
            }

            if let Some(version) = block.version {
                crc.write(&version.to_be_bytes());
            }

            block_index.insert(block);
        });

        if crc.sum64() != value.crc64 {
            return Err(internal_server_error!(
                "Block index {:?} is corrupted",
                path
            ));
        }

        Ok(block_index)
    }

    pub async fn save(&self) -> Result<(), ReductError> {
        let mut block_index_proto = BlockIndexProto {
            blocks: Vec::new(),
            crc64: 0,
        };

        block_index_proto.blocks = self
            .index_info
            .values()
            .map(|block| {
                let mut block_entry = BlockEntry::default();
                block_entry.block_id = block.block_id;
                block_entry.size = block.size;
                block_entry.record_count = block.record_count;
                block_entry.metadata_size = block.metadata_size;
                block_entry.latest_record_time = block.latest_record_time;
                block_entry.crc64 = block.crc64;
                block_entry.compression = block.compression;
                block_entry.corrupted = block.corrupted;
                block_entry.version = block.version;
                block_entry
            })
            .collect();

        let mut crc = Digest::new();
        block_index_proto.blocks.iter().for_each(|block| {
            crc.write(&block.block_id.to_be_bytes());
            crc.write(&block.size.to_be_bytes());
            crc.write(&block.record_count.to_be_bytes());
            crc.write(&block.metadata_size.to_be_bytes());
            crc.write(&ts_to_us(&block.latest_record_time.unwrap()).to_be_bytes());

            if let Some(crc64) = block.crc64 {
                crc.write(&crc64.to_be_bytes());
            }

            if let Some(corrupted) = block.corrupted {
                crc.write(&(corrupted as u8).to_be_bytes());
            }

            if let Some(version) = block.version {
                crc.write(&version.to_be_bytes());
            }
        });

        block_index_proto.crc64 = crc.sum64();
        let buf = block_index_proto.encode_to_vec();

        let mut lock = FILE_CACHE
            .write_or_create(&self.path_buf, SeekFrom::Start(0))
            .await?;
        lock.set_len(0)?;
        lock.write_all(&buf).map_err(|err| {
            internal_server_error!("Failed to write block index {:?}: {}", self.path_buf, err)
        })?;

        lock.flush_local().await?;

        Ok(())
    }

    pub fn size(&self) -> u64 {
        self.size.load(Ordering::Acquire)
    }

    /// The index's size, shared so an owner can read it without a lock on the index.
    pub fn shared_size(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.size)
    }

    /// Makes this index update `size` instead of its own, for an index that replaces
    /// another one whose shared size is already handed out.
    pub fn adopt_shared_size(&mut self, size: Arc<AtomicU64>) {
        size.store(self.size(), Ordering::Release);
        self.size = size;
    }

    pub fn record_count(&self) -> u64 {
        self.index_info
            .iter()
            .fold(0, |acc, (_, block)| acc + block.record_count)
    }

    pub fn aggregate_stats(&self) -> BlockIndexSummary {
        let size = self.size();
        let record_count = self
            .index_info
            .values()
            .fold(0, |record_count, block| record_count + block.record_count);
        let oldest_record = self
            .index
            .iter()
            .find_map(|block_id| {
                let block = self.get_block(*block_id)?;
                (!self.is_corrupted(*block_id) && block.record_count > 0).then_some(*block_id)
            })
            .unwrap_or(0);
        let latest_record = self
            .index
            .iter()
            .rev()
            .find_map(|block_id| {
                let block = self.get_block(*block_id)?;
                (!self.is_corrupted(*block_id) && block.record_count > 0)
                    .then(|| ts_to_us(block.latest_record_time.as_ref().unwrap()))
            })
            .unwrap_or(0);

        BlockIndexSummary {
            size,
            record_count,
            block_count: self.index.len() as u64,
            oldest_record,
            latest_record,
        }
    }

    pub fn block_ids(&self) -> &BTreeSet<u64> {
        &self.index
    }

    pub fn last_record_index(&self) -> &BTreeMap<u64, u64> {
        &self.last_record_index
    }

    pub fn update_latest_record_time(&mut self, block_id: u64, time: u64) {
        // This is a lookup bound, not persisted metadata; the descriptor and index
        // are written together later by save_meta_on_disk.
        self.last_record_index.insert(block_id, time);
    }

    pub fn info(&self) -> &HashMap<u64, BlockEntry> {
        &self.index_info
    }

    pub async fn sync_all(&mut self) -> Result<(), ReductError> {
        let mut lock = FILE_CACHE
            .write_or_create(&self.path_buf, SeekFrom::Start(0))
            .await?;
        lock.sync_all().await?;
        Ok(())
    }

    fn insert(&mut self, block: BlockEntry) {
        let block_id = block.block_id;
        let latest = ts_to_us(block.latest_record_time.as_ref().unwrap());
        let added = block_bytes(&block);
        let removed = self
            .index_info
            .insert(block_id, block)
            .map_or(0, |old| block_bytes(&old));
        self.add_size(added, removed);
        self.index.insert(block_id);
        self.last_record_index.insert(block_id, latest);
    }

    fn add_size(&self, added: u64, removed: u64) {
        let size = self.size.load(Ordering::Acquire);
        debug_assert!(size >= removed, "index size below a removed block's size");
        self.size
            .store(size.saturating_sub(removed) + added, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use crate::storage::block_manager::BLOCK_INDEX_FILE;
    use crate::storage::proto::block_index::Block as BlockEntry;
    use prost_wkt_types::Timestamp;
    use rstest::rstest;
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn lookup_bound_tracks_blocks_without_changing_persisted_metadata() {
        let mut index = BlockIndex::new(PathBuf::from("index"));
        index.insert_or_update(BlockEntry {
            block_id: 10,
            latest_record_time: Some(us_to_ts(&10)),
            ..Default::default()
        });
        assert_eq!(index.last_record_index().get(&10), Some(&10));

        index.update_latest_record_time(10, 40);
        assert_eq!(index.last_record_index().get(&10), Some(&40));
        assert_eq!(
            index
                .get_block(10)
                .unwrap()
                .latest_record_time
                .as_ref()
                .map(ts_to_us),
            Some(10)
        );

        index.insert_or_update(BlockEntry {
            block_id: 10,
            latest_record_time: Some(us_to_ts(&20)),
            ..Default::default()
        });
        assert_eq!(index.last_record_index().get(&10), Some(&20));

        index.remove_block(10);
        assert!(!index.last_record_index().contains_key(&10));
    }

    mod try_load {
        use super::*;

        #[rstest]
        #[tokio::test]
        async fn test_ok() {
            let path = tempdir().unwrap().keep().join(BLOCK_INDEX_FILE);

            let block_index_proto = BlockIndexProto {
                blocks: vec![BlockEntry {
                    block_id: 1,
                    size: 1,
                    record_count: 1,
                    metadata_size: 1,
                    latest_record_time: Some(Timestamp::default()),
                    crc64: None,
                    compression: None,
                    corrupted: None,
                    version: None,
                }],
                crc64: 294433432134063049,
            };
            fs::write(&path, block_index_proto.encode_to_vec()).unwrap();

            let block_index = BlockIndex::try_load(path.clone()).await.unwrap();
            assert_eq!(block_index.size(), 2);
            assert_eq!(block_index.record_count(), 1);
            assert_eq!(block_index.block_ids().len(), 1);
            assert_eq!(block_index.last_record_index().get(&1), Some(&0));
            assert_eq!(block_index.path_buf, path);
        }

        #[rstest]
        #[tokio::test]
        async fn test_index_file_not_found() {
            let path = PathBuf::from("not_found");
            let block_index = BlockIndex::try_load(path.clone()).await.err().unwrap();
            assert_eq!(
                block_index,
                internal_server_error!("Block index {:?} not found", path)
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_index_file_corrupted() {
            let path = tempdir().unwrap().keep().join(BLOCK_INDEX_FILE);

            let block_index_proto = BlockIndexProto {
                blocks: vec![BlockEntry {
                    block_id: 1,
                    size: 1,
                    record_count: 1,
                    metadata_size: 1,
                    latest_record_time: Some(Timestamp::default()),
                    crc64: None,
                    compression: None,
                    corrupted: None,
                    version: None,
                }],
                crc64: 0,
            };
            fs::write(&path, block_index_proto.encode_to_vec()).unwrap();

            let block_index = BlockIndex::try_load(path.clone()).await.err().unwrap();
            assert_eq!(
                block_index,
                internal_server_error!("Block index {:?} is corrupted", path)
            );
        }

        #[rstest]
        #[tokio::test]
        async fn test_decode_err() {
            let path = tempdir().unwrap().keep().join(BLOCK_INDEX_FILE);
            fs::write(&path, vec![0, 1, 2, 3]).unwrap();

            let block_index = BlockIndex::try_load(path.clone()).await.err().unwrap();
            assert_eq!(block_index, internal_server_error!("Failed to decode block index {:?}: failed to decode Protobuf message: invalid tag value: 0", path));
        }
    }

    mod save {
        use super::*;

        #[rstest]
        #[tokio::test]
        async fn test_ok() {
            let path = tempdir().unwrap().keep().join(BLOCK_INDEX_FILE);

            let mut block_index = BlockIndex::new(path.clone());
            block_index.insert_or_update(BlockEntry {
                block_id: 1,
                size: 1,
                record_count: 1,
                metadata_size: 1,
                latest_record_time: Some(Timestamp::default()),
                crc64: None,
                compression: None,
                corrupted: None,
                version: None,
            });

            block_index.save().await.unwrap();

            let block_index_proto = BlockIndex::try_load(path.clone()).await.unwrap();
            assert_eq!(block_index_proto.size(), 2);
            assert_eq!(block_index_proto.record_count(), 1);
            assert_eq!(block_index_proto.block_ids().len(), 1);
        }

        #[rstest]
        #[tokio::test]
        async fn test_corrupted_round_trip() {
            let path = tempdir().unwrap().keep().join(BLOCK_INDEX_FILE);

            let mut block_index = BlockIndex::new(path.clone());
            block_index.insert_or_update(BlockEntry {
                block_id: 1,
                size: 1,
                record_count: 1,
                metadata_size: 1,
                latest_record_time: Some(Timestamp::default()),
                crc64: None,
                compression: None,
                corrupted: None,
                version: None,
            });
            block_index.mark_corrupted(1);

            assert!(block_index.is_corrupted(1));
            assert_eq!(block_index.corrupted_block_count(), 1);
            assert_eq!(block_index.corrupted_block_ids(), vec![1]);

            block_index.save().await.unwrap();

            let block_index = BlockIndex::try_load(path).await.unwrap();
            assert!(block_index.is_corrupted(1));
            assert_eq!(block_index.corrupted_block_count(), 1);
            assert_eq!(block_index.corrupted_block_ids(), vec![1]);
        }
    }

    mod aggregate_stats {
        use super::*;

        fn block(
            block_id: u64,
            size: u64,
            metadata_size: u64,
            record_count: u64,
            latest_record_time: u64,
            corrupted: Option<bool>,
        ) -> BlockEntry {
            BlockEntry {
                block_id,
                size,
                record_count,
                metadata_size,
                latest_record_time: Some(us_to_ts(&latest_record_time)),
                crc64: None,
                compression: None,
                corrupted,
                version: None,
            }
        }

        #[test]
        fn returns_default_for_empty_index() {
            assert_eq!(
                BlockIndex::new(PathBuf::from("index")).aggregate_stats(),
                BlockIndexSummary::default()
            );
        }

        #[test]
        fn includes_corrupted_blocks_in_totals_but_not_record_bounds() {
            let mut index = BlockIndex::new(PathBuf::from("index"));
            index.insert_or_update(block(1, 10, 1, 2, 10, Some(true)));
            index.insert_or_update(block(2, 20, 2, 0, 20, None));
            index.insert_or_update(block(3, 30, 3, 1, 30, None));

            assert_eq!(
                index.aggregate_stats(),
                BlockIndexSummary {
                    size: 66,
                    record_count: 3,
                    block_count: 3,
                    oldest_record: 3,
                    latest_record: 30,
                }
            );
        }

        #[test]
        fn returns_bounds_from_multiple_active_nonempty_blocks() {
            let mut index = BlockIndex::new(PathBuf::from("index"));
            index.insert_or_update(block(10, 1, 0, 1, 15, None));
            index.insert_or_update(block(20, 1, 0, 1, 25, None));

            let summary = index.aggregate_stats();
            assert_eq!(summary.oldest_record, 10);
            assert_eq!(summary.latest_record, 25);
        }
    }

    mod size {
        use super::*;

        fn block(block_id: u64, size: u64, metadata_size: u64) -> BlockEntry {
            BlockEntry {
                block_id,
                size,
                metadata_size,
                latest_record_time: Some(us_to_ts(&block_id)),
                ..Default::default()
            }
        }

        fn summed(index: &BlockIndex) -> u64 {
            index
                .info()
                .values()
                .map(|block| block.size + block.metadata_size)
                .sum()
        }

        #[test]
        fn follows_insert_update_and_remove() {
            let mut index = BlockIndex::new(PathBuf::from("index"));
            index.insert_or_update(block(1, 10, 1));
            index.insert_or_update(block(2, 20, 2));
            assert_eq!(index.size(), 33);

            index.insert_or_update(block(1, 100, 5));
            assert_eq!(index.size(), 127);
            assert_eq!(index.size(), summed(&index));

            index.remove_block(2);
            assert_eq!(index.size(), 105);
            index.remove_block(2);
            assert_eq!(index.size(), 105);
            index.remove_block(1);
            assert_eq!(index.size(), 0);
        }

        #[test]
        fn follows_changes_through_get_block_mut() {
            let mut index = BlockIndex::new(PathBuf::from("index"));
            index.insert_or_update(block(1, 10, 1));
            index.insert_or_update(block(2, 20, 2));

            {
                let mut entry = index.get_block_mut(1).unwrap();
                entry.size = 4;
                entry.metadata_size = 3;
            }
            assert_eq!(index.size(), 29);

            index.get_block_mut(2).unwrap().record_count = 7;
            assert_eq!(index.size(), 29);
            assert_eq!(index.size(), summed(&index));
        }

        #[tokio::test]
        async fn is_restored_on_load() {
            let path = tempdir().unwrap().keep().join(BLOCK_INDEX_FILE);
            let mut index = BlockIndex::new(path.clone());
            index.insert_or_update(block(1, 10, 1));
            index.insert_or_update(block(2, 20, 2));
            index.save().await.unwrap();

            let loaded = BlockIndex::try_load(path).await.unwrap();
            assert_eq!(loaded.size(), 33);
            assert_eq!(loaded.aggregate_stats().size, 33);
        }

        #[test]
        fn shared_size_follows_an_adopting_index() {
            let mut index = BlockIndex::new(PathBuf::from("index"));
            index.insert_or_update(block(1, 10, 1));
            let shared = index.shared_size();

            let mut replacement = BlockIndex::new(PathBuf::from("index"));
            replacement.insert_or_update(block(1, 10, 1));
            replacement.insert_or_update(block(2, 20, 2));
            replacement.adopt_shared_size(index.shared_size());
            assert_eq!(shared.load(Ordering::Acquire), 33);

            replacement.remove_block(1);
            assert_eq!(shared.load(Ordering::Acquire), 22);
        }
    }
}
