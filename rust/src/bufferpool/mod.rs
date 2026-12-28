//! Buffer pool implementation with pluggable eviction strategies.
//!
//! This module provides the core [`BufferPool`] type, which caches a fixed
//! number of frames in memory while backing them with a larger [`FramePool`](crate::framepool::FramePool).
//! When the cache is full and a new frame is requested, an eviction strategy
//! selects a victim frame to write back (if dirty) and remove.
//!
//! # Eviction Strategies
//!
//! - [`bottom_evictor`]: Evicts the least-recently-used unpinned frame (LRU)
//! - [`random_evictor`]: Randomly selects an unpinned frame for eviction
//!
//! Custom strategies can be implemented as functions matching the
//! `EvictorFn` signature.
//!
//! # Known Issues
//!
//! See the following issue for a known defect:
//! - [issue #14](https://github.com/pnathan/bufferpool/issues/14): `get_page` boundary check off-by-one

use rand::{Rng, thread_rng};
use std::collections::HashMap;
use std::sync::Arc;

// Re-export modules for integration tests
pub use crate::framepool;
pub use crate::unique_stack;

/// Identifier for a slot within the buffer pool's in-memory cache.
type BufferPoolId = u64;

/// Identifier for a frame within the backing frame pool.
type FramePoolId = u64;

/// Function signature for pluggable eviction strategies.
///
/// Receives the current cache slots and the LRU stack, and returns the
/// buffer pool ID of the slot to evict.
type EvictorFn<T> = fn(
    &[Option<framepool::PageFrame<T>>],
    &unique_stack::UniqueStack<BufferPoolId>,
) -> Result<BufferPoolId, BufferPoolErrors>;

/// Errors that can occur during buffer pool operations.
#[derive(Debug)]
pub enum BufferPoolErrors {
    /// No page could be selected for eviction (all candidates are pinned).
    NoEvictablePage,
    /// The requested page is not available in the backing store.
    NoPageAvailable,
}

impl std::fmt::Display for BufferPoolErrors {
    fn fmt(&self, fmt: &mut std::fmt::Formatter) -> std::fmt::Result {
        fmt.write_str(match self {
            Self::NoEvictablePage => "no evictable pages",
            Self::NoPageAvailable => "no available pages",
        })
    }
}

impl std::error::Error for BufferPoolErrors {}

/// Random eviction strategy.
///
/// Randomly selects an unpinned, non-empty slot for eviction. Gives up after
/// `pages.len()` consecutive pinned candidates, returning
/// [`BufferPoolErrors::NoEvictablePage`].
///
/// # Note
///
/// `None` (empty) slots do not increment the trial counter, which could lead
/// to excessive iterations if the cache state is inconsistent.
/// See [issue #16](https://github.com/pnathan/bufferpool/issues/16).
pub fn random_evictor<T>(
    pages: &[Option<framepool::PageFrame<T>>],
    _: &unique_stack::UniqueStack<BufferPoolId>,
) -> Result<BufferPoolId, BufferPoolErrors> {
    let mut rng = thread_rng();
    let len = pages.len();
    let mut trials = 0;
    loop {
        let n: usize = rng.gen_range(0..len);
        match &pages[n as usize] {
            None => continue,
            Some(page) => {
                if page.is_pinned() {
                    trials += 1;
                    if trials > len {
                        return Err(BufferPoolErrors::NoEvictablePage);
                    }
                    continue;
                } else {
                    return Ok(n as BufferPoolId);
                }
            }
        }
    }
}

/// Bottom (least-recently-used) eviction strategy.
///
/// Iterates the LRU stack from bottom (least recently used) to top, returning
/// the first unpinned, non-empty slot found. Returns
/// [`BufferPoolErrors::NoEvictablePage`] if all slots are pinned or empty.
pub fn bottom_evictor<T>(
    pages: &[Option<framepool::PageFrame<T>>],
    lru: &unique_stack::UniqueStack<BufferPoolId>,
) -> Result<BufferPoolId, BufferPoolErrors>
where
    T: Clone,
{
    for i in lru.order() {
        match &pages[i as usize] {
            None => continue,
            Some(page) => {
                if page.is_pinned() {
                    continue;
                } else {
                    return Ok(i as BufferPoolId);
                }
            }
        }
    }
    Err(BufferPoolErrors::NoEvictablePage)
}

/// A fixed-size in-memory cache over a larger backing [`FramePool`](crate::framepool::FramePool).
///
/// `BufferPool` keeps at most `size` frames loaded in memory. When a frame is
/// requested that is not cached and the pool is full, the configured eviction
/// strategy selects a victim slot. If the victim is dirty, it is written back
/// to the backing store before being replaced.
///
/// # Type Parameters
///
/// - `'a`: Lifetime of the mutable borrow of the backing frame pool
/// - `T`: The type of data stored in each frame (must be `Clone`)
///
/// # Examples
///
/// ```
/// use bufferpool::bufferpool::{BufferPool, bottom_evictor};
/// use bufferpool::framepool::{MemPool, FramePool};
/// use std::sync::Arc;
///
/// let mut pool = MemPool::new();
/// pool.resize(10).unwrap();
/// for i in 0..10 {
///     pool.put_frame(i, Arc::new(i)).unwrap();
/// }
///
/// let mut bp = BufferPool::new(3, &mut pool, bottom_evictor);
/// let page = bp.get_page(0).unwrap();
/// assert_eq!(page.data(), 0);
/// ```
pub struct BufferPool<'a, T>
where
    T: Clone,
{
    // number of pages this bufferpool holds
    size: usize,
    // the pages that are loaded
    // None indicates an unloaded page.
    // BufferPoolIDs index into this.
    pages: Vec<Option<framepool::PageFrame<T>>>,

    // maps bufferpool ids to framepool ids
    buf2frame: HashMap<BufferPoolId, FramePoolId>,
    // maps framepool ids to bufferpool ids
    frame2buf: HashMap<FramePoolId, BufferPoolId>,
    // for removing the least used page
    lru: unique_stack::UniqueStack<BufferPoolId>,

    evictor: EvictorFn<T>,
    // the framepool that this bufferpool uses
    // FramePoolIds index into this.
    frame_pool: &'a mut dyn framepool::FramePool<T>,
}

/// Iterator over all frames in a [`BufferPool`], yielding cloned data.
///
/// Created by calling [`into_iter`](IntoIterator::into_iter) on a `&mut BufferPool`.
/// Iteration transparently loads frames from the backing store, evicting as
/// needed. Each item is a clone of the frame's data (`T`).
///
/// # Examples
///
/// ```
/// use bufferpool::bufferpool::{BufferPool, bottom_evictor};
/// use bufferpool::framepool::{MemPool, FramePool};
/// use std::sync::Arc;
///
/// let mut pool = MemPool::new();
/// pool.resize(5).unwrap();
/// for i in 0..5u64 {
///     pool.put_frame(i, Arc::new((i * 10) as i32)).unwrap();
/// }
///
/// let mut bp = BufferPool::new(2, &mut pool, bottom_evictor);
/// let all: Vec<i32> = (&mut bp).into_iter().collect();
/// assert_eq!(all, vec![0, 10, 20, 30, 40]);
/// ```
pub struct BufferPoolIterator<'a, T>
where
    T: Clone,
{
    buffer_pool: &'a mut BufferPool<'a, T>,
    current_index: FramePoolId,
    total_size: u64,
}

impl<'a, T> Iterator for BufferPoolIterator<'a, T>
where
    T: Clone,
{
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        if self.current_index >= self.total_size {
            return None;
        }

        // Use BufferPool's get_page method to transparently handle caching
        let result = self
            .buffer_pool
            .get_page(self.current_index)
            .map(|page| page.data());

        self.current_index += 1;
        result
    }
}

impl<'a, T> IntoIterator for &'a mut BufferPool<'a, T>
where
    T: Clone,
{
    type Item = T;
    type IntoIter = BufferPoolIterator<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        let total_size = self.frame_pool.size();
        BufferPoolIterator {
            buffer_pool: self,
            current_index: 0,
            total_size,
        }
    }
}

impl<'a, T> BufferPool<'a, T>
where
    T: Clone,
{
    /// Creates a new BufferPool with the specified size, backing storage, and eviction policy.
    ///
    /// # Arguments
    /// * `size` - Maximum number of pages to cache in memory
    /// * `pool` - The backing storage (MemPool or DiskPool)
    /// * `evictor` - Function to select which page to evict when cache is full
    pub fn new(
        size: usize,
        pool: &'a mut dyn framepool::FramePool<T>,
        evictor: EvictorFn<T>,
    ) -> Self {
        let mut alloced_pages = Vec::new();
        for _i in 0..size {
            alloced_pages.push(None);
        }
        BufferPool {
            size,
            pages: alloced_pages,
            buf2frame: HashMap::new(),
            frame2buf: HashMap::new(),
            lru: unique_stack::UniqueStack::new(),
            evictor,
            frame_pool: pool,
        }
    }

    /// Ensures that the backing storage has allocated space up to the given index.
    pub fn ensure_allocation(&mut self, count: FramePoolId) -> Result<(), String> {
        self.frame_pool.resize(count)
    }

    /// Writes a dirty page back to the backing storage if it's in the buffer pool.
    pub fn sync_index(&mut self, frame_idx: FramePoolId) -> Result<(), String> {
        if !self.frame2buf.contains_key(&frame_idx) {
            return Ok(());
        }
        let buf_idx = self.frame2buf[&frame_idx];
        let page = self.pages[buf_idx as usize]
            .as_ref()
            .ok_or("unable to access index".to_string())?;
        if page.is_dirty() {
            let data_arc = page.get_data_arc();
            self.frame_pool.put_frame(frame_idx, data_arc)?
        }
        Ok(())
    }

    /// Writes data to the page at the given index.
    pub fn put_page(&mut self, frame_idx: FramePoolId, data: T) -> Result<(), BufferPoolErrors> {
        let page = self
            .get_page(frame_idx)
            .ok_or(BufferPoolErrors::NoPageAvailable)?;
        page.with_data(|d: &mut T| *d = data);
        Ok(())
    }

    /// Flushes all dirty pages back to the backing storage.
    pub fn flush_all(&mut self) -> Result<(), String> {
        for (buf_idx, frame_idx) in self.buf2frame.clone() {
            if let Some(page) = &self.pages[buf_idx as usize]
                && page.is_dirty()
            {
                let data_arc = page.get_data_arc();
                self.frame_pool.put_frame(frame_idx, data_arc)?;
                page.set_dirty(false);
            }
        }
        Ok(())
    }

    /// Returns a reference to the page at the given index, loading it if necessary.
    ///
    /// If the page is not cached and the pool is full, the eviction strategy
    /// selects a victim. Dirty victims are written back to the backing store.
    /// The LRU tracking is updated on every access.
    ///
    /// Returns `None` if the index is out of bounds or the page cannot be loaded.
    ///
    /// # Note
    ///
    /// The bounds check uses `>` instead of `>=`, so an index exactly equal to
    /// the pool size passes the guard and fails downstream. See
    /// [issue #14](https://github.com/pnathan/bufferpool/issues/14).
    pub fn get_page(&mut self, frame_idx: FramePoolId) -> Option<&framepool::PageFrame<T>> {
        // If this is beyond the size of the backing frame, then we can't get the page.
        if frame_idx > self.frame_pool.size() {
            return None;
        }

        if !self.frame2buf.contains_key(&frame_idx) {
            // Then we don't have the page loaded.
            if self.frame2buf.len() == self.size {
                // Precondition of this block: the BufferPool is full.

                // Then we are full and must evict the least recently used page.
                let victim_idx = (self.evictor)(&self.pages, &self.lru).ok()?; // Select a bufferID to remove.

                let victim_page = self.pages[victim_idx as usize].as_ref().unwrap();
                // Get the frame_id that was mapped to this buffer slot
                let victim_frame_id = self.buf2frame[&victim_idx];

                if victim_page.is_dirty() {
                    // Flush the page to the pool
                    let d = self.pages[victim_idx as usize].as_ref()?;
                    let data_arc = d.get_data_arc();
                    self.frame_pool.put_frame(victim_frame_id, data_arc).ok()?;
                }
                // Precondition: the page is not dirty, or we have flushed it.

                self.pages[victim_idx as usize] = None;
                self.buf2frame.remove(&victim_idx);
                self.frame2buf.remove(&victim_frame_id);
                self.lru.delete(victim_idx);

                // Postcondition of this block: the block is not full, we have 1 slot open.
            }

            // Precondition: We are not full, which is a None element in the self.pages vec.

            let target_idx = self.pages.iter().position(|x| x.is_none())? as BufferPoolId;

            let frame_data = self.frame_pool.get_frame_ref(frame_idx).ok()?;
            let new_frame = framepool::PageFrame::new_with_arc(frame_data);

            self.pages[target_idx as usize] = Some(new_frame);
            self.buf2frame.insert(target_idx, frame_idx);
            self.frame2buf.insert(frame_idx, target_idx);
        }

        match self.frame2buf.get(&frame_idx) {
            None => None, // this should be an assert tbh.
            Some(buffer_id) => {
                let b: u64 = *buffer_id;
                self.lru.push(b);
                self.pages[b as usize].as_ref()
            }
        }
    }
}

/// Maps a flat sequence of elements onto buffer pool pages with a fixed stride.
///
/// Each page stores up to `stride` elements as a `Vec<T>`. The backing frame
/// pool stores `Vec<T>` values, where each vector represents one page chunk.
///
/// # Examples
///
/// ```
/// use bufferpool::bufferpool::SlabMapper;
/// use bufferpool::framepool::{MemPool, FramePool};
///
/// let mut pool = MemPool::<Vec<i32>>::new();
/// let mut mapper = SlabMapper::new(5, &mut pool, 3);
/// mapper.flush(vec![10, 20, 30, 40, 50]).unwrap();
///
/// assert_eq!(mapper.get(0), Some(10));
/// assert_eq!(mapper.get(1), Some(20));
/// assert_eq!(mapper.get(2), Some(30));
/// assert_eq!(mapper.get(3), Some(40));
/// assert_eq!(mapper.get(4), Some(50));
/// ```
pub struct SlabMapper<'a, T>
where
    T: Clone,
{
    slab: BufferPool<'a, Vec<T>>,
    stride: usize,
    total_items: usize,
}

impl<'a, T> SlabMapper<'a, T>
where
    T: Clone,
{
    /// Creates a new `SlabMapper` with the given buffer pool size and stride.
    ///
    /// The backing frame pool must store `Vec<T>` values (one vec per page).
    /// Uses [`bottom_evictor`] as the eviction strategy.
    pub fn new(size: usize, pool: &'a mut dyn framepool::FramePool<Vec<T>>, stride: usize) -> Self {
        SlabMapper {
            slab: BufferPool::new(size, pool, bottom_evictor),
            stride,
            total_items: 0,
        }
    }

    /// Returns the total number of items stored in the slab.
    pub fn len(&self) -> usize {
        self.total_items
    }

    /// Returns `true` if the slab contains no items.
    pub fn is_empty(&self) -> bool {
        self.total_items == 0
    }

    /// Writes a sequence of elements to the slab, distributed across pages.
    ///
    /// Elements are chunked into groups of `stride` and each chunk is stored
    /// as a `Vec<T>` on a separate page. The final chunk may have fewer than
    /// `stride` elements.
    ///
    /// Uses a two-phase commit to maintain consistency between the backing
    /// store and the buffer pool's in-memory cache:
    /// - Phase 1: Write all chunks to the backing store. If this fails,
    ///   nothing has been modified in the buffer pool.
    /// - Phase 2: Update the buffer pool's in-memory cache. Errors are
    ///   collected and reported together so the caller knows which frames
    ///   failed to update.
    pub fn flush(&mut self, seq: Vec<T>) -> Result<(), String> {
        self.total_items = seq.len();
        let required_allocation = seq.len().div_ceil(self.stride);
        self.slab
            .ensure_allocation(required_allocation as FramePoolId)?;

        let chunks: Vec<Vec<T>> = seq.chunks(self.stride).map(|c| c.to_vec()).collect();

        // Phase 1: Write to backing store (external, out of our control).
        // If this fails, nothing has been modified in the buffer pool cache.
        for (i, chunk) in chunks.iter().enumerate() {
            self.slab
                .frame_pool
                .put_frame(i as FramePoolId, Arc::new(chunk.clone()))
                .map_err(|e| format!("Failed to write to backing store at frame {}: {}", i, e))?;
        }

        // Phase 2: Update BufferPool in-memory cache (under our control).
        // If this fails after backing store writes succeeded, the cache may
        // be inconsistent with the backing store. Collect all errors and
        // report them together.
        let mut buffer_errors = Vec::new();
        for (i, chunk) in chunks.iter().enumerate() {
            if let Err(e) = self.slab.put_page(i as FramePoolId, chunk.clone()) {
                buffer_errors.push((i, e));
            }
        }

        if !buffer_errors.is_empty() {
            let error_msgs: Vec<String> = buffer_errors
                .into_iter()
                .map(|(frame, err)| format!("Frame {}: {}", frame, err))
                .collect();
            return Err(format!(
                "BufferPool cache updates failed (backing store was updated): {}",
                error_msgs.join("; ")
            ));
        }

        Ok(())
    }

    /// Returns the element at the given index in the slab.
    ///
    /// Computes the page index as `idx / stride` and the offset within the
    /// page as `idx % stride`, then returns the element at that offset.
    /// Returns `None` if the index is out of bounds.
    pub fn get(&mut self, idx: usize) -> Option<T> {
        if idx >= self.total_items {
            return None;
        }
        let page_idx = (idx / self.stride) as FramePoolId;
        let offset = idx % self.stride;
        self.slab
            .get_page(page_idx)
            .and_then(|page| page.data().get(offset).cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framepool;
    use crate::framepool::{FramePool, MemPool};
    use crate::unique_stack;

    #[test]
    fn test_new() {
        let mut pool = MemPool::<u8>::new();
        let bp = BufferPool::<u8>::new(10, &mut pool, bottom_evictor);
        assert_eq!(bp.size, 10);
        assert_eq!(bp.pages.len(), 10);
        assert_eq!(bp.buf2frame.len(), 0);
        assert_eq!(bp.frame2buf.len(), 0);
        assert_eq!(bp.lru.len(), 0);
    }

    #[test]
    fn test_get_page_loads_from_pool() {
        let mut mem_pool = MemPool::<u8>::new();
        mem_pool.resize(1).unwrap();

        let data_arc = Arc::new(42u8);
        mem_pool.put_frame(0, data_arc).unwrap();

        let mut bp = BufferPool::<u8>::new(10, &mut mem_pool, bottom_evictor);

        // First access should load from pool
        let page = bp.get_page(0).unwrap();
        assert_eq!(page.data(), 42u8);
        assert_eq!(bp.frame2buf.len(), 1);
        assert_eq!(bp.buf2frame.len(), 1);
    }

    #[test]
    fn test_put_page() {
        let mut mem_pool = MemPool::<u8>::new();
        mem_pool.resize(10).unwrap();

        // Initialize with dummy data
        for i in 0..10 {
            let data_arc = Arc::new(i as u8);
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        let mut bp = BufferPool::<u8>::new(5, &mut mem_pool, bottom_evictor);

        bp.put_page(0, 100).unwrap();
        let page = bp.get_page(0).unwrap();
        assert_eq!(page.data(), 100);
    }

    #[test]
    fn test_eviction_when_full() {
        let mut mem_pool = MemPool::<u8>::new();
        mem_pool.resize(10).unwrap();

        // Initialize with data
        for i in 0..10 {
            let data_arc = Arc::new(i as u8);
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        let mut bp = BufferPool::<u8>::new(3, &mut mem_pool, bottom_evictor);

        // Load 3 pages (fills buffer)
        bp.get_page(0);
        bp.get_page(1);
        bp.get_page(2);
        assert_eq!(bp.frame2buf.len(), 3);

        // Load 4th page should trigger eviction
        bp.get_page(3);
        assert_eq!(bp.frame2buf.len(), 3); // Still 3, one was evicted
        assert!(bp.frame2buf.contains_key(&3)); // New page is loaded
    }

    #[test]
    fn test_lru_tracking() {
        let mut mem_pool = MemPool::<u8>::new();
        mem_pool.resize(5).unwrap();

        for i in 0..5 {
            let data_arc = Arc::new(i as u8);
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        let mut bp = BufferPool::<u8>::new(3, &mut mem_pool, bottom_evictor);

        bp.get_page(0);
        bp.get_page(1);
        bp.get_page(2);

        // Access page 0 again, should move to top of LRU
        bp.get_page(0);

        // Load new page, should evict page 1 (least recently used)
        bp.get_page(3);
        assert!(!bp.frame2buf.contains_key(&1));
        assert!(bp.frame2buf.contains_key(&0));
        assert!(bp.frame2buf.contains_key(&2));
        assert!(bp.frame2buf.contains_key(&3));
    }

    #[test]
    fn test_dirty_page_flush() {
        let mut mem_pool = MemPool::<Vec<u8>>::new();
        mem_pool.resize(2).unwrap();

        let data_arc = Arc::new(vec![1, 2, 3]);
        mem_pool.put_frame(0, data_arc).unwrap();

        let data_arc2 = Arc::new(vec![5, 6]);
        mem_pool.put_frame(1, data_arc2).unwrap();

        let mut bp = BufferPool::<Vec<u8>>::new(1, &mut mem_pool, bottom_evictor);

        // Load and modify page
        {
            let page = bp.get_page(0).unwrap();
            page.with_data(|v| v.push(4));
            assert!(page.is_dirty());
        }

        // Load another page, should flush dirty page
        bp.get_page(1);

        // Reload page 0 to verify it was flushed
        let page = bp.get_page(0).unwrap();
        assert_eq!(page.data(), vec![1, 2, 3, 4]);
    }

    #[test]
    fn test_sync_index() {
        let mut mem_pool = MemPool::<String>::new();
        mem_pool.resize(1).unwrap();

        let data_arc = Arc::new("initial".to_string());
        mem_pool.put_frame(0, data_arc).unwrap();

        let mut bp = BufferPool::<String>::new(2, &mut mem_pool, bottom_evictor);

        // Load and modify
        let page = bp.get_page(0).unwrap();
        page.put("modified".to_string());

        // Sync the page
        bp.sync_index(0).unwrap();

        // Verify it was written to backing storage
        let frame_arc = mem_pool.get_frame_ref(0).unwrap();
        assert_eq!(*frame_arc, "modified");
    }

    #[test]
    fn test_sync_index_not_loaded() {
        let mut mem_pool = MemPool::<u8>::new();
        let mut bp = BufferPool::<u8>::new(2, &mut mem_pool, bottom_evictor);

        // Syncing a page that's not loaded should be OK
        let result = bp.sync_index(0);
        assert!(result.is_ok());
    }

    #[test]
    fn test_flush_all() {
        let mut mem_pool = MemPool::<i32>::new();
        mem_pool.resize(3).unwrap();

        for i in 0..3 {
            let data_arc = Arc::new((i * 10) as i32);
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        let mut bp = BufferPool::<i32>::new(3, &mut mem_pool, bottom_evictor);

        // Load and modify all pages
        for i in 0..3 {
            let page = bp.get_page(i).unwrap();
            page.put((i * 10 + 1) as i32);
        }

        // Flush all
        bp.flush_all().unwrap();

        // Verify all were written
        for i in 0..3 {
            let frame_arc = mem_pool.get_frame_ref(i).unwrap();
            assert_eq!(*frame_arc, (i * 10 + 1) as i32);
        }
    }

    #[test]
    fn test_ensure_allocation() {
        let mut mem_pool = MemPool::<u8>::new();
        let mut bp = BufferPool::<u8>::new(2, &mut mem_pool, bottom_evictor);

        bp.ensure_allocation(5).unwrap();

        // Check size through the buffer pool's frame_pool reference
        assert_eq!(bp.frame_pool.size(), 5);
    }

    #[test]
    fn test_get_page_beyond_size() {
        let mut mem_pool = MemPool::<u8>::new();
        mem_pool.resize(5).unwrap();

        let mut bp = BufferPool::<u8>::new(2, &mut mem_pool, bottom_evictor);

        let page = bp.get_page(10);
        assert!(page.is_none());
    }

    #[test]
    fn test_pinned_page_not_evicted() {
        let mut mem_pool = MemPool::<u8>::new();
        mem_pool.resize(5).unwrap();

        for i in 0..5 {
            let data_arc = Arc::new(i as u8);
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        let mut bp = BufferPool::<u8>::new(2, &mut mem_pool, bottom_evictor);

        // Load and pin page 0
        {
            let page0 = bp.get_page(0).unwrap();
            page0.pin();
        }

        // Load page 1
        bp.get_page(1);

        // Try to load page 2 - should evict page 1, not pinned page 0
        bp.get_page(2);

        assert!(bp.frame2buf.contains_key(&0)); // Pinned page still there
        assert!(!bp.frame2buf.contains_key(&1)); // Page 1 was evicted
        assert!(bp.frame2buf.contains_key(&2)); // New page loaded

        // Unpin page 0
        if let Some(page0) = bp.pages[0].as_ref() {
            page0.unpin();
        }
    }

    #[test]
    fn test_bottom_evictor() {
        let mut pages: Vec<Option<framepool::PageFrame<u8>>> = Vec::new();
        for _ in 0..5 {
            pages.push(None);
        }
        pages[0] = Some(framepool::PageFrame::new(0));
        pages[2] = Some(framepool::PageFrame::new(2));
        pages[4] = Some(framepool::PageFrame::new(4));

        let mut lru = unique_stack::UniqueStack::new();
        lru.push(2); // Least recently used
        lru.push(0);
        lru.push(4); // Most recently used

        let evicted = bottom_evictor::<u8>(&pages, &lru).unwrap();
        assert_eq!(evicted, 2); // Should evict least recently used
    }

    #[test]
    fn test_bottom_evictor_all_pinned() {
        let mut pages: Vec<Option<framepool::PageFrame<u8>>> = Vec::new();
        for _ in 0..3 {
            pages.push(None);
        }

        for (i, page) in pages.iter_mut().enumerate().take(3) {
            let frame = framepool::PageFrame::new(i as u8);
            frame.pin();
            *page = Some(frame);
        }

        let mut lru = unique_stack::UniqueStack::new();
        lru.push(0);
        lru.push(1);
        lru.push(2);

        let result = bottom_evictor::<u8>(&pages, &lru);
        assert!(result.is_err());

        // Unpin to cleanup
        for p in pages.iter().flatten() {
            p.unpin();
        }
    }

    #[test]
    fn test_random_evictor() {
        let mut pages: Vec<Option<framepool::PageFrame<u8>>> = Vec::new();
        for _ in 0..10 {
            pages.push(None);
        }

        // Fill some slots
        for i in [1, 3, 5, 7, 9] {
            pages[i] = Some(framepool::PageFrame::new(i as u8));
        }

        let lru = unique_stack::UniqueStack::new();

        let evicted = random_evictor::<u8>(&pages, &lru).unwrap();
        assert!([1, 3, 5, 7, 9].contains(&(evicted as usize)));
    }

    #[test]
    fn test_random_evictor_all_pinned() {
        let mut pages: Vec<Option<framepool::PageFrame<u8>>> = Vec::new();
        for _ in 0..3 {
            pages.push(None);
        }

        for (i, page) in pages.iter_mut().enumerate().take(3) {
            let frame = framepool::PageFrame::new(i as u8);
            frame.pin();
            *page = Some(frame);
        }

        let lru = unique_stack::UniqueStack::new();
        let result = random_evictor::<u8>(&pages, &lru);
        assert!(result.is_err());

        // Unpin to cleanup
        for p in pages.iter().flatten() {
            p.unpin();
        }
    }

    #[test]
    fn test_error_display() {
        let err = BufferPoolErrors::NoEvictablePage;
        assert_eq!(format!("{}", err), "no evictable pages");

        let err = BufferPoolErrors::NoPageAvailable;
        assert_eq!(format!("{}", err), "no available pages");
    }

    #[test]
    fn test_with_diskpool() {
        let test_dir = "/tmp/test_bufferpool_disk";
        let _ = std::fs::remove_dir_all(test_dir);

        let mut disk_pool = framepool::DiskPool::new::<String>(test_dir);
        <framepool::DiskPool as framepool::FramePool<String>>::resize(&mut disk_pool, 3).unwrap();

        // Write initial data
        for i in 0..3 {
            let data_arc = Arc::new(format!("page_{}", i));
            <framepool::DiskPool as framepool::FramePool<String>>::put_frame(
                &mut disk_pool,
                i,
                data_arc,
            )
            .unwrap();
        }

        let mut bp = BufferPool::<String>::new(2, &mut disk_pool, bottom_evictor);

        // Test operations
        let page = bp.get_page(0).unwrap();
        assert_eq!(page.data(), "page_0");

        bp.put_page(1, "modified_1".to_string()).unwrap();
        bp.flush_all().unwrap();

        // Verify persistence
        let frame_arc =
            <framepool::DiskPool as framepool::FramePool<String>>::get_frame_ref(&mut disk_pool, 1)
                .unwrap();
        assert_eq!(*frame_arc, "modified_1");

        // Clean up
        let _ = std::fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_slab_mapper_new() {
        let mut mem_pool = MemPool::<Vec<i32>>::new();
        let mapper = SlabMapper::new(5, &mut mem_pool, 10);
        assert_eq!(mapper.stride, 10);
        assert!(mapper.is_empty());
        assert_eq!(mapper.len(), 0);
    }

    #[test]
    fn test_slab_mapper_flush() {
        let mut mem_pool = MemPool::<Vec<i32>>::new();
        let mut mapper = SlabMapper::new(5, &mut mem_pool, 3);

        let data = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        mapper.flush(data).unwrap();

        assert_eq!(mapper.len(), 10);
        assert!(!mapper.is_empty());

        // Drop mapper to release the borrow, then check pool size
        drop(mapper);
        // Should have allocated 4 pages (10 items / 3 stride = 4 pages)
        assert_eq!(mem_pool.size(), 4);
    }

    #[test]
    fn test_slab_mapper_get() {
        let mut mem_pool = MemPool::<Vec<i32>>::new();
        let mut mapper = SlabMapper::new(5, &mut mem_pool, 3);

        let data = vec![10, 20, 30, 40, 50];
        mapper.flush(data).unwrap();

        // Every index should return the correct element
        assert_eq!(mapper.get(0), Some(10));
        assert_eq!(mapper.get(1), Some(20));
        assert_eq!(mapper.get(2), Some(30));
        assert_eq!(mapper.get(3), Some(40));
        assert_eq!(mapper.get(4), Some(50));
    }

    #[test]
    fn test_slab_mapper_get_out_of_bounds() {
        let mut mem_pool = MemPool::<Vec<i32>>::new();
        let mut mapper = SlabMapper::new(2, &mut mem_pool, 2);

        let data = vec![10, 20, 30];
        mapper.flush(data).unwrap();

        assert_eq!(mapper.get(100), None);
        assert_eq!(mapper.get(3), None); // Only 3 items (0,1,2)
        assert_eq!(mapper.get(4), None);
    }

    #[test]
    fn test_slab_mapper_with_diskpool() {
        let test_dir = "/tmp/test_slabmapper_disk";
        let _ = std::fs::remove_dir_all(test_dir);

        let mut disk_pool = framepool::DiskPool::new::<Vec<String>>(test_dir);
        let mut mapper = SlabMapper::new(3, &mut disk_pool, 2);

        let data = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
            "e".to_string(),
        ];

        mapper.flush(data).unwrap();

        assert_eq!(mapper.get(0), Some("a".to_string()));
        assert_eq!(mapper.get(1), Some("b".to_string()));
        assert_eq!(mapper.get(2), Some("c".to_string()));
        assert_eq!(mapper.get(3), Some("d".to_string()));
        assert_eq!(mapper.get(4), Some("e".to_string()));

        // Clean up
        let _ = std::fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_put_page_no_page_available() {
        let mut mem_pool = MemPool::<u8>::new();
        // Don't resize the pool, so there are no pages

        let mut bp = BufferPool::<u8>::new(5, &mut mem_pool, bottom_evictor);

        let result = bp.put_page(0, 42);
        assert!(result.is_err());
        match result {
            Err(BufferPoolErrors::NoPageAvailable) => (),
            _ => panic!("Expected NoPageAvailable error"),
        }
    }

    #[test]
    fn test_eviction_correctness_stress() {
        // Stress test to ensure eviction logic maintains consistent state
        let mut mem_pool = MemPool::<String>::new();
        mem_pool.resize(20).unwrap();

        // Initialize backing storage with data
        for i in 0..20 {
            let data_arc = Arc::new(format!("page_{}", i));
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        let mut bp = BufferPool::<String>::new(3, &mut mem_pool, bottom_evictor);

        // Perform many operations to stress test the eviction logic
        for round in 0..10 {
            for i in 0..20 {
                let page = bp.get_page(i);
                assert!(page.is_some(), "Should be able to load page {}", i);

                // Verify mapping consistency after each operation
                assert_eq!(
                    bp.frame2buf.len(),
                    bp.buf2frame.len(),
                    "Mapping lengths should be equal in round {}, access {}",
                    round,
                    i
                );
                assert!(
                    bp.frame2buf.len() <= 3,
                    "Should never exceed buffer pool size"
                );

                // Verify bidirectional mapping consistency
                for (frame_id, buf_id) in &bp.frame2buf {
                    assert_eq!(
                        bp.buf2frame[buf_id], *frame_id,
                        "Bidirectional mapping should be consistent"
                    );
                }

                for (buf_id, frame_id) in &bp.buf2frame {
                    assert_eq!(
                        bp.frame2buf[frame_id], *buf_id,
                        "Reverse mapping should be consistent"
                    );
                }
            }
        }
    }

    #[test]
    fn test_slab_mapper_transaction_safety() {
        let mut mem_pool = MemPool::<Vec<i32>>::new();
        let mut mapper = SlabMapper::new(3, &mut mem_pool, 2);

        // Test successful case
        let data = vec![10, 20, 30, 40, 50];
        let result = mapper.flush(data.clone());
        assert!(result.is_ok(), "Flush should succeed");

        // Verify ALL data was written correctly (not just first element of each stride)
        for (i, expected) in data.iter().enumerate() {
            let val = mapper.get(i);
            assert_eq!(
                val,
                Some(*expected),
                "Should retrieve correct value at index {}",
                i
            );
        }

        // Test with empty data - should handle gracefully
        let empty_data: Vec<i32> = vec![];
        let result = mapper.flush(empty_data);
        assert!(result.is_ok(), "Empty flush should succeed");
        assert!(mapper.is_empty());
    }

    #[test]
    fn test_bufferpool_errors_display() {
        // Test all error variants display correctly
        let no_evict_err = BufferPoolErrors::NoEvictablePage;
        let no_page_err = BufferPoolErrors::NoPageAvailable;

        assert_eq!(format!("{}", no_evict_err), "no evictable pages");
        assert_eq!(format!("{}", no_page_err), "no available pages");
    }

    #[test]
    fn test_sync_index_with_clean_page() {
        let mut mem_pool = framepool::MemPool::new();
        mem_pool.resize(1).unwrap();
        let data_arc = Arc::new(42u8);
        mem_pool.put_frame(0, data_arc).unwrap();

        let mut bp = BufferPool::<u8>::new(2, &mut mem_pool, bottom_evictor);

        // Get a page
        let _page = bp.get_page(0).unwrap();
        // Don't mark it dirty

        // Syncing a clean page should be a no-op
        let result = bp.sync_index(0);
        assert!(result.is_ok());
    }

    #[test]
    fn test_flush_all_empty_pool() {
        let mut mem_pool = framepool::MemPool::new();
        let mut bp = BufferPool::<u8>::new(2, &mut mem_pool, bottom_evictor);

        // Flush empty pool should succeed
        let result = bp.flush_all();
        assert!(result.is_ok());
    }

    #[test]
    fn test_get_page_beyond_available() {
        let mut mem_pool = framepool::MemPool::new();
        let mut bp = BufferPool::<u8>::new(1, &mut mem_pool, bottom_evictor);

        // Try to get a page beyond what's available
        let result = bp.get_page(100);
        assert!(result.is_none());
    }

    #[test]
    fn test_bufferpool_iterator_basic() {
        let mut mem_pool = MemPool::<String>::new();
        mem_pool.resize(3).unwrap();

        // Initialize with test data
        for i in 0..3 {
            let data_arc = Arc::new(format!("data_{}", i));
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        let mut bp = BufferPool::<String>::new(2, &mut mem_pool, bottom_evictor);

        // Collect all data using the iterator
        let collected: Vec<String> = (&mut bp).into_iter().collect();

        assert_eq!(collected.len(), 3);
        assert_eq!(collected[0], "data_0");
        assert_eq!(collected[1], "data_1");
        assert_eq!(collected[2], "data_2");
    }

    #[test]
    fn test_bufferpool_iterator_with_caching() {
        let mut mem_pool = MemPool::<i32>::new();
        mem_pool.resize(5).unwrap();

        // Initialize with test data
        for i in 0..5 {
            let data_arc = Arc::new((i * 10) as i32);
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        // Small buffer pool to force evictions
        let mut bp = BufferPool::<i32>::new(2, &mut mem_pool, bottom_evictor);

        // Iterate and verify caching is transparent
        let collected: Vec<i32> = (&mut bp).into_iter().collect();
        let sum: i32 = collected.iter().sum();

        assert_eq!(sum, 100);
        assert_eq!(collected.len(), 5);

        // Note: Can't check internal state after consuming the iterator
        // because it requires accessing bp after it's been mutably borrowed
    }

    #[test]
    fn test_bufferpool_iterator_empty() {
        let mut mem_pool = MemPool::<u8>::new();
        let mut bp = BufferPool::<u8>::new(5, &mut mem_pool, bottom_evictor);

        let collected: Vec<u8> = (&mut bp).into_iter().collect();
        assert_eq!(collected.len(), 0);
    }

    #[test]
    fn test_bufferpool_iterator_partial_data() {
        let mut mem_pool = MemPool::<Option<String>>::new();
        mem_pool.resize(3).unwrap();

        // Only populate some frames
        let data1 = Arc::new(Some("first".to_string()));
        let data2 = Arc::new(None);
        let data3 = Arc::new(Some("third".to_string()));

        mem_pool.put_frame(0, data1).unwrap();
        mem_pool.put_frame(1, data2).unwrap();
        mem_pool.put_frame(2, data3).unwrap();

        let mut bp = BufferPool::<Option<String>>::new(2, &mut mem_pool, bottom_evictor);

        let collected: Vec<Option<String>> = (&mut bp).into_iter().collect();

        assert_eq!(collected.len(), 3);
        assert_eq!(collected[0], Some("first".to_string()));
        assert_eq!(collected[1], None);
        assert_eq!(collected[2], Some("third".to_string()));
    }

    #[test]
    fn test_bufferpool_iterator_stress() {
        let mut mem_pool = MemPool::<usize>::new();
        mem_pool.resize(100).unwrap();

        // Initialize with index values
        for i in 0..100 {
            let data_arc = Arc::new(i as usize);
            mem_pool.put_frame(i, data_arc).unwrap();
        }

        // Very small buffer to force lots of evictions
        let mut bp = BufferPool::<usize>::new(3, &mut mem_pool, bottom_evictor);

        let collected: Vec<usize> = (&mut bp).into_iter().collect();

        assert_eq!(collected.len(), 100);
        for (i, &value) in collected.iter().enumerate() {
            assert_eq!(value, i, "Value at index {} should be {}", i, i);
        }
    }
}
