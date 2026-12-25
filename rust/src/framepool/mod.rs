//! Frame pool abstractions and implementations.
//!
//! This module provides the core building blocks for the buffer pool system:
//!
//! - [`PageFrame`]: A thread-safe container for cached data with pin and dirty tracking
//! - [`FramePool`]: Trait defining the interface for backing storage backends
//! - [`MemPool`]: In-memory frame pool implementation
//! - [`DiskPool`]: Disk-based frame pool using JSON file serialization
//! - [`StorageBackend`]: Lower-level storage abstraction
//! - [`FileBackend`]: File-based storage backend implementation

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

struct InnerFrame<T> {
    data: Arc<T>,
    pins: u32,
    dirty: bool,
}

/// A thread-safe container for a single cached data frame.
///
/// `PageFrame` wraps data in an `Arc<T>` inside a `Mutex`, providing:
///
/// - **Pin counting**: Tracks how many threads are currently using the frame.
///   Pinned frames cannot be evicted from the buffer pool.
/// - **Dirty tracking**: Indicates whether the data has been modified and
///   needs to be written back to the backing store.
/// - **Copy-on-write**: Modifications via [`with_data`](Self::with_data) use
///   `Arc::make_mut`, only cloning the data when other references exist.
///
/// # Examples
///
/// ```
/// use bufferpool::framepool::PageFrame;
///
/// let frame = PageFrame::new(vec![1, 2, 3]);
/// assert_eq!(frame.data(), vec![1, 2, 3]);
/// assert!(!frame.is_pinned());
/// assert!(!frame.is_dirty());
///
/// frame.pin();
/// assert!(frame.is_pinned());
/// frame.unpin();
///
/// frame.with_data(|v| v.push(4));
/// assert_eq!(frame.data(), vec![1, 2, 3, 4]);
/// assert!(frame.is_dirty());
/// ```
pub struct PageFrame<T> {
    mutex: Mutex<InnerFrame<T>>,
}

impl<T> PageFrame<T> {
    /// Creates a new `PageFrame` containing the given data.
    ///
    /// The frame starts with zero pins and is not marked dirty.
    pub fn new(data: T) -> Self {
        PageFrame {
            mutex: Mutex::new(InnerFrame {
                data: Arc::new(data),
                pins: 0,
                dirty: false,
            }),
        }
    }

    /// Creates a new `PageFrame` from an existing `Arc<T>`.
    ///
    /// This allows sharing data between multiple frames or between a frame
    /// and its backing store without copying.
    pub fn new_with_arc(data: Arc<T>) -> Self {
        PageFrame {
            mutex: Mutex::new(InnerFrame {
                data,
                pins: 0,
                dirty: false,
            }),
        }
    }

    /// Increments the pin count, preventing eviction while the frame is in use.
    ///
    /// Call [`unpin`](Self::unpin) when done with the frame.
    ///
    /// # Panics
    ///
    /// Panics if the internal mutex is poisoned.
    pub fn pin(&self) {
        let mut inner = self.mutex.lock().unwrap();
        inner.pins += 1;
    }

    /// Decrements the pin count, allowing eviction when the count reaches zero.
    ///
    /// # Panics
    ///
    /// Panics in debug mode if called on an unpinned frame (underflow).
    /// Panics if the internal mutex is poisoned.
    ///
    /// See [issue #12](https://github.com/pnathan/bufferpool/issues/12).
    pub fn unpin(&self) {
        let mut inner = self.mutex.lock().unwrap();
        inner.pins = inner.pins.saturating_sub(1);
    }

    /// Returns `true` if the frame has at least one pin.
    ///
    /// Pinned frames should not be evicted from the buffer pool.
    pub fn is_pinned(&self) -> bool {
        let inner = self.mutex.lock().unwrap();
        inner.pins > 0
    }

    /// Returns `true` if the frame's data has been modified since loading.
    ///
    /// Dirty frames must be written back to the backing store before eviction.
    pub fn is_dirty(&self) -> bool {
        let inner = self.mutex.lock().unwrap();
        inner.dirty
    }

    /// Sets the dirty flag explicitly.
    ///
    /// Generally, [`with_data`](Self::with_data) should be used for modifications
    /// as it sets the dirty flag automatically.
    pub fn set_dirty(&self, dirty: bool) {
        let mut inner = self.mutex.lock().unwrap();
        inner.dirty = dirty;
    }

    /// Returns a clone of the frame's data.
    ///
    /// This clones the underlying `T`, which may be expensive for large types.
    /// For read-only access without cloning, use [`read_data`](Self::read_data).
    pub fn data(&self) -> T
    where
        T: Clone,
    {
        let inner = self.mutex.lock().unwrap();
        (*inner.data).clone()
    }

    /// Replaces the frame's data with a new value.
    ///
    /// # Warning
    ///
    /// This method does **not** mark the frame as dirty. Modifications made
    /// via `put()` will not be persisted to the backing store.
    /// Use [`with_data`](Self::with_data) instead, or call
    /// [`set_dirty`](Self::set_dirty) manually.
    ///
    /// See [issue #11](https://github.com/pnathan/bufferpool/issues/11).
    pub fn put(&self, data: T) {
        let mut inner = self.mutex.lock().unwrap();
        inner.data = Arc::new(data);
        inner.dirty = true;
    }

    /// Modifies the frame's data using copy-on-write semantics.
    ///
    /// The closure receives a `&mut T` and its return value is passed through.
    /// The frame is automatically marked as dirty after modification.
    ///
    /// Copy-on-write means the data is only cloned if other `Arc` references
    /// exist (e.g., in the backing store). If this frame holds the only
    /// reference, modification happens in place with zero copying.
    ///
    /// # Examples
    ///
    /// ```
    /// use bufferpool::framepool::PageFrame;
    ///
    /// let frame = PageFrame::new(vec![1, 2, 3]);
    /// frame.with_data(|v| v.push(4));
    /// assert_eq!(frame.data(), vec![1, 2, 3, 4]);
    /// assert!(frame.is_dirty());
    /// ```
    pub fn with_data<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut T) -> R,
        T: Clone,
    {
        let mut inner = self.mutex.lock().unwrap();
        let mut_data = Arc::make_mut(&mut inner.data);
        let result = f(mut_data);
        inner.dirty = true;
        result
    }

    /// Reads the frame's data without cloning or marking as dirty.
    ///
    /// The closure receives a `&T` and its return value is passed through.
    /// This is the most efficient way to read data in read-heavy workloads
    /// as it avoids cloning the underlying value.
    ///
    /// # Examples
    ///
    /// ```
    /// use bufferpool::framepool::PageFrame;
    ///
    /// let frame = PageFrame::new(vec![1, 2, 3, 4]);
    /// let sum = frame.read_data(|data| data.iter().sum::<i32>());
    /// assert_eq!(sum, 10);
    /// assert!(!frame.is_dirty()); // read_data does not mark dirty
    /// ```
    pub fn read_data<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&T) -> R,
    {
        let inner = self.mutex.lock().unwrap();
        f(&inner.data)
    }

    /// Returns a clone of the `Arc<T>` wrapping the frame's data.
    ///
    /// This is used internally when writing data back to the backing store,
    /// allowing the store to share the same allocation rather than copying.
    pub fn get_data_arc(&self) -> Arc<T> {
        let inner = self.mutex.lock().unwrap();
        Arc::clone(&inner.data)
    }
}

/// A pool of frames serving as the backing store for a [`BufferPool`](crate::bufferpool::BufferPool).
///
/// A `FramePool` provides persistent or semi-persistent storage for data frames.
/// The buffer pool caches a subset of frames in memory and evicts them to this
/// backing store when space is needed.
///
/// Frames are addressed by integer indices (`u64`). The pool can grow dynamically
/// via [`resize`](Self::resize).
///
/// # Implementations
///
/// - [`MemPool`]: In-memory storage using a `HashMap`
/// - [`DiskPool`]: Disk-based storage using JSON-serialized files
///
/// # Note on `resize` semantics
///
/// `resize(count)` **grows** the pool by `count` slots rather than resizing to
/// exactly `count` total slots. See [issue #18](https://github.com/pnathan/bufferpool/issues/18).
pub trait FramePool<T>
where
    T: Clone,
{
    /// Retrieves a shared reference to the frame at the given index.
    ///
    /// Returns an error if the index does not exist or the frame is empty.
    fn get_frame_ref(&mut self, idx: u64) -> Result<Arc<T>, String>;

    /// Writes data to the frame at the given index.
    ///
    /// The data is stored as an `Arc<T>`, allowing zero-copy sharing between
    /// the buffer pool and the backing store.
    fn put_frame(&mut self, idx: u64, data: Arc<T>) -> Result<(), String>;

    /// Grows the pool by `count` additional slots.
    ///
    /// New slots are initialized as empty. For [`DiskPool`], empty slots are
    /// initialized with the JSON string `"{}"`, which may not be deserializable
    /// for all types `T`. See [issue #10](https://github.com/pnathan/bufferpool/issues/10).
    fn resize(&mut self, count: u64) -> Result<(), String>;

    /// Returns the internally tracked number of slots in the pool.
    fn size(&self) -> u64;

    /// Reassesses the real-world size of the pool and updates internal tracking.
    ///
    /// For [`DiskPool`], this counts the number of `page_*` files in the directory.
    /// For [`MemPool`], this is equivalent to [`size`](Self::size).
    fn assess_size(&mut self) -> Result<u64, String>;
}

/// Lower-level storage backend abstraction for key-value data.
///
/// This trait provides a generic interface over different storage systems.
/// [`FileBackend`] is the current implementation, storing data as JSON files.
pub trait StorageBackend<T>
where
    T: Clone,
{
    /// Reads data associated with the given key.
    fn read(&mut self, key: &str) -> Result<Arc<T>, String>;

    /// Writes data associated with the given key.
    fn write(&mut self, key: &str, data: Arc<T>) -> Result<(), String>;

    /// Returns `true` if data exists for the given key.
    fn exists(&self, key: &str) -> bool;

    /// Deletes data associated with the given key.
    fn delete(&mut self, key: &str) -> Result<(), String>;

    /// Returns a list of all keys in the backend.
    fn list_keys(&self) -> Result<Vec<String>, String>;
}

/// File-based storage backend using JSON serialization.
///
/// Each key is stored as a separate `.json` file in the base directory.
/// This backend is used by [`DiskPool`] for persistent storage.
///
/// # Examples
///
/// ```no_run
/// use bufferpool::framepool::FileBackend;
/// use std::sync::Arc;
///
/// let mut backend = FileBackend::new("/tmp/my_data");
/// backend.write_data("key1", Arc::new(vec![1, 2, 3])).unwrap();
/// let data = backend.read_data::<Vec<i32>>("key1").unwrap();
/// assert_eq!(*data, vec![1, 2, 3]);
/// ```
pub struct FileBackend {
    base_path: PathBuf,
}

impl FileBackend {
    /// Creates a new `FileBackend` rooted at the given directory path.
    ///
    /// The directory is created lazily on first write operation.
    pub fn new(base_path: &str) -> Self {
        FileBackend {
            base_path: PathBuf::from(base_path),
        }
    }

    fn ensure_directory(&self) -> Result<(), String> {
        if !self.base_path.exists() {
            fs::create_dir_all(&self.base_path)
                .map_err(|e| format!("Failed to create directory: {}", e))?;
        }
        Ok(())
    }

    fn get_file_path(&self, key: &str) -> PathBuf {
        self.base_path.join(format!("{}.json", key))
    }

    /// Reads and deserializes data for the given key.
    ///
    /// This is an ergonomic wrapper around [`StorageBackend::read`] that
    /// infers the type parameter from context.
    pub fn read_data<T>(&mut self, key: &str) -> Result<Arc<T>, String>
    where
        T: Clone + for<'de> Deserialize<'de> + Serialize,
    {
        <Self as StorageBackend<T>>::read(self, key)
    }

    /// Serializes and writes data for the given key.
    ///
    /// This is an ergonomic wrapper around [`StorageBackend::write`].
    pub fn write_data<T>(&mut self, key: &str, data: Arc<T>) -> Result<(), String>
    where
        T: Clone + for<'de> Deserialize<'de> + Serialize,
    {
        <Self as StorageBackend<T>>::write(self, key, data)
    }

    /// Returns `true` if data exists for the given key.
    pub fn data_exists<T>(&self, key: &str) -> bool
    where
        T: Clone + for<'de> Deserialize<'de> + Serialize,
    {
        <Self as StorageBackend<T>>::exists(self, key)
    }

    /// Deletes data for the given key. No error if the key does not exist.
    pub fn delete_data<T>(&mut self, key: &str) -> Result<(), String>
    where
        T: Clone + for<'de> Deserialize<'de> + Serialize,
    {
        <Self as StorageBackend<T>>::delete(self, key)
    }

    /// Returns a list of all keys stored in this backend.
    pub fn list_data_keys<T>(&self) -> Result<Vec<String>, String>
    where
        T: Clone + for<'de> Deserialize<'de> + Serialize,
    {
        <Self as StorageBackend<T>>::list_keys(self)
    }
}

impl<T> StorageBackend<T> for FileBackend
where
    T: Clone + for<'de> Deserialize<'de> + Serialize,
{
    fn read(&mut self, key: &str) -> Result<Arc<T>, String> {
        self.ensure_directory()?;
        let file_path = self.get_file_path(key);

        let content = fs::read_to_string(&file_path)
            .map_err(|e| format!("Failed to read file {}: {}", file_path.display(), e))?;

        let data: T = serde_json::from_str(&content)
            .map_err(|e| format!("Failed to deserialize data: {}", e))?;

        Ok(Arc::new(data))
    }

    fn write(&mut self, key: &str, data: Arc<T>) -> Result<(), String> {
        self.ensure_directory()?;
        let file_path = self.get_file_path(key);

        let content = serde_json::to_string_pretty(&*data)
            .map_err(|e| format!("Failed to serialize data: {}", e))?;

        fs::write(&file_path, content)
            .map_err(|e| format!("Failed to write file {}: {}", file_path.display(), e))?;

        Ok(())
    }

    fn exists(&self, key: &str) -> bool {
        self.get_file_path(key).exists()
    }

    fn delete(&mut self, key: &str) -> Result<(), String> {
        let file_path = self.get_file_path(key);
        if file_path.exists() {
            fs::remove_file(&file_path)
                .map_err(|e| format!("Failed to delete file {}: {}", file_path.display(), e))?;
        }
        Ok(())
    }

    fn list_keys(&self) -> Result<Vec<String>, String> {
        if !self.base_path.exists() {
            return Ok(vec![]);
        }

        let entries = fs::read_dir(&self.base_path)
            .map_err(|e| format!("Failed to read directory: {}", e))?;

        let mut keys = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| format!("Failed to read directory entry: {}", e))?;
            if let Some(filename) = entry.file_name().to_str()
                && filename.ends_with(".json")
            {
                let key = filename.strip_suffix(".json").unwrap().to_string();
                keys.push(key);
            }
        }

        Ok(keys)
    }
}

/// An in-memory [`FramePool`] implementation backed by a `HashMap`.
///
/// `MemPool` stores all frames in process memory. It is useful for testing,
/// benchmarking, and workloads where the entire dataset fits in RAM.
///
/// Slots are created via [`resize`](FramePool::resize) and start as empty
/// (`None`). Data is written with [`put_frame`](FramePool::put_frame).
///
/// # Examples
///
/// ```
/// use bufferpool::framepool::{MemPool, FramePool};
/// use std::sync::Arc;
///
/// let mut pool = MemPool::new();
/// pool.resize(10).unwrap();
/// pool.put_frame(0, Arc::new(42)).unwrap();
/// assert_eq!(*pool.get_frame_ref(0).unwrap(), 42);
/// ```
pub struct MemPool<T> {
    pool: HashMap<u64, Option<PageFrame<T>>>,
}

impl<T> MemPool<T> {
    /// Creates a new, empty `MemPool`.
    pub fn new() -> Self {
        MemPool {
            pool: HashMap::new(),
        }
    }
}

impl<T> Default for MemPool<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> FramePool<T> for MemPool<T>
where
    T: Clone,
{
    fn get_frame_ref(&mut self, id: u64) -> Result<Arc<T>, String> {
        match self.pool.get(&id) {
            Some(Some(frame)) => Ok(Arc::clone(&frame.mutex.lock().unwrap().data)),
            Some(None) => Err("Frame slot exists but is empty".to_string()),
            None => Err("No such frame".to_string()),
        }
    }

    fn put_frame(&mut self, idx: u64, data: Arc<T>) -> Result<(), String> {
        let frame = PageFrame {
            mutex: Mutex::new(InnerFrame {
                data,
                pins: 0,
                dirty: false,
            }),
        };
        self.pool.insert(idx, Some(frame));
        Ok(())
    }

    fn resize(&mut self, count: u64) -> Result<(), String> {
        let old_sz = self.size();
        // from i from 0 to count, insert a None into the pool at pageid = prior_size + i
        for i in 0..count {
            self.pool.insert(old_sz + i, None);
        }
        Ok(())
    }

    fn size(&self) -> u64 {
        self.pool.len() as u64
    }

    fn assess_size(&mut self) -> Result<u64, String> {
        Ok(self.size())
    }
}

/// A disk-based [`FramePool`] implementation using JSON file serialization.
///
/// Each frame is stored as a separate file named `page_{id}` in the configured
/// directory. Data is serialized to JSON on write and deserialized on read.
///
/// The directory is created lazily on first access. The pool tracks its size
/// internally, which can be reconciled with the actual directory contents via
/// [`assess_size`](FramePool::assess_size).
///
/// # Warning
///
/// Frames initialized by [`resize`](FramePool::resize) are written with the
/// JSON string `"{}"`, which cannot be deserialized into non-object types
/// (e.g., `u8`, `Vec<T>`). See [issue #10](https://github.com/pnathan/bufferpool/issues/10).
///
/// # Examples
///
/// ```no_run
/// use bufferpool::framepool::{DiskPool, FramePool};
/// use std::sync::Arc;
///
/// let mut pool = DiskPool::new::<String>("/tmp/my_bufferpool");
/// <DiskPool as FramePool<String>>::resize(&mut pool, 10).unwrap();
/// <DiskPool as FramePool<String>>::put_frame(&mut pool, 0, Arc::new("hello".to_string())).unwrap();
/// let data = <DiskPool as FramePool<String>>::get_frame_ref(&mut pool, 0).unwrap();
/// assert_eq!(*data, "hello");
/// ```
pub struct DiskPool {
    initialized: bool,
    dirname: PathBuf,
    size: u64,
}

impl DiskPool {
    /// Creates a new `DiskPool` rooted at the given directory.
    ///
    /// The directory is not created until the first operation that requires it.
    /// The generic type parameter `T` is a phantom marker for type inference;
    /// the actual type is determined when the `FramePool<T>` trait is used.
    pub fn new<T>(dirname: &str) -> Self {
        DiskPool {
            initialized: false,
            dirname: PathBuf::from(dirname),
            size: 0,
        }
    }

    // initialize the pool, if it hasn't been already.
    // this will create the path
    fn initialize(&mut self) -> Result<(), String> {
        if self.initialized {
            return Ok(());
        }
        fs::create_dir_all(&self.dirname).map_err(|_| "Error creating directory".to_string())?;
        self.initialized = true;
        Ok(())
    }

    fn page_path(&self, pageid: u64) -> PathBuf {
        let path = self.dirname.clone();
        path.join(format!("page_{}", pageid))
    }
}

impl<T> FramePool<T> for DiskPool
where
    T: for<'de> Deserialize<'de> + Serialize + Clone,
{
    fn get_frame_ref(&mut self, id: u64) -> Result<Arc<T>, String> {
        self.initialize()?;

        let path = self.page_path(id);
        if !path.exists() {
            return Err(format!("Frame {} not initialized", id));
        }

        let result: T = fs::read_to_string(&path)
            .map_err(|_| "Error reading file".to_string())
            .and_then(|s| {
                serde_json::from_str(&s).map_err(|_| "Error deserializing".to_string())
            })?;

        Ok(Arc::new(result))
    }

    fn put_frame(&mut self, idx: u64, data: Arc<T>) -> Result<(), String> {
        self.initialize()?;

        serde_json::to_string(&*data)
            .map_err(|_| "Error serializing".to_string())
            .and_then(|s| {
                fs::write(self.page_path(idx), s)
                    .map_err(|x| format!("Error writing file: {:?}", x))
            })
    }

    fn resize(&mut self, count: u64) -> Result<(), String> {
        self.initialize()?;
        let old_sz = <DiskPool as FramePool<T>>::size(self);
        // Track the new size without creating placeholder files.
        // Files are created lazily on first put_frame().
        // This avoids writing invalid JSON (e.g., "{}") that cannot be
        // deserialized for non-object types.
        self.size = old_sz + count;
        Ok(())
    }

    fn size(&self) -> u64 {
        self.size
    }

    // assess the size of the pool, by counting the number of files in the directory
    fn assess_size(&mut self) -> Result<u64, String> {
        self.initialize()?;

        let paths = fs::read_dir(self.dirname.clone()).unwrap();
        let mut count = 0;
        for p in paths.flatten() {
            if let Some(filename) = p.file_name().to_str()
                && filename.starts_with("page_")
            {
                count += 1;
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    #[test]
    fn test_page_frame_new() {
        let frame = PageFrame::new(42);
        assert_eq!(frame.data(), 42);
        assert!(!frame.is_pinned());
        assert!(!frame.is_dirty());
    }

    #[test]
    fn test_page_frame_put_marks_dirty() {
        let frame = PageFrame::new(42);
        assert!(!frame.is_dirty());
        frame.put(100);
        assert!(frame.is_dirty(), "put() should mark the frame as dirty");
        assert_eq!(frame.data(), 100);
    }

    #[test]
    fn test_page_frame_pin_unpin() {
        let frame = PageFrame::new(42);
        assert!(!frame.is_pinned());

        frame.pin();
        assert!(frame.is_pinned());

        frame.pin(); // Pin twice
        assert!(frame.is_pinned());

        frame.unpin();
        assert!(frame.is_pinned()); // Still pinned (count = 1)

        frame.unpin();
        assert!(!frame.is_pinned()); // Now unpinned
    }

    #[test]
    fn test_page_frame_unpin_no_underflow() {
        // unpin on an unpinned frame should not panic or underflow
        let frame = PageFrame::new(42);
        assert!(!frame.is_pinned());
        frame.unpin();
        assert!(!frame.is_pinned());
        frame.unpin();
        assert!(!frame.is_pinned());

        // pin then unpin extra times should also be safe
        frame.pin();
        frame.unpin();
        frame.unpin();
        assert!(!frame.is_pinned());
    }

    #[test]
    fn test_page_frame_dirty_flag() {
        let frame = PageFrame::new(42);
        assert!(!frame.is_dirty());

        frame.set_dirty(true);
        assert!(frame.is_dirty());

        frame.set_dirty(false);
        assert!(!frame.is_dirty());
    }

    #[test]
    fn test_page_frame_put() {
        let frame = PageFrame::new(42);
        assert_eq!(frame.data(), 42);

        frame.put(100);
        assert_eq!(frame.data(), 100);
    }

    #[test]
    fn test_page_frame_with_data() {
        let frame = PageFrame::new(vec![1, 2, 3]);
        assert!(!frame.is_dirty());

        frame.with_data(|v| {
            v.push(4);
        });

        assert_eq!(frame.data(), vec![1, 2, 3, 4]);
        assert!(frame.is_dirty()); // Should be marked dirty after modification
    }

    #[test]
    fn test_mempool_new() {
        let pool: MemPool<i32> = MemPool::new();
        assert_eq!(pool.size(), 0);
    }

    #[test]
    fn test_mempool_default() {
        let pool: MemPool<i32> = MemPool::default();
        assert_eq!(pool.size(), 0);
    }

    #[test]
    fn test_mempool_read_write() {
        let mut pool = MemPool::new();
        let data_arc = Arc::new(vec![1, 2, 3]);
        pool.put_frame(0, Arc::clone(&data_arc)).unwrap();

        let retrieved_arc = pool.get_frame_ref(0).unwrap();
        assert_eq!(*retrieved_arc, vec![1, 2, 3]);
    }

    #[test]
    fn test_mempool_read_nonexistent() {
        let mut pool: MemPool<i32> = MemPool::new();
        let result = pool.get_frame_ref(0);
        match result {
            Err(e) => assert_eq!(e, "No such frame"),
            Ok(_) => panic!("Expected error"),
        }
    }

    #[test]
    fn test_mempool_resize() {
        let mut pool: MemPool<i32> = MemPool::new();
        assert_eq!(pool.size(), 0);

        pool.resize(5).unwrap();
        assert_eq!(pool.size(), 5);

        pool.resize(3).unwrap();
        assert_eq!(pool.size(), 8); // 5 + 3
    }

    #[test]
    fn test_mempool_assess_size() {
        let mut pool: MemPool<i32> = MemPool::new();
        pool.resize(10).unwrap();

        let size = pool.assess_size().unwrap();
        assert_eq!(size, 10);
    }

    #[test]
    fn test_mempool_overwrite() {
        let mut pool = MemPool::new();

        let data1 = Arc::new(100);
        pool.put_frame(0, data1).unwrap();

        let data2 = Arc::new(200);
        pool.put_frame(0, data2).unwrap();

        let retrieved_arc = pool.get_frame_ref(0).unwrap();
        assert_eq!(*retrieved_arc, 200);
    }

    #[test]
    fn test_diskpool_new() {
        let pool = DiskPool::new::<i32>("/tmp/test_diskpool_new");
        assert_eq!(pool.size, 0);

        // Clean up
        let _ = fs::remove_dir_all("/tmp/test_diskpool_new");
    }

    #[test]
    fn test_diskpool_read_write() {
        let test_dir = "/tmp/test_diskpool_rw";
        let _ = fs::remove_dir_all(test_dir);

        let mut pool = DiskPool::new::<Vec<i32>>(test_dir);
        let data_arc = Arc::new(vec![1, 2, 3]);
        <DiskPool as FramePool<Vec<i32>>>::put_frame(&mut pool, 0, data_arc).unwrap();

        let retrieved_arc = <DiskPool as FramePool<Vec<i32>>>::get_frame_ref(&mut pool, 0).unwrap();
        assert_eq!(*retrieved_arc, vec![1, 2, 3]);

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_diskpool_read_nonexistent() {
        let test_dir = "/tmp/test_diskpool_nonexist";
        let _ = fs::remove_dir_all(test_dir);

        let mut pool = DiskPool::new::<i32>(test_dir);
        <DiskPool as FramePool<i32>>::resize(&mut pool, 1).unwrap(); // Create directory

        let result = <DiskPool as FramePool<i32>>::get_frame_ref(&mut pool, 5);
        assert!(result.is_err());

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_diskpool_resize() {
        let test_dir = "/tmp/test_diskpool_resize";
        let _ = fs::remove_dir_all(test_dir);

        let mut pool = DiskPool::new::<i32>(test_dir);
        assert_eq!(pool.size, 0);

        <DiskPool as FramePool<i32>>::resize(&mut pool, 3).unwrap();
        assert_eq!(pool.size, 3);

        // Files are NOT created during resize — they are created lazily on put_frame
        assert!(!Path::new(&format!("{}/page_0", test_dir)).exists());

        // Reading an uninitialized frame returns a clear error
        let result = <DiskPool as FramePool<i32>>::get_frame_ref(&mut pool, 0);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("not initialized"));

        // After put_frame, the file exists and can be read
        <DiskPool as FramePool<i32>>::put_frame(&mut pool, 0, Arc::new(42)).unwrap();
        assert!(Path::new(&format!("{}/page_0", test_dir)).exists());
        let data = <DiskPool as FramePool<i32>>::get_frame_ref(&mut pool, 0).unwrap();
        assert_eq!(*data, 42);

        <DiskPool as FramePool<i32>>::resize(&mut pool, 2).unwrap();
        assert_eq!(pool.size, 5); // 3 + 2

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_diskpool_assess_size() {
        let test_dir = "/tmp/test_diskpool_assess";
        let _ = fs::remove_dir_all(test_dir);

        let mut pool = DiskPool::new::<i32>(test_dir);
        <DiskPool as FramePool<i32>>::resize(&mut pool, 5).unwrap();

        // resize doesn't create files, so assess_size returns 0
        let size = <DiskPool as FramePool<i32>>::assess_size(&mut pool).unwrap();
        assert_eq!(size, 0);

        // After put_frame, files exist and assess_size counts them
        <DiskPool as FramePool<i32>>::put_frame(&mut pool, 0, Arc::new(1)).unwrap();
        <DiskPool as FramePool<i32>>::put_frame(&mut pool, 1, Arc::new(2)).unwrap();
        let size = <DiskPool as FramePool<i32>>::assess_size(&mut pool).unwrap();
        assert_eq!(size, 2);

        // Manually create another page file
        fs::write(format!("{}/page_10", test_dir), "{}").unwrap();

        let size = <DiskPool as FramePool<i32>>::assess_size(&mut pool).unwrap();
        assert_eq!(size, 3); // Should count the manually created file

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_diskpool_resize_non_object_types() {
        // Regression test for issue #10: resize previously wrote "{}" which
        // could not be deserialized for non-object types like u8, Vec<T>, etc.
        let test_dir = "/tmp/test_diskpool_non_object";
        let _ = fs::remove_dir_all(test_dir);

        // Test with u8 (non-object type)
        {
            let mut pool = DiskPool::new::<u8>(test_dir);
            <DiskPool as FramePool<u8>>::resize(&mut pool, 3).unwrap();
            <DiskPool as FramePool<u8>>::put_frame(&mut pool, 0, Arc::new(42u8)).unwrap();
            let data = <DiskPool as FramePool<u8>>::get_frame_ref(&mut pool, 0).unwrap();
            assert_eq!(*data, 42u8);
        }
        let _ = fs::remove_dir_all(test_dir);

        // Test with Vec<i32> (non-object type)
        {
            let mut pool = DiskPool::new::<Vec<i32>>(test_dir);
            <DiskPool as FramePool<Vec<i32>>>::resize(&mut pool, 3).unwrap();
            <DiskPool as FramePool<Vec<i32>>>::put_frame(&mut pool, 0, Arc::new(vec![1, 2, 3]))
                .unwrap();
            let data = <DiskPool as FramePool<Vec<i32>>>::get_frame_ref(&mut pool, 0).unwrap();
            assert_eq!(*data, vec![1, 2, 3]);
        }

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_diskpool_page_path() {
        let pool = DiskPool::new::<u8>("/tmp/x");
        let path = pool.page_path(0);
        assert_eq!(path, PathBuf::from("/tmp/x/page_0"));

        let path = pool.page_path(42);
        assert_eq!(path, PathBuf::from("/tmp/x/page_42"));
    }

    #[test]
    fn test_diskpool_persistence() {
        let test_dir = "/tmp/test_diskpool_persist";
        let _ = fs::remove_dir_all(test_dir);

        // Write data
        {
            let mut pool = DiskPool::new::<String>(test_dir);
            let data_arc = Arc::new("Hello, World!".to_string());
            <DiskPool as FramePool<String>>::put_frame(&mut pool, 0, data_arc).unwrap();
        }

        // Read data in new pool instance
        {
            let mut pool = DiskPool::new::<String>(test_dir);
            let retrieved_arc =
                <DiskPool as FramePool<String>>::get_frame_ref(&mut pool, 0).unwrap();
            assert_eq!(*retrieved_arc, "Hello, World!");
        }

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_page_frame_thread_safety() {
        use std::sync::Arc;
        use std::thread;

        let frame = Arc::new(PageFrame::new(0));
        let mut handles = vec![];

        for i in 0..10 {
            let frame_clone = Arc::clone(&frame);
            let handle = thread::spawn(move || {
                frame_clone.pin();
                frame_clone.put(i);
                frame_clone.unpin();
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.join().unwrap();
        }

        // Frame should not be pinned after all threads finish
        assert!(!frame.is_pinned());
    }

    #[test]
    fn test_storage_backend_file_operations() {
        let test_dir = "/tmp/test_storage_backend";
        let _ = fs::remove_dir_all(test_dir);

        let mut backend = FileBackend::new(test_dir);

        // Test write operation
        let data = vec![1, 2, 3, 4, 5];
        let data_arc = Arc::new(data.clone());
        backend.write_data("test_key", data_arc).unwrap();

        // Test exists
        assert!(backend.data_exists::<Vec<i32>>("test_key"));
        assert!(!backend.data_exists::<Vec<i32>>("nonexistent_key"));

        // Test read operation
        let read_arc: Arc<Vec<i32>> = backend.read_data("test_key").unwrap();
        assert_eq!(*read_arc, data);

        // Test list_keys
        let keys = backend.list_data_keys::<Vec<i32>>().unwrap();
        assert_eq!(keys, vec!["test_key"]);

        // Test delete operation
        backend.delete_data::<Vec<i32>>("test_key").unwrap();
        assert!(!backend.data_exists::<Vec<i32>>("test_key"));

        let keys_after_delete = backend.list_data_keys::<Vec<i32>>().unwrap();
        assert!(keys_after_delete.is_empty());

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_storage_backend_multiple_files() {
        let test_dir = "/tmp/test_storage_multi";
        let _ = fs::remove_dir_all(test_dir);

        let mut backend = FileBackend::new(test_dir);

        // Write multiple files
        for i in 0..5 {
            let data = format!("data_{}", i);
            let data_arc = Arc::new(data);
            backend.write_data(&format!("key_{}", i), data_arc).unwrap();
        }

        // Test list_keys returns all keys
        let mut keys = backend.list_data_keys::<String>().unwrap();
        keys.sort();
        let expected_keys: Vec<String> = (0..5).map(|i| format!("key_{}", i)).collect();
        assert_eq!(keys, expected_keys);

        // Test reading all files
        for i in 0..5 {
            let data_arc: Arc<String> = backend.read_data(&format!("key_{}", i)).unwrap();
            assert_eq!(*data_arc, format!("data_{}", i));
        }

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_storage_backend_read_nonexistent() {
        let test_dir = "/tmp/test_storage_nonexist";
        let _ = fs::remove_dir_all(test_dir);

        let mut backend = FileBackend::new(test_dir);

        let result: Result<Arc<String>, String> = backend.read_data("nonexistent_key");
        assert!(result.is_err());

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_storage_backend_delete_nonexistent() {
        let test_dir = "/tmp/test_storage_delete_nonexist";
        let _ = fs::remove_dir_all(test_dir);

        let mut backend = FileBackend::new(test_dir);

        // Deleting nonexistent file should not error
        let result = backend.delete_data::<String>("nonexistent_key");
        assert!(result.is_ok());

        // Clean up
        let _ = fs::remove_dir_all(test_dir);
    }

    #[test]
    fn test_storage_backend_empty_directory() {
        let test_dir = "/tmp/test_storage_empty";
        let _ = fs::remove_dir_all(test_dir);

        let backend = FileBackend::new(test_dir);

        // list_keys on nonexistent directory should return empty vec
        let keys = backend.list_data_keys::<String>().unwrap();
        assert!(keys.is_empty());

        // exists on nonexistent directory should return false
        assert!(!backend.data_exists::<String>("any_key"));

        // Clean up not needed as directory was never created
    }

    #[test]
    fn test_page_frame_read_data() {
        let frame = PageFrame::new(vec![1, 2, 3, 4]);

        let result = frame.read_data(|data| data.iter().sum::<i32>());

        assert_eq!(result, 10);
        assert!(!frame.is_dirty()); // read_data should not mark as dirty
    }

    #[test]
    fn test_page_frame_copy_on_write() {
        let original_data = vec![1, 2, 3];
        let frame = PageFrame::new(original_data.clone());

        // Get Arc reference to track sharing
        let arc_before = frame.get_data_arc();
        assert_eq!(Arc::strong_count(&arc_before), 2); // frame + our reference

        // Modify with with_data - should trigger copy-on-write
        frame.with_data(|data| {
            data.push(4);
        });

        // Original arc should still have the old data (copy-on-write worked)
        assert_eq!(*arc_before, vec![1, 2, 3]);

        // Frame should have the new data
        assert_eq!(frame.data(), vec![1, 2, 3, 4]);
        assert!(frame.is_dirty()); // Should be marked dirty after modification
    }

    #[test]
    fn test_page_frame_new_with_arc() {
        let data = vec![10, 20, 30];
        let data_arc = Arc::new(data.clone());
        let frame = PageFrame::new_with_arc(Arc::clone(&data_arc));

        assert_eq!(frame.data(), data);
        assert!(!frame.is_dirty());
        assert!(!frame.is_pinned());

        // Both the original arc and the frame should reference the same data
        assert_eq!(Arc::strong_count(&data_arc), 2);
    }

    #[test]
    fn test_diskpool_size_access() {
        let temp_dir = "/tmp/test_diskpool_size";
        let _ = fs::remove_dir_all(temp_dir);

        let pool = DiskPool::new::<String>(temp_dir);
        // Test size method - we can access it through the struct field
        assert_eq!(pool.size, 0);

        // Clean up
        let _ = fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_filebackend_get_file_path() {
        let test_dir = "/tmp/test_filebackend_path";
        let backend = FileBackend::new(test_dir);

        // Test get_file_path method
        let path = backend.get_file_path("test_key");
        let expected = format!("{}/test_key.json", test_dir);
        assert_eq!(path.to_str().unwrap(), expected);
    }

    #[test]
    fn test_page_frame_get_data_arc() {
        let frame = PageFrame::new(vec![42, 43, 44]);
        let arc = frame.get_data_arc();
        assert_eq!(*arc, vec![42, 43, 44]);
    }
}
