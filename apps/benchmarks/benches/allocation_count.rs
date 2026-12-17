#[cfg(feature = "alloc-count")]
use std::alloc::{GlobalAlloc, Layout, System};
#[cfg(all(feature = "jemalloc-stats", target_os = "linux"))]
use std::ffi::{CStr, c_void};
#[cfg(all(feature = "jemalloc-stats", target_os = "linux"))]
use std::mem::{MaybeUninit, size_of};
#[cfg(all(feature = "jemalloc-stats", target_os = "linux"))]
use std::ptr;
#[cfg(feature = "alloc-count")]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(all(feature = "jemalloc-stats", target_os = "linux"))]
use tikv_jemalloc_sys::mallctl;

#[cfg(feature = "alloc-count")]
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

#[cfg(feature = "alloc-count")]
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "alloc-count")]
static ALLOCATED_BLOCKS: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "alloc-count")]
static LIVE_BYTES: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "alloc-count")]
static PEAK_LIVE_BYTES: AtomicU64 = AtomicU64::new(0);

/// Counts process-wide allocations without capturing backtraces.
///
/// Every counter uses relaxed atomics: the totals are read only between sequential executions, so
/// they need no ordering with the allocations they count, and one atomic add per allocation keeps
/// the overhead small enough to leave the measured timings usable.
#[cfg(feature = "alloc-count")]
struct CountingAllocator;

#[cfg(feature = "alloc-count")]
impl CountingAllocator {
    fn record_allocation(size: usize) {
        let size = size as u64;
        ALLOCATED_BYTES.fetch_add(size, Ordering::Relaxed);
        ALLOCATED_BLOCKS.fetch_add(1, Ordering::Relaxed);
        let live = LIVE_BYTES.fetch_add(size, Ordering::Relaxed) + size;
        PEAK_LIVE_BYTES.fetch_max(live, Ordering::Relaxed);
    }

    fn record_release(size: usize) {
        LIVE_BYTES.fetch_sub(size as u64, Ordering::Relaxed);
    }
}

// SAFETY: every method forwards to `System` with the caller's pointer and layout unchanged, so the
// `GlobalAlloc` contract is the system allocator's; the counters never touch the returned memory.
#[cfg(feature = "alloc-count")]
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds `GlobalAlloc::alloc` preconditions for `layout`.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            Self::record_allocation(layout.size());
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds `GlobalAlloc::alloc_zeroed` preconditions for `layout`.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            Self::record_allocation(layout.size());
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the caller passes a block this allocator returned, with its original layout.
        unsafe { System.dealloc(pointer, layout) };
        Self::record_release(layout.size());
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller upholds `GlobalAlloc::realloc` preconditions for the block.
        let resized = unsafe { System.realloc(pointer, layout, new_size) };
        if !resized.is_null() {
            Self::record_release(layout.size());
            Self::record_allocation(new_size);
        }
        resized
    }
}

/// Process-wide allocation totals at one point in time.
#[cfg(feature = "alloc-count")]
#[derive(Clone, Copy, Debug)]
pub(crate) struct AllocationCounts {
    pub(crate) bytes: u64,
    pub(crate) blocks: u64,
}

#[cfg(feature = "alloc-count")]
impl AllocationCounts {
    pub(crate) fn now() -> Self {
        Self {
            bytes: ALLOCATED_BYTES.load(Ordering::Relaxed),
            blocks: ALLOCATED_BLOCKS.load(Ordering::Relaxed),
        }
    }

    /// Restarts the live-byte peak from the bytes live now.
    pub(crate) fn reset_peak() {
        PEAK_LIVE_BYTES.store(LIVE_BYTES.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    pub(crate) fn peak_live_bytes() -> u64 {
        PEAK_LIVE_BYTES.load(Ordering::Relaxed)
    }

    pub(crate) fn since(self, start: Self) -> Self {
        Self {
            bytes: self.bytes.saturating_sub(start.bytes),
            blocks: self.blocks.saturating_sub(start.blocks),
        }
    }
}

#[cfg(all(feature = "jemalloc-stats", target_os = "linux"))]
pub(crate) fn jemalloc_memory_stats() -> Option<(usize, usize, usize, usize, usize)> {
    fn read_stat(name: &CStr) -> Option<usize> {
        let mut value = MaybeUninit::<usize>::uninit();
        let mut length = size_of::<usize>();
        // SAFETY: the static C string is NUL-terminated; output pointers refer to storage of the
        // exact requested size, and this read supplies no input pointer.
        let status = unsafe {
            mallctl(
                name.as_ptr(),
                value.as_mut_ptr().cast::<c_void>(),
                &mut length,
                ptr::null_mut(),
                0,
            )
        };
        if status != 0 || length != size_of::<usize>() {
            return None;
        }
        // SAFETY: mallctl succeeded and reported writing one complete usize above.
        Some(unsafe { value.assume_init() })
    }

    let mut epoch = 1_u64;
    // SAFETY: the epoch input is a valid u64 buffer, its size is correct, and null output pointers
    // are valid when updating jemalloc's statistics epoch.
    let epoch_status = unsafe {
        mallctl(
            c"epoch".as_ptr(),
            ptr::null_mut(),
            ptr::null_mut(),
            (&mut epoch as *mut u64).cast::<c_void>(),
            size_of::<u64>(),
        )
    };
    if epoch_status != 0 {
        return None;
    }

    Some((
        read_stat(c"stats.allocated")?,
        read_stat(c"stats.active")?,
        read_stat(c"stats.resident")?,
        read_stat(c"stats.mapped")?,
        read_stat(c"stats.retained")?,
    ))
}

#[cfg(all(test, feature = "alloc-count"))]
mod tests {
    use super::AllocationCounts;
    use std::hint::black_box;

    #[test]
    fn counts_bytes_blocks_and_peak_of_an_allocation() {
        // Arrange
        let start = AllocationCounts::now();

        // Act
        let buffer = black_box(vec![0_u8; 64 * 1024]);
        let allocated = AllocationCounts::now().since(start);
        let peak = AllocationCounts::peak_live_bytes();
        drop(buffer);

        // Assert
        assert!(allocated.bytes >= 64 * 1024);
        assert!(allocated.blocks >= 1);
        assert!(peak >= 64 * 1024);
    }
}
