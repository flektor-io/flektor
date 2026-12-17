#![cfg_attr(target_arch = "wasm32", no_std)]
#![cfg_attr(
    target_arch = "wasm32",
    expect(
        unsafe_code,
        reason = "The reference guest uses an explicitly bounded bump allocator for its WASM ABI."
    )
)]

extern crate alloc;

#[cfg(all(target_arch = "wasm32", not(feature = "benchmark-guest")))]
mod guest {
    wit_bindgen::generate!({
        path: "wit",
        world: "extension",
    });

    use alloc::format;
    use alloc::string::String;
    use core::alloc::{GlobalAlloc, Layout};
    use core::ptr::null_mut;
    use core::sync::atomic::{AtomicUsize, Ordering};

    #[panic_handler]
    fn panic(_info: &core::panic::PanicInfo<'_>) -> ! {
        loop {
            core::hint::spin_loop();
        }
    }

    const HEAP_SIZE: usize = 16 * 1024 * 1024;

    #[repr(align(16))]
    struct Heap([u8; HEAP_SIZE]);

    static mut HEAP: Heap = Heap([0; HEAP_SIZE]);
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    #[inline(never)]
    fn deep_recursion(depth: u64, maximum_depth: u64) -> u64 {
        if depth == maximum_depth {
            return 0;
        }
        let nested = deep_recursion(depth.wrapping_add(1), maximum_depth);
        core::hint::black_box(nested.wrapping_add(depth))
    }

    struct BumpAllocator;

    unsafe impl GlobalAlloc for BumpAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let align_mask = layout.align().saturating_sub(1);
            let current = NEXT.load(Ordering::Relaxed);
            let aligned = (current + align_mask) & !align_mask;
            let end = aligned.saturating_add(layout.size());
            if end > HEAP_SIZE {
                return null_mut();
            }
            if NEXT
                .compare_exchange(current, end, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                unsafe { core::ptr::addr_of_mut!(HEAP.0).cast::<u8>().add(aligned) }
            } else {
                unsafe { self.alloc(layout) }
            }
        }

        unsafe fn dealloc(&self, _pointer: *mut u8, _layout: Layout) {}
    }

    #[global_allocator]
    static ALLOCATOR: BumpAllocator = BumpAllocator;

    struct ReferenceComponent;

    impl exports::flektor::node::node::Guest for ReferenceComponent {
        fn run(
            input: String,
            context: exports::flektor::node::node::InvocationContext,
        ) -> Result<String, String> {
            let input: serde_json::Value = serde_json::from_str(&input)
                .map_err(|error| format!("reference guest received invalid JSON: {error}"))?;
            if input
                .get("reject")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                return Err("fixture rejection".into());
            }
            if input
                .get("spin")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                loop {
                    core::hint::spin_loop();
                }
            }
            if input
                .get("hostCallLoop")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                loop {
                    if let Ok(value) = flektor::node::capabilities::clock_now() {
                        core::hint::black_box(value);
                    }
                }
            }
            if input
                .get("networkCall")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                flektor::node::capabilities::network_request(
                    "GET",
                    "https://example.test/resource",
                    &[],
                    "",
                )
                .map_err(|_| String::from("fixture network callback failed"))?;
            }
            if input
                .get("grow")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                let pages = input
                    .get("growPages")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(512);
                let pages = usize::try_from(pages).unwrap_or(usize::MAX);
                if core::arch::wasm32::memory_grow::<0>(pages) == usize::MAX {
                    core::arch::wasm32::unreachable();
                }
            }
            if input
                .get("deepRecursion")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                let maximum_depth = input
                    .get("recursionDepth")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(1_000_000);
                core::hint::black_box(deep_recursion(0, maximum_depth));
            }
            if let Some(size) = input.get("returnSize").and_then(serde_json::Value::as_u64) {
                let mut output = String::with_capacity(size as usize);
                for _ in 0..size {
                    output.push('x');
                }
                return Ok(output);
            }
            if let Some(iterations) = input.get("burn").and_then(serde_json::Value::as_u64) {
                let mut accumulator = 0_u64;
                for value in 0..iterations {
                    accumulator = accumulator.wrapping_add(core::hint::black_box(value));
                }
                core::hint::black_box(accumulator);
            }
            serde_json::to_string(&serde_json::json!({
                "outcome": "complete",
                "output": {
                    "guest": "flektor-reference",
                    "operatorKind": context.operator_kind,
                    "input": input,
                },
                "variables_patch": {
                    "set": {},
                    "unset": [],
                },
            }))
            .map_err(|error| format!("reference guest encoded invalid JSON: {error}"))
        }
    }

    export!(ReferenceComponent);
}

#[cfg(all(target_arch = "wasm32", feature = "benchmark-guest"))]
mod benchmark_guest {
    wit_bindgen::generate!({
        path: "wit",
        world: "extension",
    });

    use alloc::string::String;
    use core::alloc::{GlobalAlloc, Layout};
    use core::ptr::null_mut;
    use core::sync::atomic::{AtomicUsize, Ordering};

    const HEAP_SIZE: usize = 1024 * 1024;

    #[repr(align(16))]
    struct Heap([u8; HEAP_SIZE]);

    static mut HEAP: Heap = Heap([0; HEAP_SIZE]);
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    #[panic_handler]
    fn panic(_info: &core::panic::PanicInfo<'_>) -> ! {
        loop {
            core::hint::spin_loop();
        }
    }

    struct BumpAllocator;

    unsafe impl GlobalAlloc for BumpAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let align_mask = layout.align().saturating_sub(1);
            let current = NEXT.load(Ordering::Relaxed);
            let aligned = (current + align_mask) & !align_mask;
            let end = aligned.saturating_add(layout.size());
            if end > HEAP_SIZE {
                return null_mut();
            }
            if NEXT
                .compare_exchange(current, end, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                unsafe { core::ptr::addr_of_mut!(HEAP.0).cast::<u8>().add(aligned) }
            } else {
                unsafe { self.alloc(layout) }
            }
        }

        unsafe fn dealloc(&self, _pointer: *mut u8, _layout: Layout) {}
    }

    #[global_allocator]
    static ALLOCATOR: BumpAllocator = BumpAllocator;

    struct BenchmarkComponent;

    impl exports::flektor::node::node::Guest for BenchmarkComponent {
        fn run(
            input: String,
            _context: exports::flektor::node::node::InvocationContext,
        ) -> Result<String, String> {
            Ok(input)
        }
    }

    export!(BenchmarkComponent);
}
