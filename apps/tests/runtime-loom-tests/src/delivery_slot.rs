//! Loom model of the delivery slot: suspension counter, single permit, and the shared reacquisition.
//!
//! The runtime slot owns an admission permit and a tokio `Notify`, neither of which compiles under
//! Loom. The model keeps the same lock phases: decrement under the lock, acquire outside it, store
//! under the lock, and a condition variable for waiters on an in-flight reacquisition. The
//! controller is a permit count that panics when more than one permit is outstanding.

use loom::sync::{Arc, Condvar, Mutex};
use loom::thread;

struct SlotState {
    suspensions: usize,
    permit_held: bool,
    reacquiring: bool,
}

struct Slot {
    state: Mutex<SlotState>,
    reacquired: Condvar,
    permits_in_use: Mutex<usize>,
}

impl Slot {
    fn new() -> Self {
        Self {
            state: Mutex::new(SlotState {
                suspensions: 0,
                permit_held: true,
                reacquiring: false,
            }),
            reacquired: Condvar::new(),
            permits_in_use: Mutex::new(1),
        }
    }

    fn acquire(&self) {
        let mut in_use = self.permits_in_use.lock().expect("controller lock");
        *in_use += 1;
        assert!(*in_use <= 1, "the slot owns more than one permit");
    }

    fn release(&self) {
        *self.permits_in_use.lock().expect("controller lock") -= 1;
    }

    fn suspend(&self) {
        let mut state = self.state.lock().expect("slot lock");
        state.suspensions += 1;
        if state.suspensions == 1 && std::mem::replace(&mut state.permit_held, false) {
            self.release();
        }
    }

    fn resume(&self) {
        {
            let mut state = self.state.lock().expect("slot lock");
            if state.suspensions == 0 {
                return;
            }
            state.suspensions -= 1;
            if state.suspensions > 0 {
                return;
            }
        }
        self.reacquire();
    }

    fn ensure_held(&self) {
        {
            let mut state = self.state.lock().expect("slot lock");
            state.suspensions = 0;
            if state.permit_held {
                return;
            }
        }
        self.reacquire();
    }

    fn claim_reacquisition(&self) -> bool {
        let mut state = self.state.lock().expect("slot lock");
        loop {
            if state.suspensions > 0 || state.permit_held {
                return false;
            }
            if !state.reacquiring {
                state.reacquiring = true;
                return true;
            }
            state = self.reacquired.wait(state).expect("slot wait");
        }
    }

    fn reacquire(&self) {
        if !self.claim_reacquisition() {
            return;
        }
        self.acquire();
        {
            let mut state = self.state.lock().expect("slot lock");
            if state.suspensions == 0 && !state.permit_held {
                state.permit_held = true;
            } else {
                self.release();
            }
        }
        self.state.lock().expect("slot lock").reacquiring = false;
        self.reacquired.notify_all();
    }
}

#[test]
fn loom_delivery_slot_counter_never_holds_two_permits() {
    loom::model(|| {
        // Arrange
        let slot = Arc::new(Slot::new());
        let first = Arc::clone(&slot);
        let second = Arc::clone(&slot);
        let resumer = Arc::clone(&slot);
        let ensurer = Arc::clone(&slot);

        // Act
        let handles = vec![
            thread::spawn(move || first.suspend()),
            thread::spawn(move || {
                second.suspend();
                second.resume();
            }),
            thread::spawn(move || resumer.resume()),
            thread::spawn(move || ensurer.ensure_held()),
        ];
        for handle in handles {
            handle.join().expect("slot thread");
        }
        slot.ensure_held();

        // Assert
        let state = slot.state.lock().expect("slot lock");
        assert_eq!(state.suspensions, 0);
        assert!(state.permit_held);
        assert!(!state.reacquiring);
        assert_eq!(*slot.permits_in_use.lock().expect("controller lock"), 1);
    });
}
