//! The live registrations of one runtime, kept in a slab so that adding and removing one is two
//! short critical sections and no allocation. The hot path never looks an entry up: poll
//! events carry the entry's address as their token. The table exists to own the entries and to
//! shut them all down when the runtime stops.
use std::sync::{Arc, Mutex, PoisonError, atomic};

use super::schedule::ScheduledIO;

#[derive(Default)]
struct Slab {
    slots: Vec<Option<Arc<ScheduledIO>>>,
    free: Vec<usize>,
}

#[derive(Default)]
pub(crate) struct IoTable(Mutex<Slab>);

impl IoTable {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self(Mutex::new(Slab {
            slots: Vec::with_capacity(capacity),
            free: Vec::with_capacity(capacity),
        }))
    }

    pub(crate) fn insert(&self, io: &Arc<ScheduledIO>) {
        let mut slab = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let index = match slab.free.pop() {
            Some(index) => {
                slab.slots[index] = Some(io.clone());
                index
            }
            None => {
                slab.slots.push(Some(io.clone()));
                slab.slots.len() - 1
            }
        };
        io.slot.store(index, atomic::Ordering::Relaxed);
    }

    /// Take the entry out. `None` means it was already removed.
    pub(crate) fn remove(&self, io: &Arc<ScheduledIO>) -> Option<Arc<ScheduledIO>> {
        let index = io.slot.load(atomic::Ordering::Relaxed);
        let mut slab = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match slab.slots.get(index) {
            Some(Some(held)) if Arc::ptr_eq(held, io) => {}
            _ => return None,
        }
        let taken = slab.slots[index].take();
        slab.free.push(index);
        taken
    }

    pub(crate) fn for_each(&self, mut visit: impl FnMut(&Arc<ScheduledIO>)) {
        let slab = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        for io in slab.slots.iter().flatten() {
            visit(io);
        }
    }

    pub(crate) fn clear(&self) {
        let mut slab = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        slab.slots.clear();
        slab.free.clear();
    }
}
