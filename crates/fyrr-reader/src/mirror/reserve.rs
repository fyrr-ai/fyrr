//! The byte pool of the mirror's reads, in 1 KiB units, each need taken whole
//! by one `acquire_many_owned`, so that no two reads hold parts of their
//! needs against each other.

use std::sync::{Arc, OnceLock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Bytes of one unit.
const UNIT: u64 = 1024;
/// The pool of runs read from complete files: 8 MiB.
const SMALL_POOL: u64 = 8 << 20;

/// Units one run of a file of `size` bytes needs: 64 KiB of pages and two
/// chunks of nodes per level of its tree.
pub(super) fn run_need(size: u64) -> u32 {
    let levels = fyrr_core::pages::levels(size).len() as u64;
    let bytes = 64 * 1024 + 2 * levels * fyrr_core::pages::PAGE_BYTES as u64;
    u32::try_from(bytes.div_ceil(UNIT)).unwrap_or(u32::MAX)
}

/// The units that hold `bytes`.
pub(super) fn units(bytes: u64) -> usize {
    usize::try_from(bytes.div_ceil(UNIT)).unwrap_or(usize::MAX)
}
/// The bytes of `units`.
#[cfg(test)]
pub(super) fn bytes(units: usize) -> u64 {
    units as u64 * UNIT
}
/// `need` units of the small pool, held until the permit is dropped.
pub(super) async fn small_pool(need: u32) -> OwnedSemaphorePermit {
    static POOL: OnceLock<Arc<Semaphore>> = OnceLock::new();
    let pool = POOL.get_or_init(|| {
        // A child process of a test may run on a smaller pool.
        #[cfg(test)]
        if let Some(units) = std::env::var("FYRR_TEST_SMALL_POOL_UNITS")
            .ok()
            .and_then(|units| units.parse().ok())
        {
            return Arc::new(Semaphore::new(units));
        }
        Arc::new(Semaphore::new((SMALL_POOL / UNIT) as usize))
    });
    let Ok(permit) = pool.clone().acquire_many_owned(need).await else {
        unreachable!("the small pool is never closed");
    };
    permit
}
