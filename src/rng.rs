use core::hash::{BuildHasher, Hasher};
use std::hash::RandomState;

use crate::libstd::cell::Cell;

thread_local! {
    static RNG: Cell<u64> = {
        // (Ab)use `RandomState` to obtain entropy from the OS.
        Cell::new(RandomState::new().build_hasher().finish())
    };
}

// wyrand

const INC: u64 = 0x2d358dccaa6c78a5;
const XOR: u64 = 0x8bb84b93962eacc9;

fn wymix(a: u64, b: u64) -> u64 {
    let wide = (a as u128).wrapping_mul(b as u128);
    wide as u64 ^ (wide >> 64) as u64
}

pub fn next() -> u64 {
    let seed = RNG.with(|state| {
        let new = state.get().wrapping_add(INC);
        state.set(new);
        new
    });

    wymix(seed, seed ^ XOR)
}

#[cfg(test)]
mod tests {
    use crate::mc;

    use super::*;

    #[test]
    fn test_vectors() {
        mc::run(|| {
            RNG.with(|r| r.set(0));
            assert_eq!(next(), 0x9a45cd888d59f0d6);
            assert_eq!(RNG.with(|r| r.get()), 0x2d358dccaa6c78a5);
        });
    }
}
