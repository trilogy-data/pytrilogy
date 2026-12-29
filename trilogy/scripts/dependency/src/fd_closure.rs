use rustc_hash::FxHashSet as HashSet;

pub type AddressId = usize;

/// One functional dependency: either non-empty side fixes `target`.
#[derive(Debug, Clone)]
pub struct FdRow {
    pub target: AddressId,
    pub grain: Vec<AddressId>,
    pub keys: Vec<AddressId>,
}

/// The functional dependencies of one build environment over dense address
/// ids. `build_fd_closure` (python) documents the rules.
#[derive(Debug, Default)]
pub struct FdIndex {
    rows: Vec<FdRow>,
    names: Vec<Vec<AddressId>>,
    /// address -> the rows whose grain or keys read it
    triggers: Vec<Vec<usize>>,
    /// padded join-key member -> the members it is not read through to
    blocked: Vec<Option<HashSet<AddressId>>>,
    /// what the grainless rows alone reach, unpadded and padded
    grainless: [Option<Vec<AddressId>>; 2],
}

impl FdIndex {
    pub fn new(rows: Vec<FdRow>) -> Self {
        let mut index = Self::default();
        for (i, row) in rows.iter().enumerate() {
            for &address in row.grain.iter().chain(&row.keys) {
                index.grow(address);
                if index.triggers[address].last() != Some(&i) {
                    index.triggers[address].push(i);
                }
            }
            index.grow(row.target);
        }
        index.rows = rows;
        index
    }

    fn grow(&mut self, address: AddressId) {
        if address >= self.names.len() {
            self.names.resize_with(address + 1, Vec::new);
            self.triggers.resize_with(address + 1, Vec::new);
            self.blocked.resize_with(address + 1, || None);
        }
    }

    pub fn add_name(&mut self, address: AddressId, name: AddressId) {
        self.grow(address.max(name));
        self.names[address].push(name);
    }

    pub fn set_blocked(&mut self, address: AddressId, blocked: HashSet<AddressId>) {
        self.grow(address);
        self.blocked[address] = Some(blocked);
    }

    /// Every address `seed` determines.
    pub fn closure(&mut self, seed: &[AddressId], grainless: bool, padded: bool) -> Vec<AddressId> {
        for &address in seed {
            self.grow(address);
        }
        let start = if !grainless {
            Vec::new()
        } else if let Some(known) = &self.grainless[usize::from(padded)] {
            known.clone()
        } else {
            let targets: Vec<AddressId> = self
                .rows
                .iter()
                .filter(|row| row.grain.is_empty())
                .map(|row| row.target)
                .collect();
            let reached = self.fixpoint(Vec::new(), targets, padded);
            self.grainless[usize::from(padded)] = Some(reached.clone());
            reached
        };
        self.fixpoint(start, seed.to_vec(), padded)
    }

    fn fixpoint(
        &self,
        mut reached: Vec<AddressId>,
        mut pending: Vec<AddressId>,
        padded: bool,
    ) -> Vec<AddressId> {
        let mut closed = vec![false; self.names.len()];
        for &address in &reached {
            closed[address] = true;
        }
        while let Some(address) = pending.pop() {
            if std::mem::replace(&mut closed[address], true) {
                continue;
            }
            reached.push(address);
            pending.extend(
                self.names[address]
                    .iter()
                    .filter(|name| !closed[**name] && !self.blocks(address, **name, padded)),
            );
            for &i in &self.triggers[address] {
                let row = &self.rows[i];
                if !closed[row.target]
                    && (self.fires(&row.grain, row.target, &closed, padded)
                        || self.fires(&row.keys, row.target, &closed, padded))
                {
                    pending.push(row.target);
                }
            }
        }
        reached
    }

    /// All of `determinants` are closed, and none is a padded member reading
    /// through to `target`, NULL on the rows its side pads.
    fn fires(
        &self,
        determinants: &[AddressId],
        target: AddressId,
        closed: &[bool],
        padded: bool,
    ) -> bool {
        !determinants.is_empty()
            && determinants
                .iter()
                .all(|&d| closed[d] && !self.blocks(d, target, padded))
    }

    fn blocks(&self, member: AddressId, target: AddressId, padded: bool) -> bool {
        padded
            && self.blocked[member]
                .as_ref()
                .is_some_and(|blocked| blocked.contains(&target))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(target: AddressId, grain: &[AddressId], keys: &[AddressId]) -> FdRow {
        FdRow {
            target,
            grain: grain.to_vec(),
            keys: keys.to_vec(),
        }
    }

    fn closure(
        index: &mut FdIndex,
        seed: &[AddressId],
        grainless: bool,
        padded: bool,
    ) -> Vec<AddressId> {
        let mut out = index.closure(seed, grainless, padded);
        out.sort_unstable();
        out
    }

    #[test]
    fn chains_through_rows_and_names() {
        let mut index = FdIndex::new(vec![row(1, &[0], &[]), row(3, &[], &[2])]);
        index.add_name(1, 2);
        assert_eq!(closure(&mut index, &[0], false, false), [0, 1, 2, 3]);
    }

    #[test]
    fn needs_every_determinant() {
        let mut index = FdIndex::new(vec![row(2, &[0, 1], &[])]);
        assert_eq!(closure(&mut index, &[0], false, false), [0]);
        assert_eq!(closure(&mut index, &[1, 0], false, false), [0, 1, 2]);
    }

    #[test]
    fn grainless_rows_reach_every_seed_only_when_asked() {
        let mut index = FdIndex::new(vec![row(0, &[], &[]), row(2, &[0, 1], &[])]);
        assert_eq!(closure(&mut index, &[], true, false), [0]);
        assert_eq!(closure(&mut index, &[1], true, false), [0, 1, 2]);
        assert_eq!(closure(&mut index, &[1], false, false), [1]);
    }

    #[test]
    fn a_padded_member_is_not_read_through() {
        let mut index = FdIndex::new(vec![row(1, &[0], &[])]);
        index.add_name(0, 1);
        index.set_blocked(0, HashSet::from_iter([0, 1]));
        assert_eq!(closure(&mut index, &[0], false, true), [0]);
        assert_eq!(closure(&mut index, &[0], false, false), [0, 1]);
    }
}
