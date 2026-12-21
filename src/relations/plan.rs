use super::{
    Cardinality, Edges, Error, JoinAlgorithm, JoinKind, JoinOptions, JoinPlan, Keys, Limits, Result,
};

#[derive(Clone, Copy)]
pub(super) struct Inputs<'a> {
    pub left: Keys<'a>,
    pub right: Keys<'a>,
    pub bridge: Option<Edges<'a>>,
}

pub(super) fn charge(bytes: usize, extra: usize) -> Result<usize> {
    bytes.checked_add(extra).ok_or(Error::Backpressure)
}

pub(super) fn input_bytes(left: Keys<'_>, right: Keys<'_>, limits: Limits<'_>) -> Result<usize> {
    limits.check()?;
    let mut bytes = charge(size_of_val(left), size_of_val(right))?;
    for key in left.iter().chain(right) {
        limits.check()?;
        if let Some(key) = key {
            bytes = charge(bytes, key.len())?;
        }
    }
    limits.reserve(bytes)?;
    Ok(bytes)
}

impl JoinOptions<'_> {
    pub(super) fn validate_product(self) -> Result<()> {
        if self.kind == JoinKind::Cross
            && (self.cardinality != Cardinality::Unconstrained
                || !matches!(self.algorithm, JoinAlgorithm::Auto | JoinAlgorithm::Nested))
        {
            return Err(Error::ContractMismatch);
        }
        Ok(())
    }
}

impl Inputs<'_> {
    fn bytes(self, limits: Limits<'_>) -> Result<usize> {
        let mut bytes = input_bytes(self.left, self.right, limits)?;
        if let Some(bridge) = self.bridge {
            bytes = charge(bytes, size_of_val(bridge))?;
            for (a, b) in bridge {
                limits.check()?;
                bytes = charge(charge(bytes, a.len())?, b.len())?;
            }
        }
        Ok(bytes)
    }

    fn unique_lengths(self, cardinality: Cardinality) -> (usize, usize, usize) {
        use Cardinality::{ManyToOne, OneToMany, Unconstrained};
        let left = if matches!(cardinality, Unconstrained | ManyToOne) {
            0
        } else {
            self.left.len()
        };
        let right = if matches!(cardinality, Unconstrained | OneToMany) {
            0
        } else {
            self.right.len()
        };
        (left, right, self.bridge.map_or(0, <[_]>::len))
    }

    pub(super) fn validate(self, options: JoinOptions<'_>) -> Result<()> {
        let (left, right, _) = self.unique_lengths(options.cardinality);
        unique(left, |i| self.left[i], options.limits)?;
        unique(right, |i| self.right[i], options.limits)?;
        if let Some(edges) = self.bridge {
            unique(edges.len(), |i| Some(edges[i]), options.limits)?;
        }
        Ok(())
    }

    pub(super) fn plan(self, options: JoinOptions<'_>) -> Result<JoinPlan> {
        use JoinAlgorithm::{Auto, Hash, Nested, Sorted};
        let JoinOptions {
            cardinality,
            kind,
            algorithm,
            limits,
        } = options;
        if algorithm == JoinAlgorithm::Lookup {
            return Err(Error::Unsupported);
        }
        let cross = kind == JoinKind::Cross;
        options.validate_product()?;
        if self.bridge.is_some() != (cardinality == Cardinality::ManyToMany) {
            return Err(Error::ContractMismatch);
        }
        let bytes = self.bytes(limits)?;
        let (left, right, edges) = self.unique_lengths(cardinality);
        // Only one validation array is live at a time. Execution reuses its budget.
        let word = size_of::<usize>();
        let validation = left.max(right).max(edges) * word;
        let flags = if kind.left_nullable() {
            self.right.len()
        } else {
            0
        };
        let make_plan = |algorithm, scratch, reason| {
            let memory_bytes = charge(bytes, validation.max(charge(flags, scratch)?))?;
            limits.reserve(memory_bytes)?;
            Ok(JoinPlan {
                algorithm,
                memory_bytes,
                reason,
            })
        };
        if cross || algorithm == Nested {
            return make_plan(
                Nested,
                0,
                if cross {
                    "explicit product"
                } else {
                    "forced serial scan"
                },
            );
        }
        let indexed = self.right.len() + edges;
        if algorithm == Hash {
            return make_plan(Hash, indexed * word * 2, "forced hash index");
        }
        if algorithm == Auto && (self.left.len() <= 1 || indexed <= 1) {
            return make_plan(Nested, 0, "single probe or tiny index");
        }
        let right_ordered = self.right.is_sorted();
        let edges_ordered = self
            .bridge
            .is_none_or(|pairs| pairs.is_sorted_by_key(|pair| pair.0));
        let positions = if right_ordered { 0 } else { self.right.len() }
            + if edges_ordered { 0 } else { edges };
        if algorithm == Sorted || positions == 0 {
            let reason = if positions == 0 {
                "verified ascending probes"
            } else {
                "forced position sort"
            };
            return make_plan(Sorted, positions * word, reason);
        }
        if let Ok(plan) = make_plan(Hash, indexed * word * 2, "hash index fits") {
            return Ok(plan);
        }
        if let Ok(plan) = make_plan(Sorted, positions * word, "lower memory position sort") {
            return Ok(plan);
        }
        make_plan(Nested, 0, "scan without index under memory pressure")
    }
}

fn unique<T: Ord>(len: usize, key: impl Fn(usize) -> Option<T>, limits: Limits<'_>) -> Result<()> {
    let mut order: Vec<_> = (0..len).collect();
    order.sort_unstable_by_key(|&i| key(i));
    for pair in order.windows(2) {
        limits.check()?;
        if key(pair[0]).is_some_and(|a| Some(a) == key(pair[1])) {
            return Err(Error::Conflict);
        }
    }
    Ok(())
}
