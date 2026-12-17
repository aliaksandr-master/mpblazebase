//! Validate query operands before reading a snapshot.
use super::{
    Collected, Cursor, Diagnostic, Guard, Order, Partition, Query, Record, Row, ScanHint, data,
};
use crate::{
    Error, Result,
    engine::{
        conditions,
        expression::{Predicate, decode_key},
        index::{Catalog, Projector},
        ordered::compare_keys,
        projection,
        ranking::OrderKey,
    },
};
use std::{borrow::Cow, collections::HashSet};

#[path = "full.rs"]
mod full;
#[path = "parallel.rs"]
mod parallel;

#[derive(Default)]
struct Used {
    name: Option<String>,
    budget: Option<usize>,
    top: bool,
}

impl Used {
    fn accepts(&self, hint: &ScanHint) -> bool {
        match hint {
            ScanHint::TopN => self.top,
            ScanHint::ConditionCache { max_bytes } => self.budget == Some(max_bytes.get()),
            ScanHint::LightweightProjection { name } => self.name.as_ref() == Some(name),
            _ => false,
        }
    }
}

struct Plan {
    bounds: Option<(Row, Row)>,
    predicate: Option<Predicate>,
    fields: Vec<usize>,
    order: Option<OrderKey>,
    reverse: bool,
    limit: usize,
}

pub(super) struct Selection {
    pub(super) rows: Vec<Row>,
    mask: Option<Vec<bool>>,
    report: String,
    used: Used,
    fields: Vec<usize>,
}

impl Plan {
    fn bind(schema: &Record, query: &Query) -> Result<Self> {
        let order = match &query.order {
            Order::By(fields) => Some(OrderKey::bind(schema, fields)?),
            _ => None,
        };
        let map = data::field_indices(schema);
        let mut seen = HashSet::new();
        if query.projection.is_empty() || query.projection.iter().any(|id| !seen.insert(id)) {
            return Err(Error::ContractMismatch);
        }
        let fields = query
            .projection
            .iter()
            .map(|id| map.get(id).copied().ok_or(Error::ContractMismatch))
            .collect::<Result<_>>()?;
        let bounds = if let Some(range) = &query.range {
            let start = decode_key(schema, &range.start)?;
            let end = decode_key(schema, &range.end)?;
            if compare_keys(&start, &end).is_gt() {
                return Err(Error::ContractMismatch);
            }
            Some((start, end))
        } else {
            None
        };
        let predicate = query
            .filter
            .as_ref()
            .map(|expr| Predicate::bind(schema, expr))
            .transpose()?;
        Ok(Self {
            bounds,
            predicate,
            fields,
            order,
            reverse: matches!(query.order, Order::Descending),
            limit: query.limit.unwrap_or(usize::MAX),
        })
    }

    fn positions(
        &self,
        file: &Partition,
        guard: &Guard<'_>,
        query: &Query,
        hints: &[ScanHint],
        catalog: &Catalog,
        used: &mut Used,
    ) -> Result<(Vec<usize>, &'static str)> {
        let path = query.index.as_deref().or_else(|| {
            hints.iter().find_map(|hint| match hint {
                ScanHint::LightweightProjection { name } => Some(name.as_str()),
                _ => None,
            })
        });
        let range = self.bounds.as_ref().map(|(a, b)| catalog.interval(a, b));
        let mut status = "off";
        if let (Order::By(fields), Some(name)) = (&query.order, path)
            && name != "pages"
        {
            let (cached, reason) = projection::lookup(file, guard, name, fields)?;
            status = reason;
            if let Some(ordered) = cached {
                used.name = Some(name.to_owned());
                let positions = if let Some(range) = range {
                    let allowed: HashSet<_> = range.into_iter().collect();
                    ordered
                        .iter()
                        .copied()
                        .filter(|row| allowed.contains(row))
                        .collect()
                } else if self.predicate.is_none() {
                    ordered[..self.limit.min(ordered.len())].to_vec()
                } else {
                    ordered.to_vec()
                };
                return Ok((positions, status));
            }
        }
        let mut positions = range.unwrap_or_else(|| catalog.by_sort.clone());
        if self.limit == 0 {
            positions.clear();
        } else if let Some(order) = &self.order {
            let mut ranks = order.ranked(file, guard, &positions)?;
            let compare = |a: &_, b: &_| order.compare(a, b);
            if used.top && self.predicate.is_none() && self.limit < ranks.len() {
                ranks.select_nth_unstable_by(self.limit, compare);
                ranks.truncate(self.limit);
            }
            ranks.sort_unstable_by(compare);
            positions.clear();
            positions.extend(ranks.into_iter().map(|rank| rank.position));
        } else if self.reverse {
            positions.reverse();
        }
        Ok((positions, status))
    }

    fn filter(
        &self,
        guard: &Guard<'_>,
        positions: &mut Vec<usize>,
        reader: &mut Projector<'_>,
        used: &Used,
        selection: bool,
    ) -> Result<(Option<Vec<bool>>, &'static str, usize)> {
        let Some(predicate) = &self.predicate else {
            positions.truncate(self.limit);
            return Ok((None, "off", 0));
        };
        if self.limit == 0 {
            positions.clear();
            return Ok((selection.then(Vec::new), "off", 0));
        }
        let mut load = |rows: &[usize]| -> Result<Vec<bool>> {
            Ok(reader
                .project(rows, predicate.fields())?
                .iter()
                .map(|input| predicate.matches(input))
                .collect())
        };
        let (mut keep, cache) = if let Some(bytes) = used.budget {
            conditions::evaluate(guard, predicate, positions, bytes, || load(positions))?
        } else {
            // The complete comparator bounds every later candidate, even
            // when the first key ties. For a sparse filter read the entire
            // suffix together so no page is fetched once per probe window.
            let probe = if used.top {
                self.limit.max(64).min(positions.len())
            } else {
                positions.len()
            };
            let (prefix, suffix) = positions.split_at(probe);
            let mut keep = load(prefix)?;
            if !suffix.is_empty() && keep.iter().filter(|&&b| b).count() < self.limit {
                keep.extend(load(suffix)?);
            }
            (keep, "off")
        };
        let evaluated = if matches!(cache, "hit" | "negative-hit") {
            0
        } else {
            keep.len()
        };
        if self.limit < keep.len() {
            let mut remaining = self.limit;
            if let Some(last) = keep.iter().position(|&b| {
                remaining -= usize::from(b);
                remaining == 0
            }) {
                keep.truncate(last + 1);
            }
        }
        positions.truncate(keep.len());
        let mask = if selection {
            Some(keep)
        } else {
            let mut iter = keep.into_iter();
            positions.retain(|_| iter.next() == Some(true));
            None
        };
        Ok((mask, cache, evaluated))
    }

    fn indexed(
        self,
        file: &Partition,
        guard: &Guard<'_>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Selection> {
        let cold = guard.cache.index.get().is_none();
        let catalog = file.catalog(guard)?;
        let mut used = Used {
            top: query.limit.is_some() && hints.iter().any(|hint| matches!(hint, ScanHint::TopN)),
            budget: hints
                .iter()
                .filter_map(|hint| match hint {
                    ScanHint::ConditionCache { max_bytes }
                        if self.predicate.is_some() && self.limit != 0 =>
                    {
                        Some(max_bytes.get())
                    }
                    _ => None,
                })
                .min(),
            name: None,
        };
        let (mut positions, projection) =
            self.positions(file, guard, query, hints, catalog, &mut used)?;
        let mut reader = catalog.reader(file.schema(), file.frames(guard)?);
        let selection = hints
            .iter()
            .any(|hint| matches!(hint, ScanHint::SelectionVector));
        let (mask, cache, evaluated) =
            self.filter(guard, &mut positions, &mut reader, &used, selection)?;
        let rows = reader.project(&positions, &self.fields)?;
        let qualified = mask
            .as_ref()
            .map_or(rows.len(), |bits| bits.iter().filter(|&&v| v).count());
        let bound = if used.top && qualified == self.limit {
            "complete"
        } else {
            "none"
        };
        let report = if self.order.is_some() || used.top || used.budget.is_some() {
            format!(
                "{} projection={projection} cache={cache} top_n={} bound={bound} evaluated={evaluated}",
                reader.report(cold, true),
                used.top
            )
        } else {
            reader.report(cold, false)
        };
        Ok(Selection {
            rows,
            mask,
            report,
            fields: self.fields,
            used,
        })
    }
}

impl Partition {
    pub(in crate::engine) fn validate_query(&self, guard: &Guard<'_>, query: &Query) -> Result<()> {
        self.check_guard(guard)?;
        Plan::bind(self.schema(), query).map(drop)
    }

    pub(super) fn select(
        &self,
        guard: &Guard<'_>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Selection> {
        let plan = Plan::bind(self.schema(), query)?;
        if query.index.as_deref() == Some("full") {
            plan.full(self, guard)
        } else {
            plan.indexed(self, guard, query, hints)
        }
    }

    pub(super) fn select_cursor<'a>(
        &'a self,
        guard: &Guard<'_>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Cursor<'a>> {
        let result = self.select(guard, query, hints)?;
        let mut projected = self.schema().clone();
        projected.fields = result
            .fields
            .iter()
            .map(|&i| self.schema().fields[i].clone())
            .collect();
        let mut diagnostics = vec![Diagnostic {
            component: "scan".into(),
            message: result.report,
        }];
        for hint in hints {
            if result.used.accepts(hint)
                || matches!(hint, ScanHint::SelectionVector) && result.mask.is_some()
                || matches!(hint, ScanHint::PageOffsetIndex)
                    && query.index.as_deref() != Some("full")
            {
                continue;
            }
            diagnostics.push(Diagnostic {
                component: "scan".into(),
                message: format!("ignored {hint:?}"),
            });
        }
        if let Some(name) = &query.index
            && !matches!(name.as_str(), "full" | "pages")
            && result.used.name.as_ref() != Some(name)
        {
            diagnostics.push(Diagnostic {
                component: "scan".into(),
                message: format!("ignored index {name:?}"),
            });
        }
        Ok(Cursor {
            execution: None,
            schema: Cow::Owned(projected),
            data: Collected::General(result.rows.into_iter()),
            buffer: None,
            diagnostics,
            selection: result.mask.map(Vec::into_iter),
            selected: Vec::new(),
        })
    }
}
