//! Opt in only after validating the query and its execution preferences.
use super::{Collected, Cursor, Diagnostic, Guard, Order, Partition, Plan, Query, ScanHint, Used};
use crate::{
    Result,
    engine::execution::{self, Config, Execution},
};
use std::borrow::Cow;

const DEFAULT_WINDOW: usize = 8 * 1024 * 1024;
const MAX_WINDOW: usize = 64 * 1024 * 1024;

impl Config {
    fn choose(file: &Partition, query: &Query, hints: &[ScanHint]) -> Option<Self> {
        if hints.is_empty() || query.index.as_deref() == Some("full") {
            return None;
        }
        let mut workers = None;
        let mut bytes = None;
        let mut encoded = false;
        for hint in hints {
            match hint {
                ScanHint::Parallel { max_workers } => {
                    workers = Some(workers.unwrap_or(8usize).min(max_workers.get()));
                }
                ScanHint::Prefetch { max_bytes } => {
                    bytes = Some(bytes.unwrap_or(MAX_WINDOW).min(max_bytes.get()));
                }
                ScanHint::CompressedExecution => encoded = true,
                ScanHint::SelectionVector | ScanHint::ConditionCache { .. } => return None,
                _ => (),
            }
        }
        let threaded = workers.is_some() || bytes.is_some_and(|n| n >= 1024);
        if !(threaded || encoded && query.filter.is_some()) || !execution::fixed(file.schema()) {
            return None;
        }
        Some(Self {
            workers: workers.unwrap_or(if threaded { 2 } else { 1 }),
            bytes: bytes.unwrap_or(if threaded { DEFAULT_WINDOW } else { 0 }),
            encoded,
        })
    }
}

impl Partition {
    pub(in crate::engine::scan) fn worker_cursor<'a>(
        &'a self,
        guard: &Guard<'_>,
        query: &Query,
        hints: &[ScanHint],
    ) -> Result<Option<Cursor<'a>>> {
        let Some(mut config) = Config::choose(self, query, hints) else {
            return Ok(None);
        };
        let plan = Plan::bind(self.schema(), query)?;
        let encoded = config.encoded
            && matches!(
                plan.predicate.as_ref().and_then(crate::engine::expression::Predicate::fast_filter),
                Some(crate::engine::expression::FastFilter::Equal {field, ..})
                    if self.schema().fields[field].codecs.iter().any(|name|name == "dictionary")
            );
        config.encoded = encoded;
        let mut used = Used {
            top: query.limit.is_some() && hints.iter().any(|hint| matches!(hint, ScanHint::TopN)),
            ..Used::default()
        };
        let catalog = self.catalog(guard)?;
        let (mut positions, path) =
            plan.positions(self, guard, query, hints, catalog, &mut used)?;
        if plan.predicate.is_none() || plan.limit == 0 {
            positions.truncate(plan.limit);
        }
        let mut schema = self.schema().clone();
        schema.fields = plan
            .fields
            .iter()
            .map(|&i| self.schema().fields[i].clone())
            .collect();
        let Some(work) = Execution::start(
            self,
            guard,
            execution::Request {
                config,
                positions,
                predicate: plan.predicate,
                fields: plan.fields,
                limit: plan.limit,
                path,
                reverse: matches!(query.order, Order::Descending),
            },
        )?
        else {
            let mut cursor = self.select_cursor(guard, query, hints)?;
            cursor.diagnostics[0].message.push_str(" serial=page_reuse");
            return Ok(Some(cursor));
        };
        let mut diagnostics = vec![Diagnostic {
            component: "scan".into(),
            message: work.report(),
        }];
        for hint in hints {
            if used.accepts(hint)
                || encoded && matches!(hint, ScanHint::CompressedExecution)
                || matches!(
                    hint,
                    ScanHint::Parallel { .. }
                        | ScanHint::Prefetch { .. }
                        | ScanHint::PageOffsetIndex
                )
            {
                continue;
            }
            diagnostics.push(Diagnostic {
                component: "scan".into(),
                message: format!("ignored {hint:?}"),
            });
        }
        if let Some(name) = &query.index
            && name != "pages"
            && used.name.as_ref() != Some(name)
        {
            diagnostics.push(Diagnostic {
                component: "scan".into(),
                message: format!("ignored index {name:?}"),
            });
        }
        Ok(Some(Cursor {
            schema: Cow::Owned(schema),
            execution: Some(Box::new(work)),
            data: Collected::General(Vec::new().into_iter()),
            selection: None,
            selected: Vec::new(),
            buffer: None,
            diagnostics,
        }))
    }
}
