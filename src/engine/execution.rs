//! Ordered jobs borrow no publisher state. The closure owns the pinned
//! directory and positioned file until the scheduler joins every reader.
use super::{
    Cell, Guard, Partition, Row, ScanMetrics,
    data::{
        Buffer,
        pages::{grouped, index::gather},
    },
    disk::Frames,
    expression::{FastFilter, Predicate},
    index::{Catalog, Probe},
    pipeline::{Job, Pipeline},
    scan::{BATCH_ROWS, SnapshotCache},
    vector,
};
use crate::{Error, Result, schema::Record};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

pub(super) fn fixed(schema: &Record) -> bool {
    schema
        .fields
        .iter()
        .all(|field| !matches!(field.data_type.name.as_str(), "binary" | "utf8"))
}

pub(super) struct Config {
    pub(super) workers: usize,
    pub(super) bytes: usize,
    pub(super) encoded: bool,
}

pub(super) struct Request {
    pub(super) config: Config,
    pub(super) positions: Vec<usize>,
    pub(super) predicate: Option<Predicate>,
    pub(super) fields: Vec<usize>,
    pub(super) limit: usize,
    pub(super) path: &'static str,
    pub(super) reverse: bool,
}

#[derive(Default)]
struct Kernels {
    pruned: AtomicUsize,
    false_positives: AtomicUsize,
    vector: AtomicUsize,
    dictionary: AtomicUsize,
    scalar: AtomicUsize,
}

struct Reader {
    cache: Arc<SnapshotCache>,
    frames: Frames,
    schema: Record,
    kernels: Arc<Kernels>,
    request: Request,
    stride: usize,
    prune: bool,
}

struct Progress<'a> {
    stopped: &'a AtomicBool,
    read: &'a AtomicUsize,
}

impl Reader {
    fn catalog(&self) -> Result<&Catalog> {
        self.cache
            .index
            .get()
            .map(AsRef::as_ref)
            .ok_or(Error::InvalidSnapshot)
    }

    fn jobs(&self) -> Result<Option<Vec<Job>>> {
        let catalog = self.catalog()?;
        let fields = &self.request.fields;
        let inputs = self
            .request
            .predicate
            .as_ref()
            .map_or(&[][..], Predicate::fields);
        // Each job reads entire physical pages. Avoid multiplying I/O on
        // large pages and interleaved runs by using the serial projector.
        let width = self.schema.fields.len();
        let mut visits = vec![(usize::MAX, 0u8); catalog.pages.len() / width];
        let mut previous = None;
        let mut jobs = Vec::new();
        for positions in self.request.positions.chunks(self.stride) {
            let mut sequential = true;
            let mut page_bytes = 0;
            for &row in positions {
                if let Some(last) = previous {
                    sequential &= if self.request.reverse {
                        row + 1 == last
                    } else {
                        last + 1 == row
                    };
                }
                previous = Some(row);
                let base = catalog.group(row);
                let (last, count) = &mut visits[base / width];
                if *last == jobs.len() {
                    continue;
                }
                *last = jobs.len();
                *count += 1;
                if *count > 8 {
                    return Ok(None);
                }
                for &field in fields.iter().chain(inputs) {
                    let page = &catalog.pages[base + field];
                    // Only one fixed-width page is held at a time. Include its
                    // compressed and expanded bytes, bitmap and decode scratch.
                    let stored = usize::try_from(page.block.length).map_err(|_| Error::Corrupt)?;
                    page_bytes = page_bytes.max(stored + page.rows.get() as usize * 34);
                }
            }
            // Row vectors, offsets, masks, gather buffers and group permutation.
            let cells = fields.len() + inputs.len() + 2;
            let bytes = page_bytes + positions.len() * (cells * size_of::<Cell>() + 256) + 8192;
            jobs.push(Job { bytes, sequential });
        }
        Ok(Some(jobs))
    }

    fn page(&self, base: usize, field: usize, progress: &Progress<'_>) -> Result<Vec<u8>> {
        let page = &self.catalog()?.pages[base + field];
        if progress.stopped.load(Ordering::Acquire) {
            return Err(Error::Conflict);
        }
        let (bytes, reads) = self.frames.projected_page(&page.block)?;
        progress
            .read
            .fetch_add(bytes.len() * reads, Ordering::Relaxed);
        Ok(bytes)
    }

    fn column(
        &self,
        base: usize,
        field: usize,
        offsets: &[usize],
        progress: &Progress<'_>,
    ) -> Result<Vec<Cell>> {
        let bytes = self.page(base, field, progress)?;
        let page = &self.catalog()?.pages[base + field];
        gather(&self.schema.fields[field], page, &bytes, offsets)
    }

    fn rows(
        &self,
        base: usize,
        fields: &[usize],
        cached: Option<(usize, &[Cell])>,
        offsets: &[usize],
        progress: &Progress<'_>,
    ) -> Result<Vec<Row>> {
        let mut rows: Vec<_> = (0..offsets.len())
            .map(|_| Vec::with_capacity(fields.len()))
            .collect();
        for &field in fields {
            if let Some((id, values)) = cached
                && id == field
            {
                for (row, value) in rows.iter_mut().zip(values) {
                    row.push(value.clone());
                }
                continue;
            }
            let column = self.column(base, field, offsets, progress)?;
            for (row, value) in rows.iter_mut().zip(column) {
                row.push(value);
            }
        }
        Ok(rows)
    }

    fn mask(
        &self,
        base: usize,
        offsets: &[usize],
        cached: &mut Option<(usize, Vec<Cell>)>,
        progress: &Progress<'_>,
    ) -> Result<Vec<bool>> {
        let Some(predicate) = self.request.predicate.as_ref() else {
            return Ok(vec![true; offsets.len()]);
        };
        match predicate.fast_filter() {
            Some(FastFilter::Greater { field, threshold })
                if vector::available() && offsets.len() >= vector::MIN_VECTOR_ROWS =>
            {
                let mut values = self.column(base, field, offsets, progress)?;
                let hits = vector::greater(&values, threshold, true)?;
                if self.request.fields.contains(&field) {
                    let mut keep = hits.iter();
                    values.retain(|_| keep.next() == Some(&true));
                    *cached = Some((field, values));
                }
                self.kernels.vector.fetch_add(1, Ordering::Relaxed);
                Ok(hits)
            }
            Some(FastFilter::Equal { field, literal }) if self.request.config.encoded => {
                let page = &self.catalog()?.pages[base + field];
                let desc = &self.schema.fields[field];
                let bytes = self.page(base, field, progress)?;
                if let Some(hits) = grouped::dictionary_eq(desc, page, &bytes, offsets, literal)? {
                    self.kernels.dictionary.fetch_add(1, Ordering::Relaxed);
                    return Ok(hits);
                }
                self.kernels.scalar.fetch_add(1, Ordering::Relaxed);
                Ok(gather(desc, page, &bytes, offsets)?
                    .iter()
                    .map(|value| *value == Cell::U64(literal))
                    .collect())
            }
            _ => {
                self.kernels.scalar.fetch_add(1, Ordering::Relaxed);
                Ok(self
                    .rows(base, predicate.fields(), None, offsets, progress)?
                    .iter()
                    .map(|row| predicate.matches(row))
                    .collect())
            }
        }
    }

    fn run(&self, index: usize, progress: &Progress<'_>) -> Result<Vec<Row>> {
        let positions = &self.request.positions[index * self.stride..];
        let positions = &positions[..positions.len().min(self.stride)];
        let catalog = self.catalog()?;
        let mut order: Vec<_> = (0..positions.len()).collect();
        order.sort_unstable_by_key(|&slot| positions[slot]);
        let mut output = vec![None; positions.len()];
        let mut rest = order.as_slice();
        while let Some(&first) = rest.first() {
            let base = catalog.group(positions[first]);
            let entry = &catalog.pages[base];
            let start = usize::try_from(entry.first_row).map_err(|_| Error::Corrupt)?;
            let end = start + entry.rows.get() as usize;
            let (group, tail) = rest.split_at(rest.partition_point(|&slot| positions[slot] < end));
            rest = tail;
            let probe = if self.prune
                && let Some(predicate) = &self.request.predicate
            {
                let probe = catalog.filters.probe(base, predicate);
                if matches!(probe, Probe::Skip) {
                    self.kernels
                        .pruned
                        .fetch_add(predicate.fields().len(), Ordering::Relaxed);
                    continue;
                }
                probe
            } else {
                Probe::Read
            };
            let mut offsets: Vec<_> = group.iter().map(|&slot| positions[slot] - start).collect();
            let mut cached = None;
            let mask = self.mask(base, &offsets, &mut cached, progress)?;
            if matches!(probe, Probe::Bloom)
                && mask.len() == entry.rows.get() as usize
                && !mask.contains(&true)
            {
                self.kernels.false_positives.fetch_add(1, Ordering::Relaxed);
            }
            let mut keep = mask.iter();
            offsets.retain(|_| keep.next() == Some(&true));
            if !offsets.is_empty() {
                let cached = cached
                    .as_ref()
                    .map(|(field, values)| (*field, values.as_slice()));
                let rows = self.rows(base, &self.request.fields, cached, &offsets, progress)?;
                let slots = group
                    .iter()
                    .zip(mask)
                    .filter_map(|(&slot, hit)| hit.then_some(slot));
                for (slot, row) in slots.zip(rows) {
                    output[slot] = Some(row);
                }
            }
        }
        Ok(output.into_iter().flatten().collect())
    }
}

pub(super) struct Execution {
    pipeline: Pipeline<Vec<Row>>,
    // Drop after Pipeline joins the workers, including on early cursor drop.
    _scratch: Option<super::memory::Reservation>,
    remaining: usize,
    kernels: Arc<Kernels>,
    path: &'static str,
    budget: usize,
    encoded: bool,
}

impl Execution {
    pub(super) fn start(
        file: &Partition,
        guard: &Guard<'_>,
        request: Request,
    ) -> Result<Option<Self>> {
        let kernels = Arc::new(Kernels::default());
        let remaining = request.limit;
        let path = request.path;
        let budget = request.config.bytes;
        let workers = request.config.workers;
        let encoded = request.config.encoded;
        let stride = BATCH_ROWS.min((16_384 / file.schema().fields.len()).max(1));
        let frames = file.frames(guard)?;
        let reader = Reader {
            cache: Arc::clone(&guard.cache),
            prune: file.catalog(guard)?.filters.current(&frames),
            frames,
            schema: file.schema().clone(),
            kernels: Arc::clone(&kernels),
            request,
            stride,
        };
        let Some(jobs) = reader.jobs()? else {
            return Ok(None);
        };
        // A seek is never submitted speculatively. With no sequential follower
        // there can be only one in-flight job, regardless of the requested cap.
        let workers = if jobs.iter().skip(1).all(|job| !job.sequential) {
            1
        } else {
            workers
        };
        let scratch = guard
            .pages
            .as_ref()
            .map(|pages| {
                let largest = jobs.iter().map(|job| job.bytes).max().unwrap_or_default();
                pages.workers(largest.saturating_mul(workers.min(jobs.len())))
            })
            .transpose()?;
        let pipeline = Pipeline::new(jobs, workers, budget, move |index, stopped, read| {
            reader.run(index, &Progress { stopped, read })
        })?;
        Ok(Some(Self {
            pipeline,
            _scratch: scratch,
            remaining,
            kernels,
            path,
            budget,
            encoded,
        }))
    }

    pub(super) fn metrics(&self) -> ScanMetrics {
        self.pipeline.metrics()
    }

    pub(super) fn report(&self) -> String {
        let metrics = self.metrics();
        let vector = self.kernels.vector.load(Ordering::Relaxed);
        let dict = self.kernels.dictionary.load(Ordering::Relaxed);
        let scalar = self.kernels.scalar.load(Ordering::Relaxed);
        let pruned = self.kernels.pruned.load(Ordering::Relaxed);
        let false_positives = self.kernels.false_positives.load(Ordering::Relaxed);
        format!(
            "workers={} projection={} encoded={} vector_groups={vector} dictionary_groups={dict} scalar_groups={scalar} prefetch_limit={} peak_prefetch_bytes={} hits={}/{} useful_bytes={} wasted_bytes={} cancelled={} predicate_pages_pruned={pruned} bloom_false_positives={false_positives}",
            metrics.workers,
            self.path,
            self.encoded,
            self.budget,
            metrics.peak_prefetch_bytes,
            metrics.prefetch_hits,
            metrics.prefetch_requests,
            metrics.useful_bytes,
            metrics.wasted_bytes,
            metrics.cancelled
        )
    }

    pub(super) fn cancel(&mut self) {
        self.remaining = 0;
        self.pipeline.cancel();
    }

    pub(super) fn next(&mut self, schema: &Record) -> Result<Option<Buffer>> {
        while self.remaining > 0 {
            let Some(mut rows) = self.pipeline.next()? else {
                break;
            };
            if rows.is_empty() {
                continue;
            }
            rows.truncate(self.remaining);
            self.remaining -= rows.len();
            if self.remaining == 0 {
                self.pipeline.cancel();
            }
            return Buffer::new(schema, &rows).map(Some);
        }
        Ok(None)
    }
}
