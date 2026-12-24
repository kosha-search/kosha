//! Offline, single-client replay only. Never change a planning input. Keep
//! references private and compare them only after the complete search.
use super::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, Instant};

type Plan = Vec<(String, Vec<u32>)>;
#[derive(Default, PartialEq)]
struct Reference {
    plan: Plan,
    version: u64,
    refill: usize,
    results: Vec<(kosha_core::DocumentId, u64)>,
}
#[derive(Default)]
struct Record {
    work: Work,
    events: Vec<(usize, f64)>,
    local: Vec<f64>,
    oracle: Vec<Observation>,
    io_ns: u64,
    final_floor: Option<f64>,
    reference: Reference,
}
pub struct Trial {
    arm: u8,
    q: usize,
    layout: usize,
    profile: bool,
    completed: AtomicUsize,
    record: Mutex<Record>,
}

// Fields are fixed by the experiment. No user-supplied strings enter reports.
pub fn request(id: &str, k: usize) -> Option<KnnGlobalFloor> {
    if std::env::var("KOSHA_KNN_PRUNING_REPLAY").as_deref() != Ok("1")
        || block_pruning::enabled()
        || knn_bound_stop_alpha().is_some()
    {
        return None;
    }
    configured(id, k)
}

/// Parse a single offline trial. Used directly by differential tests.
pub fn configured(id: &str, k: usize) -> Option<KnnGlobalFloor> {
    let mut parts = id.strip_prefix("trial-")?.split('-');
    let arm = match parts.next()? {
        "A" => b'A',
        "B" => b'B',
        "C" => b'C',
        "D" => b'D',
        "T" => b'T',
        "E" => b'E',
        "F" => b'F',
        "R" => b'R',
        "X" => b'X',
        _ => return None,
    };
    let q = parts.next()?.parse().ok()?;
    let layout = parts.next()?.parse().ok()?;
    let profile = parts.next()? == "1";
    if q >= 96 || layout >= 12 || k != 60 {
        return None;
    }
    let mut g = KnnGlobalFloor::new(
        if arm == b'B' {
            KnnFloorMode::Oracle
        } else {
            KnnFloorMode::Progressive
        },
        k,
    )?;
    g.trial = Some(Trial {
        arm,
        q,
        layout,
        profile,
        completed: AtomicUsize::new(0),
        record: Mutex::default(),
    });
    Some(g)
}

macro_rules! counters {
    ($($name:ident),*) => {
        #[derive(Default,serde::Serialize)]
        struct Work {$( $name:usize, )*}
        impl Work {
            fn add(&mut self,w:&Self){ $(self.$name+=w.$name;)* }
        }
    }
}
counters!(
    planned,
    eligible,
    local_skips,
    global_skips,
    geometric_skips,
    no_valid_floor,
    insufficient_prefix_hits,
    insufficient_postings,
    insufficient_cache_pins,
    unsupported_encoding,
    radius_gate_failed,
    centroid_above_floor,
    geometric_bound_too_loose,
    quantization_error_too_large,
    invalid_bound,
    available,
    posting_rows,
    block_rows,
    blocks,
    block_skips,
    block_rows_tested,
    center_dots,
    posting_centers,
    build_ns,
    build_bytes,
    build_payload,
    metadata_bytes,
    bound_ns,
    local_updates,
    sync_ns,
    scan_ns,
    lookup_ns,
    oracle_int,
    oracle_float,
    oracle_blocks,
    oracle_postings,
    oracle_rows,
    old_postings,
    old_int,
    observed_postings,
    observed_blocks,
    observed_int,
    observed_float,
    geometry_bytes,
    layout_bytes,
    geometry_ns,
    layout_ns,
    diagnostic_int,
    diagnostic_float,
    screen_rows
);

#[derive(Default)]
struct Observation {
    original: Option<f64>,
    upper: f64,
    groups: Vec<GroupObservation>,
}
struct GroupObservation {
    upper: f64,
    observed: f64,
    dots: usize,
    scores: usize,
    rows: usize,
}
impl Trial {
    fn online(&self) -> bool {
        matches!(self.arm, b'D' | b'F' | b'T')
    }
    pub(super) fn publish(&self) -> bool {
        self.online() || self.profile
    }
    pub(super) fn published(&self, v: f64, d: Duration) {
        if self.profile {
            let mut r = self.record.lock().unwrap();
            r.work.sync_ns += d.as_nanos() as usize;
            if v.is_finite() && r.events.last().is_none_or(|e| v > e.1) {
                r.events.push((self.completed.load(Relaxed), v));
            }
        }
    }
    pub fn plan(&self, version: u64, mut plan: Plan) {
        plan.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.record.lock().unwrap().reference = Reference {
            plan,
            version,
            ..Default::default()
        };
    }
    pub fn finish(&self, floor: Option<f64>, io_ns: u64) {
        self.record.lock().unwrap().io_ns = io_ns;
        self.record.lock().unwrap().final_floor = floor;
    }
    pub fn compare(&self, result: &kosha_core::SearchResult, version: u64, refill: usize) {
        static REFS: OnceLock<Mutex<BTreeMap<usize, Reference>>> = OnceLock::new();
        let mut r = self.record.lock().unwrap();
        let mut current = std::mem::take(&mut r.reference);
        current.refill = refill;
        current.results = result
            .results
            .iter()
            .map(|d| (d.doc_id.clone(), d.score.to_bits()))
            .collect();
        let mut refs = REFS.get_or_init(Default::default).lock().unwrap();
        let mut ids = 0;
        let mut bits = 0;
        let mut first = None;
        let mut ulps = 0;
        let planned: usize = current.plan.iter().map(|p| p.1.len()).sum();
        let mut mismatch = false;
        if self.arm == b'R' {
            refs.insert(self.q, current);
        } else if self.arm != b'X' {
            if let Some(a) = refs.get(&self.q) {
                mismatch = a.plan != current.plan
                    || a.version != current.version
                    || a.refill != current.refill
                    || version != current.version
                    || current.results.len() != 60
                    || a.results.len() != 60;
                for (i, (x, y)) in a.results.iter().zip(&current.results).enumerate() {
                    if x != y {
                        first.get_or_insert(i + 1);
                    }
                    ids += usize::from(x.0 != y.0);
                    bits += usize::from(x.1 != y.1);
                    let key = |b: u64| if b >> 63 == 1 { !b } else { b | (1 << 63) };
                    ulps = ulps.max(key(x.1).abs_diff(key(y.1)));
                }
            } else {
                mismatch = true;
            }
        }
        drop(refs);
        let mut report = json!({"q":self.q,"arm":self.arm,"layout":self.layout,"profile":self.profile,
          "version":version,"planned":planned,"id_mismatch":ids,"score_mismatch":bits,"first":first,
          "ulp":ulps,"plan_mismatch":mismatch,"evictions":vector_postings_cache_stats().evictions,
          "exact_kth":result.results.get(59).map(|r|r.score),"final_floor":r.final_floor});
        if self.profile {
            let events = &r.events;
            if let (Some(&(n, initial)), Some(end)) = (events.first(), r.final_floor) {
                let at = |p: f64| {
                    events
                        .iter()
                        .find(|(_, s)| end - s <= (1. - p) * (end - initial).max(0.))
                        .map(|e| e.0)
                };
                report["threshold"] = json!({"updates":events.len(),"initial":initial,"first":n,"p90":at(0.90),"p99":at(0.99)});
            }
            r.local.sort_by(f64::total_cmp);
            report["local_median"] = json!(r.local.get(r.local.len() / 2));
            if let Some(end) = r.final_floor {
                let observations = std::mem::take(&mut r.oracle);
                if !observations.is_empty() {
                    report["oracle"] = evaluate(observations, end, &mut r.work);
                }
            }
        }
        report["io_ns"] = json!(r.io_ns);
        report["work"] = json!(r.work);
        eprintln!("pruning_replay {report}");
    }
}

fn evaluate(samples: Vec<Observation>, floor: f64, w: &mut Work) -> Value {
    let mut gaps = Vec::new();
    let mut max_post = f64::NEG_INFINITY;
    let mut max_group = f64::NEG_INFINITY;
    let mut max_actual = f64::NEG_INFINITY;
    for s in samples {
        let post = s.upper < floor;
        let old = s.original.is_some_and(|u| u < floor);
        w.oracle_postings += usize::from(post);
        w.old_postings += usize::from(old);
        if s.upper.is_finite() {
            max_post = max_post.max(s.upper);
        }
        w.observed_postings += usize::from(s.groups.iter().all(|g| g.observed < floor));
        for g in s.groups {
            if old {
                w.old_int += g.dots;
            }
            if post || g.upper < floor {
                w.oracle_blocks += usize::from(!post);
                w.oracle_int += g.dots;
                w.oracle_float += g.scores;
                w.oracle_rows += g.rows;
            }
            if g.observed < floor {
                w.observed_blocks += 1;
                w.observed_int += g.dots;
                w.observed_float += g.scores;
            }
            if g.upper.is_finite() {
                max_group = max_group.max(g.upper);
            }
            if g.observed.is_finite() && g.upper.is_finite() {
                max_actual = max_actual.max(g.observed);
                gaps.push(g.upper - g.observed);
            }
        }
    }
    gaps.sort_by(f64::total_cmp);
    json!({"max_post":max_post,"max_group":max_group,"max_observed":max_actual,
        "median_gap":gaps.get(gaps.len()/2),"minimum_gap":gaps.first(),"nonempty":gaps.len()})
}

// Each cached object belongs to exactly one immutable posting. Share a
// residual table across calibration layouts, never a query or a filter.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Geometry {
    distances: Box<[f32]>,
    frontier: Box<[(f32, f32)]>,
    layouts: Box<[OnceLock<Layout>; 12]>,
}
#[derive(Debug, Clone, PartialEq)]
struct Layout {
    order: Box<[u32]>,
    groups: Box<[Group]>,
}
#[derive(Debug, Clone, PartialEq)]
struct Group {
    start: usize,
    end: usize,
    radial: f32,
    scale: f32,
    anchor: block_pruning::Block,
}
struct Payload<'a> {
    dim: usize,
    ids: &'a [u32],
    codes: &'a [i8],
    scales: &'a [f32],
}
impl Payload<'_> {
    fn row(&self, i: usize) -> &[i8] {
        &self.codes[i * self.dim..(i + 1) * self.dim]
    }
}
impl Geometry {
    fn build(p: &Payload<'_>, center: &[f32]) -> Option<Self> {
        if p.ids.is_empty()
            || center.len() != p.dim
            || p.ids.len() > u32::MAX as usize
            || !(0.0..=4.).contains(&center.iter().map(|&v| f64::from(v).powi(2)).sum::<f64>())
        {
            return None;
        }
        let mut distances = Vec::with_capacity(p.ids.len());
        for (i, &scale) in p.scales.iter().enumerate() {
            if !(0.0..=1.).contains(&scale) {
                return None;
            }
            let sq = p
                .row(i)
                .iter()
                .zip(center)
                .map(|(&x, &c)| (f64::from(scale) * f64::from(x) - f64::from(c)).powi(2))
                .sum::<f64>();
            // Wider postings use a larger norm allowance than #1077.
            if !(0.0..=4.).contains(&sq) {
                return None;
            }
            distances.push(sq.sqrt() as f32);
        }
        // Pareto frontier of distance and scale. Maximize the *sum* for
        // the same row rather than charging every row the worst scale.
        let mut pairs = distances
            .iter()
            .copied()
            .zip(p.scales.iter().copied())
            .collect::<Vec<_>>();
        pairs.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(b.1.total_cmp(&a.1)));
        let mut max = -1.;
        pairs.retain(|&(_, s)| {
            if s > max {
                max = s;
                true
            } else {
                false
            }
        });
        Some(Self {
            distances: distances.into_boxed_slice(),
            frontier: pairs.into_boxed_slice(),
            layouts: Box::default(),
        })
    }
    fn whole(&self, c: f64, norm: f64, e: f32) -> f64 {
        self.frontier
            .iter()
            .map(|&(d, s)| upper(c, norm, d, s, e))
            .fold(f64::NEG_INFINITY, f64::max)
    }
    fn bytes(&self) -> usize {
        size_of_val(&*self.distances) + size_of_val(&*self.frontier) + size_of_val(&*self.layouts)
    }
}

fn upper(center: f64, norm: f64, radius: f32, scale: f32, e: f32) -> f64 {
    if !center.is_finite() || !radius.is_finite() || !e.is_finite() || e < 0. {
        return f64::INFINITY;
    }
    // See docs/research/certified-hierarchical-pruning.md. Both computed
    // dots, radius rounding and distance reduction are covered by 0.003.
    center + norm * f64::from(radius) + 0.003 + f64::from(scale * e)
}

// Balanced kd partition on decoded coordinates. The sampled dimensions
// choose only the permutation. Every certificate still uses all dimensions.
fn partition(p: &Payload<'_>, order: &mut [u32], width: usize, depth: usize) {
    if order.len() <= width {
        return;
    }
    let coord = |i: u32, j: usize| p.row(i as usize)[j] as f32 * p.scales[i as usize];
    let axis = (0..12)
        .map(|j| (depth * 137 + j * 79) % p.dim)
        .max_by(|&a, &b| {
            let span = |axis| {
                order
                    .iter()
                    .map(|&i| coord(i, axis))
                    .fold((f32::INFINITY, f32::NEG_INFINITY), |(lo, hi), x| {
                        (lo.min(x), hi.max(x))
                    })
            };
            let (x, y) = span(a);
            let (u, v) = span(b);
            (y - x).total_cmp(&(v - u))
        })
        .unwrap();
    let mid = order.len().div_ceil(width) / 2 * width;
    order.select_nth_unstable_by(mid, |&a, &b| {
        coord(a, axis).total_cmp(&coord(b, axis)).then(a.cmp(&b))
    });
    let (l, r) = order.split_at_mut(mid);
    partition(p, l, width, depth + 1);
    partition(p, r, width, depth + 1);
}

impl Layout {
    fn build(p: &Payload<'_>, geo: &Geometry, index: usize) -> Self {
        let width = 8 << (index % 3);
        let mut order = (0..p.ids.len() as u32).collect::<Vec<_>>();
        let mut split = order.len();
        match index / 3 {
            1 | 2 => {
                order.sort_by(|&a, &b| {
                    geo.distances[a as usize].total_cmp(&geo.distances[b as usize])
                });
                if index / 3 == 2 {
                    split -= order.len() / 8;
                    order[..split].sort_unstable();
                }
            }
            3 => partition(p, &mut order, width, 0),
            _ => {}
        }
        let mut groups = Vec::new();
        let mut codes = Vec::with_capacity(width * p.dim);
        let mut scales = Vec::with_capacity(width);
        for (from, to) in [(0, split), (split, order.len())] {
            for start in (from..to).step_by(width) {
                let end = (start + width).min(to);
                let mut radial = 0.0f32;
                codes.clear();
                scales.clear();
                for &i in &order[start..end] {
                    let i = i as usize;
                    codes.extend_from_slice(p.row(i));
                    scales.push(p.scales[i]);
                    radial = radial.max(geo.distances[i]);
                }
                let scale = scales.iter().copied().fold(0., f32::max);
                let anchor = block_pruning::Block::measure_i8(&codes, p.dim, &scales);
                groups.push(Group {
                    start,
                    end,
                    radial,
                    scale,
                    anchor,
                });
            }
        }
        Self {
            order: order.into_boxed_slice(),
            groups: groups.into_boxed_slice(),
        }
    }
    fn bytes(&self) -> usize {
        size_of_val(&*self.order) + size_of_val(&*self.groups)
    }
}

#[derive(Default)]
pub(super) struct Decision {
    mask: Vec<bool>,
    pub(super) raised: Option<f64>,
}
impl Decision {
    pub(super) fn skipped(&self, i: usize) -> bool {
        !self.mask.is_empty() && self.mask[i]
    }
}
#[derive(Clone, Copy)]
pub(super) struct Context<'a> {
    g: &'a KnnGlobalFloor,
    t: &'a Trial,
    prefix: bool,
    pinned: bool,
    lists: usize,
    local: Option<f64>,
    norm: Option<f64>,
}
pub(super) struct Run<'a> {
    pub(super) context: Context<'a>,
    heap: BinaryHeap<LowerBound>,
    work: Work,
    samples: Vec<Observation>,
}
impl Drop for Run<'_> {
    fn drop(&mut self) {
        let mut r = self.context.t.record.lock().unwrap();
        r.work.add(&self.work);
        r.oracle.append(&mut self.samples);
    }
}
impl<'a> Run<'a> {
    pub(super) fn prefix(g: &'a KnnGlobalFloor, lists: usize, pinned: bool) -> Self {
        Self::new(Context {
            g,
            t: g.trial.as_ref().unwrap(),
            prefix: true,
            pinned,
            lists,
            local: None,
            norm: None,
        })
    }
    pub(super) fn new(context: Context<'a>) -> Self {
        Self {
            context,
            heap: BinaryHeap::new(),
            work: Work::default(),
            samples: Vec::new(),
        }
    }
    pub(super) fn lookup(&mut self, clock: &Option<Instant>) {
        if self.context.t.profile {
            if let Some(c) = clock {
                self.work.lookup_ns += c.elapsed().as_nanos() as usize;
            }
        }
    }
    pub(super) fn suffix(&mut self, floor: Option<f64>, unit: &[f32]) {
        self.context.prefix = false;
        self.context.local = floor;
        let sq = kosha_vector_spfresh::dot(unit, unit);
        if (0.0..=2.).contains(&sq) {
            self.context.norm = Some(f64::from(sq).sqrt() * 1.001 + 1e-12);
        }
        if let Some(f) = floor.filter(|_| self.context.t.profile) {
            self.context.t.record.lock().unwrap().local.push(f);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn scan(
        &mut self,
        hit: &VectorPosting,
        centroid: &[f32],
        radius: f32,
        probe: &ProbeQuery<'_>,
        accept: Option<KnnAccept<'_>>,
        screen: Option<&i8_screen::Screen>,
        adaptive: Option<f64>,
        stats: &mut KnnScanStats,
        similarity: impl Fn(&[f32]) -> f32,
        mut emit: impl FnMut(u32, f32, f32),
    ) {
        let VectorPosting::I8 {
            dim,
            ids,
            codes,
            scales,
            envelope,
            ..
        } = hit
        else {
            unreachable!()
        };
        let p = Payload {
            dim: *dim,
            ids,
            codes,
            scales,
        };
        let ctx = self.context;
        let t = ctx.t;
        let mut clock = t.profile.then(Instant::now);
        let w = &mut self.work;
        w.planned += 1;
        w.available += ids.len();
        let mut decision = Decision::default();
        let mut skip = false;
        let online = t.online() && ctx.local.is_some();
        let mut floor = ctx.local.unwrap_or(f64::NEG_INFINITY);
        if online {
            let shared = ctx.g.snapshot();
            floor = floor.max(shared);
            decision.raised = Some(floor);
            w.sync_ns += lap_nanos(&mut clock) as usize;
        }
        let error = probe.i8_error_per_scale;
        let mut center = None;
        let mut center_score = || *center.get_or_insert_with(|| similarity(centroid));
        if screen.is_some() {
            w.screen_rows += ids.len();
        }
        let gate = (0.0..0.5).contains(&radius);
        if floor.is_finite()
            && (adaptive.is_some() || online || matches!(t.arm, b'B' | b'C' | b'E' | b'F'))
        {
            w.eligible += 1;
        }
        if gate
            && adaptive.is_some_and(|f| {
                adaptive_probes::below_floor(hit, centroid, radius, center_score(), error, f)
            })
        {
            w.local_skips += 1;
            skip = true;
        } else if online
            && gate
            && adaptive_probes::below_floor(hit, centroid, radius, center_score(), error, floor)
        {
            w.global_skips += 1;
            skip = true;
        } else if !floor.is_finite() {
            if ctx.lists < 2 * KNN_PARALLEL_MIN_POSTINGS {
                w.insufficient_postings += 1;
            } else if ctx.prefix {
                w.no_valid_floor += 1;
            } else {
                w.insufficient_prefix_hits += 1;
            }
        } else if let Some(norm) = ctx.norm.filter(|_| error.is_finite() && error >= 0.) {
            let extra = matches!(t.arm, b'B' | b'C' | b'E' | b'F');
            let baseline = adaptive.is_some() || online;
            let mut upper_bound = None;
            if extra {
                let c = center_score();

                let geometry = envelope.geometry.get_or_init(|| {
                    let build = Instant::now();
                    let g = Geometry::build(&p, centroid);
                    w.geometry_bytes += g.as_ref().map_or(0, Geometry::bytes);
                    w.geometry_ns += build.elapsed().as_nanos() as usize;
                    w.build_ns += build.elapsed().as_nanos() as usize;
                    w.build_payload += codes.len();
                    w.build_bytes += g.as_ref().map_or(0, Geometry::bytes);
                    g
                });
                if let Some(geo) = geometry {
                    let c64 = f64::from(c);
                    let tight = geo.whole(c64, norm, error);
                    w.metadata_bytes += size_of_val(&*geo.frontier);
                    upper_bound = Some(tight);
                    if matches!(t.arm, b'C' | b'F') && tight < floor {
                        w.geometric_skips += 1;
                        skip = true;
                    } else if t.arm != b'C' {
                        let layout = geo.layouts[t.layout].get_or_init(|| {
                            let build = Instant::now();
                            let l = Layout::build(&p, geo, t.layout);
                            w.layout_bytes += l.bytes();
                            w.layout_ns += build.elapsed().as_nanos() as usize;
                            w.build_bytes += l.bytes();
                            w.build_payload += codes.len();
                            w.build_ns += build.elapsed().as_nanos() as usize;
                            l
                        });
                        let mut observation = Observation {
                            upper: tight,
                            ..Default::default()
                        };
                        if t.arm == b'B' && gate {
                            observation.original = adaptive_probes::margin(hit, centroid, error)
                                .map(|m| c64 + m.max((2. * f64::from(radius)).sqrt()));
                        }
                        let mut group_clock = t.profile.then(Instant::now);
                        groups(
                            &p,
                            layout,
                            probe,
                            accept,
                            screen,
                            c64,
                            norm,
                            floor,
                            t.arm,
                            &mut decision,
                            stats,
                            w,
                            &mut observation,
                        );
                        if t.arm == b'B' {
                            w.scan_ns += lap_nanos(&mut group_clock) as usize;
                            self.samples.push(observation);
                        }
                    }
                }
            }
            if !skip && t.profile {
                if !extra && !baseline {
                    if !ctx.pinned {
                        w.insufficient_cache_pins += 1;
                    } else {
                        w.radius_gate_failed += 1;
                    }
                } else if !extra && !gate {
                    w.radius_gate_failed += 1;
                } else if extra && upper_bound.is_none() {
                    w.invalid_bound += 1;
                } else if f64::from(center_score()) >= floor {
                    w.centroid_above_floor += 1;
                } else if !extra
                    && !adaptive_probes::can_check(floor - f64::from(center_score()), radius)
                {
                    w.radius_gate_failed += 1;
                } else if upper_bound.is_some_and(|u| u >= floor)
                    && envelope
                        .geometry
                        .get()
                        .and_then(Option::as_ref)
                        .is_some_and(|g| g.whole(f64::from(center_score()), norm, 0.) < floor)
                {
                    w.quantization_error_too_large += 1;
                } else {
                    w.geometric_bound_too_loose += 1;
                }
            }
        } else {
            w.invalid_bound += 1;
        }
        w.posting_centers += usize::from(center.is_some());
        w.bound_ns += lap_nanos(&mut clock) as usize;
        if skip {
            stats.bound_skips += 1;
            w.posting_rows += ids.len();
        } else {
            let before = (stats.work.rows, stats.block_checks, stats.block_skips);
            let pruning = RowPruning {
                screen,
                blocks: if t.arm == b'T' && online {
                    ctx.norm.map(|norm| block_pruning::Cutoff { norm, floor })
                } else {
                    None
                },
                stats,
                decision: Some(&decision),
            };
            let k = ctx.g.depth();
            let heap = &mut self.heap;
            hit.for_each_similarity(
                accept,
                similarity,
                probe,
                centroid,
                pruning,
                |id, sim, err| {
                    if online {
                        let v = f64::from(sim) - f64::from(err);
                        if v.is_finite() && err >= 0. && v > floor {
                            if heap.len() < k {
                                heap.push(LowerBound(v));
                            } else if let Some(mut worst) = heap.peek_mut() {
                                if v > worst.0 {
                                    *worst = LowerBound(v);
                                }
                            }
                        }
                    }
                    emit(id, sim, err);
                },
            );
            if t.arm == b'T' {
                w.blocks += stats.block_checks - before.1;
                w.block_skips += stats.block_skips - before.2;
                w.block_rows += ids.len() - (stats.work.rows - before.0);
            }
            if online && heap.len() == k {
                let v = heap.peek().unwrap().0;
                if v > floor {
                    self.context.local = Some(v);
                    w.local_updates += 1;
                }
            }
            stats.postings_cached += 1;
            w.scan_ns += lap_nanos(&mut clock) as usize;
        }
        if t.profile {
            t.completed.fetch_add(1, Relaxed);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn groups(
    p: &Payload<'_>,
    layout: &Layout,
    probe: &ProbeQuery<'_>,
    accept: Option<KnnAccept<'_>>,
    screen: Option<&i8_screen::Screen>,
    c: f64,
    norm: f64,
    floor: f64,
    arm: u8,
    decision: &mut Decision,
    stats: &mut KnnScanStats,
    w: &mut Work,
    obs: &mut Observation,
) {
    let error = probe.i8_error_per_scale;
    for g in &layout.groups {
        w.blocks += 1;
        w.block_rows_tested += g.end - g.start;
        w.metadata_bytes += size_of::<Group>();
        let members = &layout.order[g.start..g.end];
        let mut bound = upper(c, norm, g.radial, g.scale, error);
        // A cheap radial certificate can dispose of a group without even
        // touching a representative. Count every other witness explicitly.
        if (bound >= floor || arm == b'B') && g.anchor.radius.is_finite() {
            let i = members[0] as usize;
            w.metadata_bytes += 4;
            w.center_dots += 1;
            let a = if let Some(s) = screen {
                s.upper(p.row(i), p.scales[i], &mut stats.work.block_int_dots)
            } else {
                stats.work.block_float_scores += 1;
                f64::from(
                    kosha_vector_spfresh::dot_i8(&probe.unit, p.row(i), p.scales[i]).clamp(-1., 1.),
                )
            };
            bound = bound.min(upper(a, norm, g.anchor.radius, g.anchor.scale, error));
        }
        stats.block_checks += 1;
        if arm == b'B' {
            let mut sample = GroupObservation {
                upper: bound,
                observed: f64::NEG_INFINITY,
                dots: 0,
                scores: 0,
                rows: 0,
            };
            for &i in members {
                let i = i as usize;
                if accept.is_some_and(|a| !a(p.ids[i])) {
                    continue;
                }
                let scale = p.scales[i];
                let err = scale * error;
                let skipped =
                    screen.is_some_and(|s| s.reject(p.row(i), scale, err, &mut sample.dots));
                let estimate =
                    kosha_vector_spfresh::dot_i8(&probe.unit, p.row(i), scale).clamp(-1., 1.);
                let u = f64::from(estimate) + f64::from(err);
                sample.observed = sample.observed.max(u);
                sample.scores += usize::from(!skipped);
                sample.rows += 1;
            }
            w.diagnostic_int += sample.dots;
            w.diagnostic_float += sample.rows;
            obs.groups.push(sample);
        } else if bound < floor {
            stats.block_skips += 1;
            w.block_skips += 1;
            w.block_rows += members.len();
            w.metadata_bytes += size_of_val(members);
            if decision.mask.is_empty() {
                decision.mask.resize(p.ids.len(), false);
            }
            for &i in members {
                decision.mask[i as usize] = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_vector_spfresh::{dot_i8, normalize_in_place};
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]
        #[test]
        fn bounds_cover_actual_row_upper(seed in any::<u32>(), n in 1usize..68, index in 0usize..12) {
            let dim=257;
            let mut q=(0..dim).map(|i|((seed.wrapping_add(i as u32)%173) as f32).sin()).collect::<Vec<_>>();
            normalize_in_place(&mut q);
            let mut center=q.clone();
            if seed%2==0 { center.reverse(); }
            let ids=(0..n as u32).collect::<Vec<_>>();
            let mut codes=(0..n*dim).map(|i|(i as u32).wrapping_mul(seed).rotate_left(11) as i8).collect::<Vec<_>>();
            codes[..dim].fill(i8::MIN);
            let scales=(0..n).map(|i|0.0002+(i%8) as f32*0.00002).collect::<Vec<_>>();
            let p=Payload{dim,ids:&ids,codes:&codes,scales:&scales};
            let geo=Geometry::build(&p,&center).unwrap();
            let norm=f64::from(kosha_vector_spfresh::dot(&q,&q)).sqrt()*1.001+1e-12;
            let err=i8_error_per_scale(&q);
            let c=f64::from(kosha_vector_spfresh::dot(&q,&center).clamp(-1.,1.));
            let layout=Layout::build(&p,&geo,index);
            let mut indices=Vec::new();
            for g in &layout.groups {
                let anchor=layout.order[g.start] as usize;
                let a=f64::from(dot_i8(&q,p.row(anchor),p.scales[anchor]).clamp(-1.,1.));
                for &i in &layout.order[g.start..g.end] {
                    indices.push(i);
                    let row=i as usize;
                    let exact=f64::from(dot_i8(&q,p.row(row),p.scales[row]).clamp(-1.,1.))+f64::from(p.scales[row]*err);
                    prop_assert!(geo.whole(c,norm,err)>=exact);
                    prop_assert!(upper(c,norm,g.radial,g.scale,err)>=exact);
                    prop_assert!(upper(a,norm,g.anchor.radius,g.anchor.scale,err)>=exact);
                }
            }
            indices.sort_unstable();
            prop_assert_eq!(indices,ids);
        }
    }

    #[test]
    fn invalid_envelopes_and_equal_oracle_bounds_keep_rows() {
        let p = Payload {
            dim: 256,
            ids: &[0],
            codes: &[127; 256],
            scales: &[f32::NAN],
        };
        assert!(Geometry::build(&p, &[0.; 256]).is_none());
        assert!(Geometry::build(&p, &[f32::NAN; 256]).is_none());
        let mut w = Work::default();
        let make = || Observation {
            original: Some(-0.2),
            upper: -0.2,
            groups: vec![GroupObservation {
                upper: -0.2,
                observed: -0.2,
                dots: 1,
                scores: 1,
                rows: 1,
            }],
        };
        evaluate(vec![make()], -0.2, &mut w);
        assert_eq!((w.old_int, w.oracle_int, w.observed_int), (0, 0, 0));
        evaluate(vec![make()], (-0.2f64).next_up(), &mut w);
        assert_eq!((w.old_int, w.oracle_int, w.observed_int), (1, 1, 1));
    }
}
