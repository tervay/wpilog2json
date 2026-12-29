//! Reads a wpilog on every core.
//!
//! A wpilog's records have no sync marks, so a thread can't simply start reading halfway through.
//! Instead, the log is cut into chunks of about `CHUNK` bytes, and each thread guesses where the first
//! record of its chunk starts: the first spot from which `PROBE` records in a row parse sensibly. Then
//! each chunk is walked from its guess, which finds its control records and where the next chunk's
//! first record starts. That end is checked against the next chunk's guess, in order, and a chunk
//! whose guess was wrong is walked again from the right spot. So guesses only affect speed.
//!
//! Replaying the control records in order gives the entries that are live at the start of each chunk,
//! after which every chunk can be decoded on its own. Results come back in chunk order.

use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::{Condvar, Mutex};

use crate::{
    Args, Event, Filter, Ids, Kind, Record, Records, SchemaScan, Stat, Summary, control, le,
    put_seconds, put_str, schema_name,
};

const CHUNK: usize = 256 << 10;
/// At most about this many chunks, since some state is kept per chunk and entry
const CHUNKS: usize = 2048;

/// The chunk size for a log of `len` bytes.
pub(super) fn chunk(len: usize) -> usize {
    CHUNK.max(len / CHUNKS)
}
const PROBE: usize = 16;

struct Chunk<'a> {
    /// Where the chunk's first record starts, or `usize::MAX` if no guess was found.
    start: usize,
    /// Where the next chunk's first record starts.
    end: usize,
    /// The log ends in this chunk, because its last record is cut off or the file ends.
    last: bool,
    /// Control records, with their positions.
    ctl: Vec<(usize, Event<'a>)>,
    /// The ids of the chunk's data records, as a bit set.
    ids: Vec<u64>,
}

impl Chunk<'_> {
    fn has(&self, id: u32) -> bool {
        self.ids
            .get(id as usize / 64)
            .is_some_and(|w| w >> (id % 64) & 1 != 0)
    }
}

/// Walks the records that start in `start..end`, with their positions. Returns where the walk
/// stopped, and whether it stopped because the log ended.
fn walk<'a>(
    buf: &'a [u8],
    start: usize,
    end: usize,
    mut f: impl FnMut(usize, Record<'a>),
) -> (usize, bool) {
    let mut records = Records { buf, pos: start };
    while records.pos < end {
        let pos = records.pos;
        match records.next() {
            Some(r) => f(pos, r),
            None => return (pos, true),
        }
    }
    (records.pos, false)
}

/// What a chunk's walk gathers per entry, before it knows which entries are live at its start.
struct Slots<A> {
    /// For ids whose records come before any control record for them in the chunk.
    inherited: Vec<(u32, A)>,
    /// For the entries started in the chunk, in order.
    started: Vec<A>,
}

/// Walks a chunk for its control records and ids. With `TRACK`, also calls `add` with each data
/// record, the slot of its entry and its position.
fn scan<'a, A: Default, const TRACK: bool>(
    buf: &'a [u8],
    start: usize,
    end: usize,
    add: &impl Fn(&mut A, usize, &Record<'a>),
) -> (Chunk<'a>, Slots<A>) {
    // Slot numbers in `local`: started entries count up from 0, inherited ids down from `DEAD`
    const DEAD: u32 = u32::MAX;
    let (mut ctl, mut ids) = (Vec::new(), Vec::new());
    let (mut local, mut slots) = (
        Ids::<u32>::default(),
        Slots {
            inherited: Vec::new(),
            started: Vec::new(),
        },
    );
    let (end, last) = walk(buf, start, end, |pos, r| {
        if r.entry != 0 {
            let word = r.entry as usize / 64;
            if word >= ids.len() {
                ids.resize(word + 1, 0);
            }
            ids[word] |= 1 << (r.entry % 64);
            if TRACK {
                let slot = match local.get(&r.entry) {
                    Some(&DEAD) => return,
                    Some(&slot) => slot,
                    None => {
                        slots.inherited.push((r.entry, A::default()));
                        let slot = DEAD - slots.inherited.len() as u32;
                        local.insert(r.entry, slot);
                        slot
                    }
                };
                let a = match slot >= DEAD - slots.inherited.len() as u32 {
                    true => &mut slots.inherited[(DEAD - 1 - slot) as usize].1,
                    false => &mut slots.started[slot as usize],
                };
                add(a, pos, &r);
            }
        } else if let Some(e) = control(r.data) {
            if TRACK {
                match e {
                    Event::Start(id, ..) => {
                        local.insert(id, slots.started.len() as u32);
                        slots.started.push(A::default());
                    }
                    Event::Finish(id) => local.insert(id, DEAD),
                    _ => {}
                }
            }
            ctl.push((pos, e));
        }
    });
    let chunk = Chunk {
        start,
        end,
        last,
        ctl,
        ids,
    };
    (chunk, slots)
}

/// Whether records seem to start at `pos`: the next `PROBE` records fit in the log, have the header's
/// spare bit clear, come within `GAP` microseconds of each other, have ids below `IDS`, and their
/// control records parse. Records are logged in about time order, and writers number entries from 1
/// up, while a false start reads its time and id from arbitrary bytes.
fn plausible(buf: &[u8], pos: usize) -> bool {
    const GAP: u64 = 10_000_000;
    const IDS: u32 = 1 << 20;
    let mut records = Records { buf, pos };
    let mut previous = None;
    for _ in 0..PROBE {
        if buf.len() - records.pos < 4 {
            return true;
        }
        if buf[records.pos] & 0x80 != 0 {
            return false;
        }
        let Some(r) = records.next() else {
            return false;
        };
        // Some writers give control records time 0, so only data records' times are compared
        if r.entry == 0 {
            if control(r.data).is_none() {
                return false;
            }
            continue;
        }
        if r.entry >= IDS || previous.is_some_and(|t: i64| t.abs_diff(r.timestamp) > GAP) {
            return false;
        }
        previous = Some(r.timestamp);
    }
    true
}

pub(super) struct Plan<'a> {
    buf: &'a [u8],
    chunks: Vec<Chunk<'a>>,
    /// Each started entry's id, name and type, in log order.
    entries: Vec<(u32, &'a str, &'a str)>,
    /// For each chunk, the indexes in `entries` of the entries that are live at its start, by id.
    live: Vec<Ids<u32>>,
    /// For each chunk, how many entries were started before it.
    base: Vec<u32>,
}

impl<'a> Plan<'a> {
    pub(super) fn new(buf: &'a [u8], chunk: usize) -> Plan<'a> {
        Plan::build::<(), false>(buf, chunk, &|_, _, _| {}, |_, _| {}).0
    }

    /// Plans the log, and with `TRACK`, folds its data records into a result per entry while doing
    /// so: `add` adds a record at a position, and `merge` adds the results of a later chunk.
    fn build<A: Default + Send, const TRACK: bool>(
        buf: &'a [u8],
        chunk: usize,
        add: &(impl Fn(&mut A, usize, &Record<'a>) + Sync),
        mut merge: impl FnMut(&mut A, A),
    ) -> (Plan<'a>, Vec<A>) {
        let first = 12 + le(&buf[8..12]) as usize;
        let n = buf.len().saturating_sub(first).div_ceil(chunk);
        let bound = |k: usize| (first + k * chunk).min(buf.len());
        let mut plan = Plan {
            buf,
            chunks: Vec::with_capacity(n),
            entries: Vec::new(),
            live: Vec::with_capacity(n),
            base: Vec::with_capacity(n),
        };
        let (mut live, mut results) = (Ids::default(), Vec::new());
        in_order(
            n,
            4 * threads(),
            |k| match k {
                0 => scan::<A, TRACK>(buf, first, bound(1), add),
                _ => match (bound(k)..bound(k + 1)).find(|&p| plausible(buf, p)) {
                    Some(start) => scan::<A, TRACK>(buf, start, bound(k + 1), add),
                    None => (
                        Chunk {
                            start: usize::MAX,
                            end: 0,
                            last: false,
                            ctl: Vec::new(),
                            ids: Vec::new(),
                        },
                        Slots {
                            inherited: Vec::new(),
                            started: Vec::new(),
                        },
                    ),
                },
            },
            |(mut c, mut slots)| {
                let k = plan.chunks.len();
                if let Some(previous) = plan.chunks.last() {
                    if previous.last {
                        return false;
                    }
                    if c.start != previous.end {
                        (c, slots) = scan::<A, TRACK>(buf, previous.end, bound(k + 1), add);
                    }
                }
                for (id, a) in slots.inherited {
                    if let Some(&e) = live.get(&id) {
                        merge(&mut results[e as usize], a);
                    }
                }
                plan.live.push(live.clone());
                let base = plan.entries.len();
                plan.base.push(base as u32);
                for (_, e) in &c.ctl {
                    match *e {
                        Event::Start(id, name, ty, _) => {
                            live.insert(id, plan.entries.len() as u32);
                            plan.entries.push((id, name, ty));
                            results.push(A::default());
                        }
                        Event::Finish(id) => live.remove(&id),
                        _ => {}
                    }
                }
                for (i, a) in slots.started.into_iter().enumerate() {
                    merge(&mut results[base + i], a);
                }
                plan.chunks.push(c);
                true
            },
        );
        (plan, results)
    }

    /// Calls `f` with each data record of chunk `k` whose entry is live, the entry's index and the
    /// record's position.
    fn records(&self, k: usize, mut f: impl FnMut(usize, usize, Record<'a>)) {
        let c = &self.chunks[k];
        let mut live = self.live[k].clone();
        let mut next = self.base[k];
        walk(self.buf, c.start, c.end, |pos, r| {
            if r.entry != 0 {
                if let Some(&e) = live.get(&r.entry) {
                    f(e as usize, pos, r);
                }
                return;
            }
            match control(r.data) {
                Some(Event::Start(id, ..)) => {
                    live.insert(id, next);
                    next += 1;
                }
                Some(Event::Finish(id)) => live.remove(&id),
                _ => {}
            }
        });
    }

    /// Like `records`, for chunks `span * k` up to `span * (k + 1)`.
    fn span_records(&self, span: usize, k: usize, mut f: impl FnMut(usize, usize, Record<'a>)) {
        for k in span * k..(span * (k + 1)).min(self.chunks.len()) {
            self.records(k, &mut f);
        }
    }

    /// Runs `produce` on each chunk in parallel, and `consume` on the results in chunk order, until it
    /// returns false. At most `window` results wait to be consumed.
    fn each<T: Send>(
        &self,
        window: usize,
        produce: impl Fn(usize) -> T + Sync,
        consume: impl FnMut(T) -> bool,
    ) {
        self.each_span(1, window, produce, consume)
    }

    /// Like `each`, for spans of `span` chunks.
    fn each_span<T: Send>(
        &self,
        span: usize,
        window: usize,
        produce: impl Fn(usize) -> T + Sync,
        consume: impl FnMut(T) -> bool,
    ) {
        in_order(self.chunks.len().div_ceil(span), window, produce, consume)
    }

    fn schemas(&self) -> SchemaScan {
        let mut scan = SchemaScan::default();
        let of: Vec<_> = self
            .entries
            .iter()
            .map(|(_, name, _)| schema_name(name))
            .collect();
        let ids: Vec<u32> = (self.entries.iter().zip(&of))
            .filter_map(|(&(id, ..), s)| s.map(|_| id))
            .collect();
        if of.iter().any(Option::is_some) {
            self.each(
                self.chunks.len(),
                |k| {
                    // Schemas are logged rarely, so most chunks hold none, which their ids show
                    let mut found = Vec::new();
                    if !ids.iter().any(|&id| self.chunks[k].has(id)) {
                        return found;
                    }
                    self.records(k, |e, _, r| {
                        if let Some(name) = of[e] {
                            found.push((name, r.data));
                        }
                    });
                    found
                },
                |found| {
                    for ((prefix, name), data) in found {
                        scan.add_schema(prefix, name, data);
                    }
                    true
                },
            );
        }
        scan
    }
}

fn threads() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// Runs `produce` on `0..n` in parallel, and `consume` on the results in order, until it returns
/// false. At most `window` results wait to be consumed.
fn in_order<T: Send>(
    n: usize,
    window: usize,
    produce: impl Fn(usize) -> T + Sync,
    mut consume: impl FnMut(T) -> bool,
) {
    struct State<T> {
        claimed: usize,
        consumed: usize,
        stop: bool,
        done: Vec<Option<T>>,
    }
    let state = Mutex::new(State {
        claimed: 0,
        consumed: 0,
        stop: false,
        done: (0..n).map(|_| None).collect(),
    });
    let (space, ready) = (Condvar::new(), Condvar::new());
    let window = window.max(1);
    // If a worker panics, stop the rest and the consumer, so the panic reaches the caller.
    struct Stop<'s, T>(&'s Mutex<State<T>>, &'s Condvar, &'s Condvar);
    impl<T> Drop for Stop<'_, T> {
        fn drop(&mut self) {
            if std::thread::panicking() {
                self.0.lock().unwrap_or_else(|e| e.into_inner()).stop = true;
                self.1.notify_all();
                self.2.notify_all();
            }
        }
    }
    std::thread::scope(|s| {
        // A thread per few items at most, since starting threads costs more than a small log's work
        for _ in 0..threads().min(n.div_ceil(4)) {
            s.spawn(|| {
                let _stop = Stop(&state, &space, &ready);
                loop {
                    let k = {
                        let mut st = state.lock().unwrap();
                        while !st.stop && st.claimed < n && st.claimed >= st.consumed + window {
                            st = space.wait(st).unwrap();
                        }
                        if st.stop || st.claimed >= n {
                            return;
                        }
                        st.claimed += 1;
                        st.claimed - 1
                    };
                    let t = produce(k);
                    let mut st = state.lock().unwrap();
                    st.done[k] = Some(t);
                    // Only the result the consumer needs next is worth waking it for
                    if k == st.consumed {
                        ready.notify_one();
                    }
                }
            });
        }
        for k in 0..n {
            let t = {
                let mut st = state.lock().unwrap();
                loop {
                    if let Some(t) = st.done[k].take() {
                        st.consumed = k + 1;
                        break Some(t);
                    }
                    if st.stop {
                        break None;
                    }
                    st = ready.wait(st).unwrap();
                }
            };
            // Waking workers costs more than small results' work, so they are woken in batches,
            // once half the window is free
            if (k + 1) % window.div_ceil(2) == 0 {
                space.notify_all();
            }
            if !t.is_some_and(&mut consume) {
                break;
            }
        }
        // Release the workers still waiting for a slot.
        state.lock().unwrap().stop = true;
        space.notify_all();
    });
}

/// An entry's record count, first and last time, and the position of its first record.
struct Span(u64, i64, i64, usize);

impl Default for Span {
    fn default() -> Self {
        Span(0, i64::MAX, i64::MIN, usize::MAX)
    }
}

impl Span {
    fn merge(&mut self, b: Span) {
        if b.0 > 0 {
            *self = Span(
                self.0 + b.0,
                self.1.min(b.1),
                self.2.max(b.2),
                self.3.min(b.3),
            );
        }
    }
}

pub(super) fn info(buf: &[u8], chunk: usize, filter: &Filter) -> Vec<Stat> {
    let add = |a: &mut Span, pos, r: &Record| {
        if a.0 == 0 {
            a.3 = pos;
        }
        a.0 += 1;
        a.1 = a.1.min(r.timestamp);
        a.2 = a.2.max(r.timestamp);
    };
    let (plan, spans) = Plan::build::<Span, true>(buf, chunk, &add, Span::merge);
    let (mut stats, mut index) = (Vec::<Stat>::new(), HashMap::<&str, usize>::new());
    // Each name's span. Its first record's position decides the type and metadata it shows.
    let mut named: Vec<Span> = Vec::new();
    for (&(_, name, _), span) in plan.entries.iter().zip(spans) {
        if filter.wants(name) {
            let i = *index.entry(name).or_insert_with(|| {
                stats.push(Stat {
                    name: name.to_string(),
                    ty: String::new(),
                    meta: String::new(),
                    count: 0,
                    first: i64::MAX,
                    last: i64::MIN,
                });
                named.push(Span::default());
                stats.len() - 1
            });
            named[i].merge(span);
        }
    }
    for (s, span) in stats.iter_mut().zip(&named) {
        (s.count, s.first, s.last) = (span.0, span.1, span.2);
    }
    let mut live = Ids::<usize>::default();
    for &(pos, ref e) in plan.chunks.iter().flat_map(|c| &c.ctl) {
        match *e {
            Event::Start(id, name, ty, meta) if filter.wants(name) => {
                let i = index[name];
                if pos < named[i].3 {
                    (stats[i].ty, stats[i].meta) = (ty.to_string(), meta.to_string());
                }
                live.insert(id, i);
            }
            Event::Start(id, ..) | Event::Finish(id) => live.remove(&id),
            Event::Metadata(id, meta) => {
                if let Some(&i) = live.get(&id)
                    && pos < named[i].3
                {
                    stats[i].meta = meta.to_string();
                }
            }
            Event::Data(_) => {}
        }
    }
    stats
}

/// Count, min, max and sum of numbers.
#[derive(Clone, Copy)]
struct Sum(u64, f64, f64, f64);

impl Default for Sum {
    fn default() -> Self {
        Sum(0, f64::INFINITY, f64::NEG_INFINITY, 0.0)
    }
}

impl Sum {
    fn add(&mut self, v: f64) {
        *self = Sum(self.0 + 1, self.1.min(v), self.2.max(v), self.3 + v);
    }

    fn merge(&mut self, b: Sum) {
        *self = Sum(self.0 + b.0, self.1.min(b.1), self.2.max(b.2), self.3 + b.3);
    }
}

pub(super) fn stats(buf: &[u8], chunk: usize, args: &Args) -> Vec<Summary> {
    const TYPES: [&str; 3] = ["int64", "float", "double"];
    // A chunk's walk doesn't know the types of the entries it inherits, so it sums each record as
    // every type its size fits.
    let windowed = args.start > f64::NEG_INFINITY || args.end < f64::INFINITY;
    let add = |a: &mut [Sum; 3], _, r: &Record| {
        if windowed && !(args.start..=args.end).contains(&(r.timestamp as f64 / 1e6)) {
            return;
        }
        let finite = |v: f64| v.is_finite().then_some(v);
        let (int, float, double) = match *r.data {
            [a, b, c, d] => (None, finite(f32::from_le_bytes([a, b, c, d]) as f64), None),
            [a, b, c, d, e, f, g, h] => {
                let bytes = [a, b, c, d, e, f, g, h];
                let double = finite(f64::from_le_bytes(bytes));
                (Some(i64::from_le_bytes(bytes) as f64), None, double)
            }
            _ => return,
        };
        for (sum, v) in a.iter_mut().zip([int, float, double]) {
            if let Some(v) = v {
                sum.add(v);
            }
        }
    };
    let merge = |a: &mut [Sum; 3], b: [Sum; 3]| {
        for (a, b) in a.iter_mut().zip(b) {
            a.merge(b);
        }
    };
    let (plan, sums) = Plan::build::<[Sum; 3], true>(buf, chunk, &add, merge);
    let (mut named, mut index) = (Vec::<(Summary, Sum)>::new(), HashMap::<&str, usize>::new());
    for (&(_, name, ty), sums) in plan.entries.iter().zip(sums) {
        let Some(t) = TYPES.iter().position(|&t| t == ty) else {
            continue;
        };
        if args.filter.wants(name) {
            let i = *index.entry(name).or_insert_with(|| {
                let summary = Summary {
                    name: name.to_string(),
                    count: 0,
                    min: f64::INFINITY,
                    max: f64::NEG_INFINITY,
                    sum: 0.0,
                };
                named.push((summary, Sum::default()));
                named.len() - 1
            });
            named[i].1.merge(sums[t]);
        }
    }
    named
        .into_iter()
        .map(|(s, Sum(count, min, max, sum))| Summary {
            count,
            min,
            max,
            sum,
            ..s
        })
        .collect()
}

/// A record's time, position and data.
type Latest<'a> = Option<(i64, usize, &'a [u8])>;

pub(super) fn snapshot<'a>(
    buf: &'a [u8],
    chunk: usize,
    filter: &Filter,
    at: f64,
    out: &mut impl Write,
) -> io::Result<()> {
    // Of records with the same time, the last one in the log wins
    let add = |a: &mut Latest<'a>, pos, r: &Record<'a>| {
        if r.timestamp as f64 / 1e6 <= at && !a.is_some_and(|(t, ..)| r.timestamp < t) {
            *a = Some((r.timestamp, pos, r.data));
        }
    };
    let merge = |a: &mut Latest<'a>, b: Latest<'a>| {
        if let Some(b) = b
            && !a.is_some_and(|a| b.0 < a.0)
        {
            *a = Some(b);
        }
    };
    let (plan, latest) = Plan::build::<Latest, true>(buf, chunk, &add, merge);
    let schemas = plan.schemas();
    let mut slots = HashMap::<&str, usize>::new();
    // Each name, and its latest record's time, position, data and entry type
    type Named<'a> = (&'a str, Option<(i64, usize, &'a [u8], &'a str)>);
    let mut named: Vec<Named> = Vec::new();
    for (&(_, name, ty), latest) in plan.entries.iter().zip(latest) {
        if !filter.wants(name) {
            continue;
        }
        let i = *slots.entry(name).or_insert_with(|| {
            named.push((name, None));
            named.len() - 1
        });
        // Entries that share a name are ordered by time, then by position in the log
        if let Some((t, pos, data)) = latest
            && !named[i]
                .1
                .as_ref()
                .is_some_and(|&(u, p, ..)| (t, pos) < (u, p))
        {
            named[i].1 = Some((t, pos, data, ty));
        }
    }
    let kinds: Vec<_> = named
        .iter()
        .map(|&(name, l)| l.map(|(.., ty)| Kind::new(ty, name, &schemas.scopes)))
        .collect();
    let latest = named
        .iter()
        .zip(&kinds)
        .filter_map(|(&(name, l), kind)| {
            let (t, _, data, _) = l?;
            Some((name, t, kind.as_ref()?, data))
        })
        .collect();
    crate::write_snapshot(latest, out)
}

pub(super) fn read(plan: &Plan, args: &Args, out: &mut impl Write) -> io::Result<()> {
    let schemas = plan.schemas();
    let heads: Vec<_> = plan
        .entries
        .iter()
        .map(|&(_, name, ty)| {
            args.filter.wants(name).then(|| {
                let mut head = b",\"name\":".to_vec();
                put_str(&mut head, name);
                head.extend_from_slice(b",\"value\":");
                (head, Kind::new(ty, name, &schemas.scopes))
            })
        })
        .collect();
    let inside = |ts: i64| {
        let t = ts as f64 / 1e6;
        args.start <= t && t <= args.end
    };
    let every = (args.every * 1e6) as i64;
    // --every prints few records, and its work in order is per span, so spans are longer
    let span = match every > 0 {
        true => (plan.chunks.len() / (8 * threads())).max(1),
        false => 1,
    };
    let lasts = match every > 0 {
        true => kept_before(plan, span, every, |e, t| heads[e].is_some() && inside(t)),
        false => Vec::new(),
    };
    let pool = Mutex::new(Vec::<Vec<u8>>::new());
    let (mut count, mut result) = (0u64, Ok(()));
    plan.each_span(
        span,
        2 * threads(),
        |k| {
            let mut buf = pool.lock().unwrap().pop().unwrap_or_default();
            let (mut stamp_ts, mut stamp, mut n) = (None, Vec::new(), 0u64);
            let mut put = |e: usize, r: Record| {
                let Some((head, kind)) = &heads[e] else {
                    return;
                };
                // Records often share a time, so its text is kept
                if stamp_ts != Some(r.timestamp) {
                    stamp.clear();
                    stamp.extend_from_slice(b"{\"t\":");
                    put_seconds(&mut stamp, r.timestamp);
                    stamp_ts = Some(r.timestamp);
                }
                buf.extend_from_slice(&stamp);
                buf.extend_from_slice(head);
                kind.put_or_hex(&mut buf, r.data);
                buf.extend_from_slice(b"}\n");
                n += 1;
            };
            match lasts.get(k) {
                Some(last) => {
                    let mut last = last.clone();
                    plan.span_records(span, k, |e, _, r| {
                        if heads[e].is_some()
                            && inside(r.timestamp)
                            && r.timestamp.saturating_sub(last[e]) >= every
                        {
                            last[e] = r.timestamp;
                            put(e, r);
                        }
                    });
                }
                None => plan.span_records(span, k, |e, _, r| {
                    if inside(r.timestamp) {
                        put(e, r);
                    }
                }),
            }
            (buf, n)
        },
        |(mut buf, n)| {
            let mut keep = buf.len();
            if args.limit > 0 && count + n >= args.limit {
                // Each record ends in the only raw newline it prints
                let ends = buf.iter().enumerate().filter(|&(_, &b)| b == b'\n');
                keep = ends
                    .map(|(i, _)| i + 1)
                    .nth((args.limit - count - 1) as usize)
                    .unwrap_or(keep);
            }
            count += n;
            result = out.write_all(&buf[..keep]);
            buf.clear();
            pool.lock().unwrap().push(buf);
            result.is_ok() && !(args.limit > 0 && count >= args.limit)
        },
    );
    result
}

/// For `read --every`: for each chunk, the time of each entry's last record kept before the chunk, or
/// `i64::MIN` if none. A record of entry `e` at time `t` is a candidate if `wanted(e, t)`, and is kept
/// if it comes at least `every` after its entry's last kept record.
///
/// Whether a record is kept depends on all records before it, but each chunk's work is mostly done in
/// parallel. Within a chunk, once a record is kept, the rest of its entry's records are decided. So for
/// each record that could be its entry's first kept one, a worker finds the time of the entry's last
/// kept record in the chunk. Then, in order, each chunk needs only a search per entry.
fn kept_before(
    plan: &Plan,
    span: usize,
    every: i64,
    wanted: impl Fn(usize, i64) -> bool + Sync,
) -> Vec<Vec<i64>> {
    struct Group {
        entry: usize,
        /// If the entry's candidate times in the span never go back, the first of them, and for each
        /// one, the last kept time if it is the first kept one. A first kept record comes at most
        /// `every` after the first time, if that is at or after the last kept time before the span.
        /// Otherwise all of them, in log order, and no last kept times.
        times: std::ops::Range<usize>,
        ends: std::ops::Range<usize>,
    }
    thread_local! {
        /// Each entry's candidate times in a span, kept to reuse their memory
        static FOUND: std::cell::RefCell<Vec<Vec<i64>>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    let n = plan.entries.len();
    let (mut lasts, mut last) = (Vec::new(), vec![i64::MIN; n]);
    plan.each_span(
        span,
        4 * threads(),
        |k| {
            FOUND.with_borrow_mut(|found| {
                found.resize_with(n, Vec::new);
                plan.span_records(span, k, |e, _, r| {
                    if wanted(e, r.timestamp) {
                        found[e].push(r.timestamp);
                    }
                });
                let (mut groups, mut times, mut ends) = (Vec::new(), Vec::new(), Vec::new());
                let (mut next, mut end) = (Vec::new(), Vec::new());
                for (entry, r) in found.iter_mut().enumerate() {
                    if r.is_empty() {
                        continue;
                    }
                    let (from, ends_from) = (times.len(), ends.len());
                    if r.is_sorted() {
                        // `next[i]` is the record kept after `r[i]`, if `r[i]` is kept
                        next.clear();
                        let mut j = 0;
                        for i in 0..r.len() {
                            j = j.max(i + 1);
                            while j < r.len() && r[j].saturating_sub(r[i]) < every {
                                j += 1;
                            }
                            next.push(j);
                        }
                        end.clear();
                        end.resize(r.len(), 0);
                        for i in (0..r.len()).rev() {
                            end[i] = if next[i] < r.len() {
                                end[next[i]]
                            } else {
                                r[i]
                            };
                        }
                        let first = r.partition_point(|&t| t.saturating_sub(r[0]) < every);
                        let candidates = (first + 1).min(r.len());
                        times.extend_from_slice(&r[..candidates]);
                        ends.extend_from_slice(&end[..candidates]);
                    } else {
                        times.extend_from_slice(r);
                    }
                    groups.push(Group {
                        entry,
                        times: from..times.len(),
                        ends: ends_from..ends.len(),
                    });
                    r.clear();
                }
                (times, groups, ends)
            })
        },
        |(times, groups, ends)| {
            let k = lasts.len();
            lasts.push(last.clone());
            for g in groups {
                let (r, l, ends) = (&times[g.times], &mut last[g.entry], &ends[g.ends]);
                let before = *l;
                let mut keep = |t: i64| {
                    if t.saturating_sub(*l) >= every {
                        *l = t;
                    }
                };
                match (ends.is_empty(), before <= r[0]) {
                    (false, true) => {
                        let first = r.partition_point(|&t| t.saturating_sub(before) < every);
                        if let Some(&end) = ends.get(first) {
                            keep(end);
                        }
                    }
                    (true, _) => r.iter().for_each(|&t| keep(t)),
                    // The entry's time went back since its last kept record, which the summary
                    // doesn't cover, so its records are read again
                    (false, false) => plan.span_records(span, k, |e, _, r| {
                        if e == g.entry && wanted(e, r.timestamp) {
                            keep(r.timestamp);
                        }
                    }),
                }
            }
            true
        },
    );
    lasts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cmd, Log, compile};

    /// Writes wpilog records with the narrowest header fields, as WPILib does.
    struct Writer(Vec<u8>);

    impl Writer {
        fn record(&mut self, entry: u32, t: u64, data: &[u8]) {
            let width = |v: u64, max: usize| (1..max).find(|&n| v >> (8 * n) == 0).unwrap_or(max);
            let (e, s, w) = (
                width(entry as u64, 4),
                width(data.len() as u64, 4),
                width(t, 8),
            );
            self.0
                .push(((e - 1) | ((s - 1) << 2) | ((w - 1) << 4)) as u8);
            self.0.extend(&entry.to_le_bytes()[..e]);
            self.0.extend(&(data.len() as u32).to_le_bytes()[..s]);
            self.0.extend(&t.to_le_bytes()[..w]);
            self.0.extend(data);
        }

        fn control(&mut self, kind: u8, id: u32, t: u64, strs: &[&str]) {
            let mut d = vec![kind];
            d.extend(id.to_le_bytes());
            for s in strs {
                d.extend((s.len() as u32).to_le_bytes());
                d.extend(s.as_bytes());
            }
            self.record(0, t, &d);
        }
    }

    /// A log that exercises what chunking could get wrong. `seed` varies it.
    fn log(seed: u64, truncate: bool) -> Vec<u8> {
        let mut rng = seed.wrapping_mul(0x9e3779b97f4a7c15) | 1;
        let mut next = move |n: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % n
        };
        let mut w = Writer(b"WPILOG\x00\x01\x03\x00\x00\x00abc".to_vec());
        let types = [
            "double",
            "int64",
            "string",
            "struct:Pt",
            "struct:Pt[]",
            "struct:Late",
            "boolean[]",
            "raw",
            "float",
        ];
        let schema = |w: &mut Writer, id: u32, name: &str, text: &str, t: u64| {
            w.control(0, id, t, &[name, "structschema", ""]);
            w.record(id, t, text.as_bytes());
        };
        schema(&mut w, 1, "/.schema/struct:Pt", "double x;int32 y", 1_000);
        // Over 255 entries, so some ids take two bytes
        let names = 300u32;
        let mut live: Vec<Option<&str>> = vec![None; names as usize + 2];
        for id in 2..names + 2 {
            let ty = types[next(types.len() as u64) as usize];
            let name = format!("/E{}", id % 280);
            w.control(
                0,
                id,
                if id % 2 == 0 { 0 } else { 1_000 },
                &[&name, ty, "{\"unit\":\"m\"}"],
            );
            live[id as usize] = Some(ty);
        }
        let (mut t, mut recent) = (1_000u64, Vec::<u8>::new());
        for i in 0..3_000 {
            // Equal times happen, and the clock passes 2^24 and 2^32 µs
            t += [0, 1, 20_000, 3_000_000][next(4) as usize] + if i == 1_500 { 1 << 32 } else { 0 };
            if i == 1_000 {
                schema(
                    &mut w,
                    names + 1,
                    "/.schema/struct:Late",
                    "float a;bool b",
                    t,
                );
            }
            // A few busy entries get a third of the records
            let busy = next(3) == 0;
            let id = 2 + next(if busy { 4 } else { names as u64 }) as u32;
            let v = next(1000) as i32 - 500;
            match (next(200), live[id as usize]) {
                (0, Some(_)) => {
                    w.control(1, id, t, &[]);
                    live[id as usize] = None;
                }
                (1, _) => {
                    // Reuses the id, sometimes without finishing it first
                    let ty = types[next(types.len() as u64) as usize];
                    w.control(0, id, t, &[&format!("/R{}", next(5)), ty, ""]);
                    live[id as usize] = Some(ty);
                }
                (2, _) => w.control(2, id, t, &[&format!("{{\"n\":{i}}}")]),
                // Records for finished entries are dropped
                (3..=60, None) => w.record(id, t, &(v as f64).to_le_bytes()),
                (_, Some(ty)) => {
                    let start = w.0.len();
                    let data: Vec<u8> = match ty {
                        "double" => (v as f64).to_le_bytes().to_vec(),
                        "float" => (v as f32).to_le_bytes().to_vec(),
                        "int64" => (v as i64).to_le_bytes().to_vec(),
                        "string" => "s\"\n".repeat(next(120) as usize).into_bytes(),
                        "struct:Pt" => {
                            [(v as f64).to_le_bytes().to_vec(), v.to_le_bytes().to_vec()].concat()
                        }
                        "struct:Pt[]" => vec![7; 12 * next(30) as usize],
                        "struct:Late" => [(v as f32).to_le_bytes().to_vec(), vec![1]].concat(),
                        "boolean[]" => vec![1; next(4) as usize],
                        // Copies of earlier records look like records, which tests guesses
                        _ => recent.clone(),
                    };
                    // Now and then a record's time goes back
                    let back = [0, 0, 0, 0, 0, 0, 0, 30_000_000][next(8) as usize].min(t);
                    w.record(id, t - back, &data);
                    recent = w.0[start.saturating_sub(next(600) as usize)..].to_vec();
                }
                _ => {}
            }
        }
        if truncate {
            w.0.truncate(w.0.len() - 3);
        }
        w.0
    }

    fn args(cmd: Cmd, flags: &[&str]) -> Args {
        let mut a = Args {
            cmd,
            file: Default::default(),
            filter: Filter::default(),
            start: f64::NEG_INFINITY,
            end: f64::INFINITY,
            every: 0.0,
            limit: 0,
            at: 0.0,
            owlet: false,
            redownload: false,
        };
        for f in flags.chunks(2) {
            match f[0] {
                "-e" => a.filter.include.push(compile(f[1])),
                "-x" => a.filter.exclude.push(compile(f[1])),
                "--start" => a.start = f[1].parse().unwrap(),
                "--end" => a.end = f[1].parse().unwrap(),
                "--every" => a.every = f[1].parse().unwrap(),
                "--limit" => a.limit = f[1].parse().unwrap(),
                "--at" => a.at = f[1].parse().unwrap(),
                _ => unreachable!(),
            }
        }
        a
    }

    /// Prints a command's output both ways: in one pass, and in parallel with `chunk`-byte chunks.
    fn both(log: &Log, cmd: Cmd, flags: &[&str], chunk: usize) -> (Vec<u8>, Vec<u8>) {
        let Log::Wpilog(buf) = log else {
            unreachable!()
        };
        let a = args(cmd, flags);
        let (mut one, mut par) = (Vec::new(), Vec::new());
        match cmd {
            Cmd::Info => {
                crate::info(log, "f", &a.filter, &mut one).unwrap();
                crate::write_info(log, "f", &info(buf, chunk, &a.filter), &mut par).unwrap();
            }
            Cmd::Stats => {
                crate::stats(log, &a, &mut one).unwrap();
                crate::write_stats(stats(buf, chunk, &a), &mut par).unwrap();
            }
            Cmd::Snapshot => {
                crate::snapshot(log, &a.filter, a.at, &mut one).unwrap();
                snapshot(buf, chunk, &a.filter, a.at, &mut par).unwrap();
            }
            Cmd::Read => {
                crate::read(log, &a, &mut one).unwrap();
                read(&Plan::new(buf, chunk), &a, &mut par).unwrap();
            }
            Cmd::Update => unreachable!(),
        }
        (one, par)
    }

    #[test]
    fn chunks_print_what_one_pass_prints() {
        let cases: &[(Cmd, &[&str])] = &[
            (Cmd::Info, &[]),
            (Cmd::Info, &["-e", "/E1*", "-x", "/E12*"]),
            (Cmd::Stats, &[]),
            (Cmd::Stats, &["--start", "100", "--end", "4000"]),
            (Cmd::Snapshot, &["--at", "10"]),
            (Cmd::Snapshot, &["--at", "2000"]),
            (Cmd::Snapshot, &["--at", "1e12"]),
            (Cmd::Read, &[]),
            (Cmd::Read, &["-e", "/R*", "--start", "100", "--end", "4400"]),
            (Cmd::Read, &["--every", "5"]),
            // Near the time between an entry's records, so what is kept depends on what came before
            (Cmd::Read, &["--every", "300"]),
            (Cmd::Read, &["--every", "1000", "-e", "/E1*"]),
            (Cmd::Read, &["--every", "0.00001", "--limit", "777"]),
            (Cmd::Read, &["--limit", "1"]),
            (Cmd::Read, &["--limit", "100000"]),
        ];
        let dir = std::env::temp_dir().join(format!("wpilog2json-par-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for (seed, truncate) in [(1, false), (2, true), (3, false)] {
            let path = dir.join(format!("{seed}.wpilog"));
            std::fs::write(&path, log(seed, truncate)).unwrap();
            let log = Log::open_wpilog(&path, path.display()).unwrap();
            for &(cmd, flags) in cases {
                for chunk in [29, 300, 4096, 1 << 30] {
                    let (one, par) = both(&log, cmd, flags, chunk);
                    assert!(one.len() > 1, "seed {seed}: {flags:?} printed nothing");
                    assert!(
                        one == par,
                        "seed {seed}, chunk {chunk}: {flags:?} differs\n{}\n---\n{}",
                        String::from_utf8_lossy(&one[..one.len().min(3000)]),
                        String::from_utf8_lossy(&par[..par.len().min(3000)]),
                    );
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
