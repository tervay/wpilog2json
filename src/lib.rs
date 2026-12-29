use std::collections::HashMap;
use std::ffi::OsString;
use std::hash::{BuildHasherDefault, Hasher};
use std::io::{self, ErrorKind, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc;

use serde_json::Value;

mod hoot;
mod owlet;
mod par;
pub mod remote;
pub mod update;

const SCHEMA_PREFIX: &str = "/.schema/struct:";
const HEX: &[u8; 16] = b"0123456789abcdef";
const MAX_DEPTH: usize = 64;

#[derive(Default)]
struct IdHasher(u64);

impl Hasher for IdHasher {
    fn write(&mut self, _: &[u8]) {
        unreachable!()
    }

    fn write_u32(&mut self, id: u32) {
        self.0 = (id as u64).wrapping_mul(0x9e3779b97f4a7c15);
    }

    fn write_u64(&mut self, id: u64) {
        self.0 = id.wrapping_mul(0x9e3779b97f4a7c15);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

type IdMap<V> = HashMap<u32, V, BuildHasherDefault<IdHasher>>;

/// Values by entry id. Writers number entries from 1 up, so small ids index a vector, which is
/// cheaper per record than hashing; larger ids fall back to a map.
#[derive(Clone)]
struct Ids<V> {
    dense: Vec<Option<V>>,
    sparse: IdMap<V>,
}

impl<V> Default for Ids<V> {
    fn default() -> Self {
        Ids {
            dense: Vec::new(),
            sparse: IdMap::default(),
        }
    }
}

impl<V> Ids<V> {
    const DENSE: u32 = 1 << 16;

    #[inline]
    fn get(&self, id: &u32) -> Option<&V> {
        match self.dense.get(*id as usize) {
            Some(v) => v.as_ref(),
            None if *id < Self::DENSE => None,
            None => self.sparse.get(id),
        }
    }

    #[inline]
    fn get_mut(&mut self, id: &u32) -> Option<&mut V> {
        match self.dense.get_mut(*id as usize) {
            Some(v) => v.as_mut(),
            None if *id < Self::DENSE => None,
            None => self.sparse.get_mut(id),
        }
    }

    fn insert(&mut self, id: u32, v: V) {
        if id >= Self::DENSE {
            self.sparse.insert(id, v);
            return;
        }
        if self.dense.len() <= id as usize {
            self.dense.resize_with(id as usize + 1, || None);
        }
        self.dense[id as usize] = Some(v);
    }

    fn remove(&mut self, id: &u32) {
        match self.dense.get_mut(*id as usize) {
            Some(v) => *v = None,
            None => {
                self.sparse.remove(id);
            }
        }
    }
}

fn le(bytes: &[u8]) -> u64 {
    match *bytes {
        [a, b, c, d, e, f, g, h] => u64::from_le_bytes([a, b, c, d, e, f, g, h]),
        [a, b, c, d] => u32::from_le_bytes([a, b, c, d]) as u64,
        _ => bytes.iter().rev().fold(0, |acc, &b| acc << 8 | b as u64),
    }
}

fn clamp(d: &[u8], pos: usize, len: usize) -> &[u8] {
    &d[pos.min(d.len())..pos.saturating_add(len).min(d.len())]
}

struct Record<'a> {
    entry: u32,
    timestamp: i64,
    data: &'a [u8],
}

struct Records<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Iterator for Records<'a> {
    type Item = Record<'a>;

    fn next(&mut self) -> Option<Record<'a>> {
        let buf = self.buf.get(self.pos..)?;
        if buf.len() < 4 {
            return None;
        }
        let h = buf[0] as usize;
        // Nearly every record has a 1-byte id and size and a 4-byte time, so that case goes first
        if h == 0x30
            && let Some(&[_, entry, size, a, b, c, d]) = buf.first_chunk::<7>()
        {
            let data = buf[7..].get(..size as usize)?;
            self.pos += 7 + size as usize;
            return Some(Record {
                entry: entry as u32,
                timestamp: u32::from_le_bytes([a, b, c, d]) as i64,
                data,
            });
        }
        let (e, s, t) = ((h & 3) + 1, (h >> 2 & 3) + 1, (h >> 4 & 7) + 1);
        let header = 1 + e + s + t;
        if buf.len() < header {
            return None;
        }
        let size = le(&buf[1 + e..1 + e + s]) as usize;
        let data = buf[header..].get(..size)?;
        self.pos += header + size;
        Some(Record {
            entry: le(&buf[1..1 + e]) as u32,
            timestamp: le(&buf[1 + e + s..header]) as i64,
            data,
        })
    }
}

fn map(path: &Path) -> Option<memmap2::Mmap> {
    unsafe { memmap2::Mmap::map(&std::fs::File::open(path).ok()?) }.ok()
}

fn map_wpilogxz(source: &[u8]) -> std::io::Result<memmap2::Mmap> {
    let mut decoder = lzma_rust2::XzReader::new(source, true);
    let mut file = tempfile::tempfile()?;
    std::io::copy(&mut decoder, &mut file)?;
    // This unnamed file has no other writers, and the mapping keeps its contents alive.
    unsafe { memmap2::Mmap::map(&file) }
}

fn wpilog_records(buf: &[u8]) -> Records<'_> {
    let start = 12 + le(&buf[8..12]) as usize;
    Records {
        buf,
        pos: if start > buf.len() { usize::MAX } else { start },
    }
}

enum Log {
    Wpilog(memmap2::Mmap),
    Hoot(hoot::Hoot),
}

impl Log {
    fn open_wpilog(path: &Path, shown: impl std::fmt::Display) -> Result<Log, String> {
        let invalid = || format!("{shown} is not a valid wpilog file");
        let mut buf = map(path).ok_or_else(invalid)?;
        if buf.starts_with(b"\xfd7zXZ\0")
            || path
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("wpilogxz"))
        {
            buf = map_wpilogxz(&buf).map_err(|e| format!("cannot decompress {shown}: {e}"))?;
        }
        let valid = buf.len() >= 12
            && &buf[..6] == b"WPILOG"
            && u16::from_le_bytes([buf[6], buf[7]]) >= 0x0100;
        valid.then_some(Log::Wpilog(buf)).ok_or_else(invalid)
    }

    fn extra_header(&self) -> String {
        match self {
            Log::Wpilog(buf) => String::from_utf8_lossy(
                buf[12..]
                    .get(..le(&buf[8..12]) as usize)
                    .unwrap_or_default(),
            )
            .into_owned(),
            Log::Hoot(h) => h.name().to_string(),
        }
    }

    /// Streams the log's entries and records. Borrowed data lives only until the callback returns.
    fn scan(&self, filter: &Filter, f: impl FnMut(Event<'_>) -> ControlFlow<()>) {
        self.scan_values(filter, true, f)
    }

    /// Like `scan`, for callers that use only records' entries and times: a hoot log's CAN device
    /// records then come with empty data, which skips decoding their fields.
    fn scan_times(&self, filter: &Filter, f: impl FnMut(Event<'_>) -> ControlFlow<()>) {
        self.scan_values(filter, false, f)
    }

    fn scan_values(
        &self,
        filter: &Filter,
        values: bool,
        mut f: impl FnMut(Event<'_>) -> ControlFlow<()>,
    ) {
        match self {
            Log::Wpilog(buf) => {
                for r in wpilog_records(buf) {
                    let event = match r.entry {
                        0 => match control(r.data) {
                            Some(e) => e,
                            None => continue,
                        },
                        _ => Event::Data(r),
                    };
                    if f(event).is_break() {
                        return;
                    }
                }
            }
            Log::Hoot(h) => h.scan(filter, values, f),
        }
    }
}

enum Event<'a> {
    Start(u32, &'a str, &'a str, &'a str),
    Finish(u32),
    Metadata(u32, &'a str),
    Data(Record<'a>),
}

fn read_str<'a>(buf: &mut &'a [u8]) -> Option<&'a str> {
    let len = le(buf.get(..4)?) as usize;
    let s = buf.get(4..4 + len)?;
    *buf = &buf[4 + len..];
    std::str::from_utf8(s).ok()
}

fn control(d: &[u8]) -> Option<Event<'_>> {
    let id = || le(&d[1..5]) as u32;
    let mut rest = d.get(5..).unwrap_or_default();
    match (d.first(), d.len()) {
        (Some(0), 17..) => Some(Event::Start(
            id(),
            read_str(&mut rest)?,
            read_str(&mut rest)?,
            read_str(&mut rest)?,
        )),
        (Some(1), 5) => Some(Event::Finish(id())),
        (Some(2), 9..) => Some(Event::Metadata(id(), read_str(&mut rest)?)),
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Prim {
    Bool,
    Char,
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    U64,
    F32,
    F64,
}

impl Prim {
    fn parse(ty: &str) -> Option<Prim> {
        Some(match ty {
            "bool" => Prim::Bool,
            "char" => Prim::Char,
            "int8" => Prim::I8,
            "uint8" => Prim::U8,
            "int16" => Prim::I16,
            "uint16" => Prim::U16,
            "int32" => Prim::I32,
            "uint32" => Prim::U32,
            "int64" => Prim::I64,
            "uint64" => Prim::U64,
            "float" | "float32" => Prim::F32,
            "double" | "float64" => Prim::F64,
            _ => return None,
        })
    }

    fn size(self) -> usize {
        match self {
            Prim::Bool | Prim::Char | Prim::I8 | Prim::U8 => 1,
            Prim::I16 | Prim::U16 => 2,
            Prim::I32 | Prim::U32 | Prim::F32 => 4,
            Prim::I64 | Prim::U64 | Prim::F64 => 8,
        }
    }

    fn signed(self) -> bool {
        matches!(
            self,
            Prim::Char | Prim::I8 | Prim::I16 | Prim::I32 | Prim::I64 | Prim::F32 | Prim::F64
        )
    }
}

struct Field {
    ty: String,
    prim: Option<Prim>,
    key: Vec<u8>,
    count: usize,
    bits: u64,
    enums: HashMap<i64, String>,
}

type Schemas = HashMap<String, Arc<Vec<Field>>>;

fn split_word(s: &str) -> (&str, &str) {
    s.split_at(
        s.find(|c: char| !(c.is_alphanumeric() || c == '_'))
            .unwrap_or(s.len()),
    )
}

fn split_digits(s: &str) -> (&str, &str) {
    s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()))
}

fn saturating(digits: &str) -> u64 {
    digits.parse().unwrap_or(u64::MAX)
}

fn parse_enum(body: &str) -> Result<HashMap<i64, String>, ()> {
    let mut enums = HashMap::new();
    for pair in body.split(',').filter(|p| !p.trim().is_empty()) {
        let [k, v] = pair.split('=').collect::<Vec<_>>()[..] else {
            return Err(());
        };
        enums.insert(v.trim().parse().map_err(|_| ())?, k.trim().to_string());
    }
    Ok(enums)
}

fn parse_decl(decl: &str) -> Result<Option<Field>, ()> {
    let s = decl.trim();
    let braced = s
        .strip_prefix("enum")
        .map(str::trim_start)
        .filter(|r| r.starts_with('{'));
    let (body, s) = match braced.or(s.starts_with('{').then_some(s)) {
        Some(r) => match r[1..].split_once('}') {
            Some((body, rest)) => (body, rest.trim_start()),
            None => return Ok(None),
        },
        None => ("", s),
    };
    let (ty, s) = split_word(s);
    let name_start = s.trim_start();
    if ty.is_empty() || name_start.len() == s.len() {
        return Ok(None);
    }
    let (name, s) = split_word(name_start);
    let s = s.trim_start();
    let (count, bits) = if name.is_empty() {
        return Ok(None);
    } else if s.is_empty() {
        (0, 0)
    } else if let Some(r) = s.strip_prefix('[') {
        let (digits, r) = split_digits(r.trim_start());
        if digits.is_empty() || r.trim_start() != "]" {
            return Ok(None);
        }
        (saturating(digits), 0)
    } else if let Some(r) = s.strip_prefix(':') {
        let (digits, r) = split_digits(r.trim_start());
        if digits.is_empty() || !r.is_empty() {
            return Ok(None);
        }
        (0, saturating(digits))
    } else {
        return Ok(None);
    };
    let mut key = Vec::new();
    put_str(&mut key, name);
    key.push(b':');
    Ok(Some(Field {
        ty: ty.to_string(),
        prim: Prim::parse(ty),
        key,
        count: count.try_into().unwrap_or(usize::MAX),
        bits,
        enums: parse_enum(body)?,
    }))
}

fn parse_schema(text: &str) -> Option<Vec<Field>> {
    text.split(';')
        .filter_map(|d| parse_decl(d).transpose())
        .collect::<Result<_, _>>()
        .ok()
}

/// Struct schemas by entry-name prefix. A wpilog is scanned for them up front. A hoot log is too big to
/// decode twice, but its decoder starts struct entries only after their schemas, so they are collected
/// as the main scan streams past.
#[derive(Default)]
struct SchemaScan {
    streaming: bool,
    ids: Ids<(String, String)>,
    scopes: Vec<(String, Schemas)>,
}

impl SchemaScan {
    fn new(log: &Log) -> SchemaScan {
        let mut scan = SchemaScan::default();
        match log {
            Log::Wpilog(_) => log.scan(&Filter::default(), |e| {
                scan.add(&e);
                ControlFlow::Continue(())
            }),
            Log::Hoot(_) => scan.streaming = true,
        }
        scan
    }

    fn observe(&mut self, e: &Event) {
        if self.streaming {
            self.add(e);
        }
    }

    fn add(&mut self, e: &Event) {
        match *e {
            Event::Start(id, name, _, _) => {
                if let Some(i) = name.find(SCHEMA_PREFIX) {
                    self.ids.insert(
                        id,
                        (
                            name[..i].to_string(),
                            name[i + SCHEMA_PREFIX.len()..].to_string(),
                        ),
                    );
                }
            }
            Event::Finish(id) => {
                self.ids.remove(&id);
            }
            Event::Data(ref r) => {
                if let Some((prefix, name)) = self.ids.get(&r.entry) {
                    let (prefix, name) = (prefix.clone(), name.clone());
                    self.add_schema(&prefix, &name, r.data);
                }
            }
            Event::Metadata(..) => {}
        }
    }

    /// Adds the schema in `data` for struct `name`, logged under `prefix`.
    fn add_schema(&mut self, prefix: &str, name: &str, data: &[u8]) {
        let Some(fields) = std::str::from_utf8(data).ok().and_then(parse_schema) else {
            return;
        };
        let i = self
            .scopes
            .iter()
            .position(|(p, _)| p == prefix)
            .unwrap_or_else(|| {
                self.scopes.push((prefix.to_string(), Schemas::new()));
                self.scopes.len() - 1
            });
        self.scopes[i].1.insert(name.to_string(), Arc::new(fields));
    }
}

/// Splits an entry name like `/AdvantageKit/.schema/struct:Pose2d` into its prefix and struct name.
fn schema_name(name: &str) -> Option<(&str, &str)> {
    let i = name.find(SCHEMA_PREFIX)?;
    Some((&name[..i], &name[i + SCHEMA_PREFIX.len()..]))
}

fn schemas_for(scopes: &[(String, Schemas)], name: &str) -> Schemas {
    let mut merged: Schemas = scopes
        .iter()
        .rev()
        .flat_map(|(_, s)| s.iter().map(|(k, v)| (k.clone(), v.clone())))
        .collect();
    if let Some((_, own)) = scopes
        .iter()
        .filter(|(p, _)| name.starts_with(p.as_str()))
        .max_by_key(|(p, _)| p.len())
    {
        merged.extend(own.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    merged
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let short: &[u8] = match b {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x08 => b"\\b",
            0x0c => b"\\f",
            0..0x20 => b"",
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..i]);
        if short.is_empty() {
            out.extend_from_slice(&[
                b'\\',
                b'u',
                b'0',
                b'0',
                HEX[(b >> 4) as usize],
                HEX[(b & 15) as usize],
            ]);
        } else {
            out.extend_from_slice(short);
        }
        start = i + 1;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

fn put_f64(out: &mut Vec<u8>, v: f64) {
    if !v.is_finite() {
        return out.extend_from_slice(b"null");
    }
    out.extend_from_slice(zmij::Buffer::new().format_finite(v).as_bytes());
}

fn put_seconds(out: &mut Vec<u8>, us: i64) {
    if !(10..1_000_000_000_000_000).contains(&us) {
        return put_f64(out, us as f64 / 1e6);
    }
    put_int(out, us / 1_000_000);
    let mut buf = itoa::Buffer::new();
    let frac = &buf.format(us % 1_000_000 + 1_000_000).as_bytes()[1..];
    let end = frac.iter().rposition(|&c| c != b'0').map_or(1, |i| i + 1);
    out.push(b'.');
    out.extend_from_slice(&frac[..end]);
}

fn put_int(out: &mut Vec<u8>, v: impl itoa::Integer) {
    out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
}

fn put_bool(out: &mut Vec<u8>, v: bool) {
    out.extend_from_slice(if v { b"true" } else { b"false" });
}

fn put_hex(out: &mut Vec<u8>, d: &[u8]) {
    out.push(b'"');
    for &b in d {
        out.extend_from_slice(&[HEX[(b >> 4) as usize], HEX[(b & 15) as usize]]);
    }
    out.push(b'"');
}

fn try_list<T>(
    out: &mut Vec<u8>,
    items: impl Iterator<Item = T>,
    mut put: impl FnMut(&mut Vec<u8>, T) -> Option<()>,
) -> Option<()> {
    out.push(b'[');
    for (i, item) in items.enumerate() {
        if i > 0 {
            out.push(b',');
        }
        put(out, item)?;
    }
    out.push(b']');
    Some(())
}

fn put_list<T>(
    out: &mut Vec<u8>,
    items: impl Iterator<Item = T>,
    mut put: impl FnMut(&mut Vec<u8>, T),
) {
    try_list(out, items, |out, item| {
        put(out, item);
        Some(())
    });
}

fn put_json(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(b) => put_bool(out, *b),
        Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => put_int(out, i),
            (_, Some(u)) => put_int(out, u),
            _ => put_f64(out, n.as_f64().unwrap_or(f64::NAN)),
        },
        Value::String(s) => put_str(out, s),
        Value::Array(a) => {
            put_list(out, a.iter(), put_json);
        }
        Value::Object(o) => {
            out.push(b'{');
            for (i, (k, v)) in o.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                put_str(out, k);
                out.push(b':');
                put_json(out, v);
            }
            out.push(b'}');
        }
    }
}

fn put_named(
    out: &mut Vec<u8>,
    enums: &HashMap<i64, String>,
    key: impl FnOnce() -> Option<i64>,
    fallback: impl FnOnce(&mut Vec<u8>),
) {
    match (!enums.is_empty())
        .then(key)
        .flatten()
        .and_then(|k| enums.get(&k))
    {
        Some(name) => put_str(out, name),
        None => fallback(out),
    }
}

fn float_key(v: f64) -> Option<i64> {
    (v.fract() == 0.0 && (-9.223372036854776e18..9.223372036854776e18).contains(&v))
        .then_some(v as i64)
}

fn put_prim(out: &mut Vec<u8>, prim: Prim, b: &[u8], enums: &HashMap<i64, String>) {
    let raw = le(b);
    match prim {
        Prim::Bool => put_named(
            out,
            enums,
            || Some((b[0] != 0) as i64),
            |out| put_bool(out, b[0] != 0),
        ),
        Prim::F32 => {
            let v = f32::from_bits(raw as u32) as f64;
            put_named(out, enums, || float_key(v), |out| put_f64(out, v))
        }
        Prim::F64 => {
            let v = f64::from_bits(raw);
            put_named(out, enums, || float_key(v), |out| put_f64(out, v))
        }
        Prim::U64 => put_named(
            out,
            enums,
            || i64::try_from(raw).ok(),
            |out| put_int(out, raw),
        ),
        _ => {
            let shift = 64 - 8 * b.len() as u32;
            let v = if prim.signed() {
                ((raw << shift) as i64) >> shift
            } else {
                raw as i64
            };
            put_named(out, enums, || Some(v), |out| put_int(out, v))
        }
    }
}

fn shr(v: u64, n: u64) -> u64 {
    v.checked_shr(n.try_into().unwrap_or(u32::MAX)).unwrap_or(0)
}

struct Node {
    fields: Arc<Vec<Field>>,
    subs: Vec<usize>,
}

fn tree(schemas: &Schemas, root: &str) -> Vec<Option<Node>> {
    let (mut names, mut index) = (
        vec![root.to_string()],
        HashMap::from([(root.to_string(), 0)]),
    );
    let mut nodes = Vec::new();
    while nodes.len() < names.len() {
        let node = schemas.get(&names[nodes.len()]).map(|fields| {
            let subs = fields
                .iter()
                .map(|f| match f.prim {
                    Some(_) => 0,
                    None => *index.entry(f.ty.clone()).or_insert_with(|| {
                        names.push(f.ty.clone());
                        names.len() - 1
                    }),
                })
                .collect();
            Node {
                fields: fields.clone(),
                subs,
            }
        });
        nodes.push(node);
    }
    nodes
}

fn put_struct(
    out: &mut Vec<u8>,
    tree: &[Option<Node>],
    node: usize,
    d: &[u8],
    pos: &mut usize,
    depth: usize,
) -> Option<()> {
    if depth > MAX_DEPTH {
        return None;
    }
    let Node { fields, subs } = tree[node].as_ref()?;
    out.push(b'{');
    let mut bucket: Option<(usize, u64, u64)> = None;
    for (i, f) in fields.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(&f.key);
        if f.bits > 0 {
            let prim = f.prim?;
            let size = prim.size();
            let fits = |&(s, _, used): &(usize, u64, u64)| {
                used.saturating_add(f.bits) <= s as u64 * 8 && (prim == Prim::Bool || s == size)
            };
            if !bucket.as_ref().is_some_and(fits) {
                bucket = Some((size, le(clamp(d, *pos, size)), 0));
                *pos = pos.saturating_add(size);
            }
            let (_, word, used) = bucket.as_mut()?;
            let value = shr(*word, *used)
                & if f.bits >= 64 {
                    u64::MAX
                } else {
                    (1 << f.bits) - 1
                };
            *used = used.saturating_add(f.bits);
            if prim == Prim::Bool {
                put_bool(out, value != 0);
                continue;
            }
            let negative = prim.signed() && f.bits <= 64 && shr(value, f.bits - 1) != 0;
            let v = value as i128 - if negative { 1i128 << f.bits } else { 0 };
            put_named(
                out,
                &f.enums,
                || i64::try_from(v).ok(),
                |out| put_int(out, v),
            );
            continue;
        }
        bucket = None;
        let n = f.count.max(1);
        match f.prim {
            Some(Prim::Char) => {
                let s = clamp(d, *pos, n);
                let end = s.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                put_str(out, &String::from_utf8_lossy(&s[..end]));
                *pos = pos.saturating_add(n);
            }
            Some(prim) => {
                let size = prim.size();
                let bytes = d.get(*pos..pos.checked_add(n.checked_mul(size)?)?)?;
                *pos += bytes.len();
                if f.count > 0 {
                    put_list(out, bytes.chunks_exact(size), |out, b| {
                        put_prim(out, prim, b, &f.enums)
                    });
                } else {
                    put_prim(out, prim, bytes, &f.enums);
                }
            }
            None => {
                let sub = subs[i];
                tree[sub].as_ref()?;
                if f.count > 0 {
                    try_list(out, 0..n, |out, _| {
                        put_struct(out, tree, sub, d, pos, depth + 1)
                    })?;
                } else {
                    put_struct(out, tree, sub, d, pos, depth + 1)?;
                }
            }
        }
    }
    out.push(b'}');
    Some(())
}

fn put_struct_value(out: &mut Vec<u8>, tree: &[Option<Node>], array: bool, d: &[u8]) -> Option<()> {
    let fields = &tree[0].as_ref()?.fields;
    let mut pos = 0;
    if !array {
        return put_struct(out, tree, 0, d, &mut pos, 0);
    }
    out.push(b'[');
    while !fields.is_empty() && pos < d.len() {
        let before = pos;
        if before > 0 {
            out.push(b',');
        }
        put_struct(out, tree, 0, d, &mut pos, 0)?;
        if pos == before {
            return None;
        }
    }
    out.push(b']');
    Some(())
}

fn scalar<const N: usize>(d: &[u8]) -> Option<[u8; N]> {
    d.try_into().ok()
}

fn array<const N: usize>(d: &[u8]) -> Option<impl Iterator<Item = [u8; N]> + '_> {
    d.len()
        .is_multiple_of(N)
        .then(|| d.as_chunks::<N>().0.iter().copied())
}

fn strings(d: &[u8]) -> Option<Vec<&str>> {
    let mut rest = d.get(4..)?;
    let n = le(&d[..4]) as usize;
    if n > rest.len() / 4 {
        return None;
    }
    let items = (0..n)
        .map(|_| read_str(&mut rest))
        .collect::<Option<Vec<_>>>()?;
    rest.is_empty().then_some(items)
}

enum Kind {
    Boolean,
    Integer,
    Float,
    Double,
    Str,
    BooleanArray,
    IntegerArray,
    FloatArray,
    DoubleArray,
    StringArray,
    Json,
    Struct(Vec<Option<Node>>, bool),
    Raw,
}

impl Kind {
    fn new(ty: &str, name: &str, scopes: &[(String, Schemas)]) -> Kind {
        match ty {
            "boolean" => Kind::Boolean,
            "int64" => Kind::Integer,
            "float" => Kind::Float,
            "double" => Kind::Double,
            "string" => Kind::Str,
            "boolean[]" => Kind::BooleanArray,
            "int64[]" => Kind::IntegerArray,
            "float[]" => Kind::FloatArray,
            "double[]" => Kind::DoubleArray,
            "string[]" => Kind::StringArray,
            "json" => Kind::Json,
            _ => match ty.strip_prefix("struct:") {
                Some(s) => Kind::Struct(
                    tree(
                        &schemas_for(scopes, name),
                        s.strip_suffix("[]").unwrap_or(s),
                    ),
                    ty.ends_with("[]"),
                ),
                None => Kind::Raw,
            },
        }
    }

    fn put(&self, out: &mut Vec<u8>, d: &[u8]) -> Option<()> {
        match self {
            Kind::Boolean => put_bool(out, scalar::<1>(d)?[0] != 0),
            Kind::Integer => put_int(out, i64::from_le_bytes(scalar(d)?)),
            Kind::Float => put_f64(out, f32::from_le_bytes(scalar(d)?) as f64),
            Kind::Double => put_f64(out, f64::from_le_bytes(scalar(d)?)),
            Kind::Str => put_str(out, std::str::from_utf8(d).ok()?),
            Kind::BooleanArray => put_list(out, d.iter(), |out, &b| put_bool(out, b != 0)),
            Kind::IntegerArray => {
                put_list(out, array(d)?, |out, b| put_int(out, i64::from_le_bytes(b)))
            }
            Kind::FloatArray => put_list(out, array(d)?, |out, b| {
                put_f64(out, f32::from_le_bytes(b) as f64)
            }),
            Kind::DoubleArray => {
                put_list(out, array(d)?, |out, b| put_f64(out, f64::from_le_bytes(b)))
            }
            Kind::StringArray => put_list(out, strings(d)?.into_iter(), put_str),
            Kind::Json => put_json(
                out,
                &serde_json::from_str(std::str::from_utf8(d).ok()?).ok()?,
            ),
            Kind::Struct(tree, array) => put_struct_value(out, tree, *array, d)?,
            Kind::Raw => put_hex(out, d),
        }
        Some(())
    }

    fn put_or_hex(&self, out: &mut Vec<u8>, d: &[u8]) {
        let mark = out.len();
        if self.put(out, d).is_none() {
            out.truncate(mark);
            put_hex(out, d);
        }
    }

    fn value<'a>(&self, d: &'a [u8], buf: &'a mut Vec<u8>) -> Datum<'a> {
        let num = match self {
            Kind::Boolean => scalar::<1>(d).map(|b| (b[0] != 0) as u8 as f64),
            Kind::Integer => scalar(d).map(|b| i64::from_le_bytes(b) as f64),
            Kind::Float => scalar(d).map(|b| f32::from_le_bytes(b) as f64),
            Kind::Double => scalar(d).map(f64::from_le_bytes),
            Kind::Str => match std::str::from_utf8(d) {
                Ok(s) => return Datum::Str(s),
                Err(_) => None,
            },
            Kind::Json => match std::str::from_utf8(d).map(serde_json::from_str) {
                Ok(Ok(Value::Null)) => return Datum::Null,
                Ok(Ok(Value::Bool(b))) => Some(b as u8 as f64),
                Ok(Ok(Value::Number(n))) => n.as_f64(),
                Ok(Ok(Value::String(s))) => {
                    buf.clear();
                    buf.extend_from_slice(s.as_bytes());
                    return Datum::Str(std::str::from_utf8(buf).unwrap_or_default());
                }
                _ => None,
            },
            _ => None,
        };
        if let Some(n) = num {
            return Datum::Num(n);
        }
        buf.clear();
        self.put_or_hex(buf, d);
        match buf.first() {
            Some(b'"') => {
                Datum::Str(std::str::from_utf8(&buf[1..buf.len() - 1]).unwrap_or_default())
            }
            _ => Datum::Json(std::str::from_utf8(buf).unwrap_or_default()),
        }
    }
}

pub enum Datum<'a> {
    Null,
    Num(f64),
    Str(&'a str),
    Json(&'a str),
}

pub struct Sample<'a> {
    pub index: usize,
    pub id: u32,
    pub name: &'a str,
    pub ty: &'a str,
    pub t: i64,
    pub value: Datum<'a>,
}

pub fn records(
    path: &Path,
    include: &[String],
    exclude: &[String],
    mut f: impl FnMut(Sample<'_>),
) -> Result<(), String> {
    let shown = path.display();
    if !path.is_file() {
        return Err(format!("{shown} not found"));
    }
    let log = match path
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("hoot"))
    {
        true => Log::Hoot(hoot::Hoot::open(path)?),
        false => Log::open_wpilog(path, shown)?,
    };
    let filter = Filter {
        include: include.iter().map(|g| compile(g)).collect(),
        exclude: exclude.iter().map(|g| compile(g)).collect(),
    };
    let mut schemas = SchemaScan::new(&log);
    let (mut live, mut started) = (Ids::<(usize, String, String, Kind)>::default(), 0);
    let mut buf = Vec::new();
    log.scan(&filter, |e| {
        schemas.observe(&e);
        match e {
            Event::Start(id, name, ty, _) if filter.wants(name) => {
                let kind = Kind::new(ty, name, &schemas.scopes);
                live.insert(id, (started, name.to_string(), ty.to_string(), kind));
                started += 1;
            }
            Event::Start(id, ..) | Event::Finish(id) => {
                live.remove(&id);
            }
            Event::Data(r) => {
                if let Some((index, name, ty, kind)) = live.get(&r.entry) {
                    f(Sample {
                        index: *index,
                        id: r.entry,
                        name,
                        ty,
                        t: r.timestamp,
                        value: kind.value(r.data, &mut buf),
                    });
                }
            }
            Event::Metadata(..) => {}
        }
        ControlFlow::Continue(())
    });
    Ok(())
}

fn number(ty: &str) -> Option<fn(&[u8]) -> Option<f64>> {
    let f: fn(&[u8]) -> Option<f64> = match ty {
        "int64" => |d| Some(i64::from_le_bytes(scalar(d)?) as f64),
        "float" => |d| Some(f32::from_le_bytes(scalar(d)?) as f64),
        "double" => |d| Some(f64::from_le_bytes(scalar(d)?)),
        _ => return None,
    };
    Some(f)
}

enum Tok {
    Lit(char),
    Any,
    Star,
    Set(bool, Vec<(char, char)>),
}

fn compile(pattern: &str) -> Vec<Tok> {
    let c: Vec<char> = pattern.chars().collect();
    let (mut toks, mut i) = (Vec::new(), 0);
    while i < c.len() {
        i += 1;
        toks.push(match c[i - 1] {
            '*' => Tok::Star,
            '?' => Tok::Any,
            '[' => {
                let mut j = i + (c.get(i) == Some(&'!')) as usize;
                j += (c.get(j) == Some(&']')) as usize;
                while j < c.len() && c[j] != ']' {
                    j += 1;
                }
                if j >= c.len() {
                    Tok::Lit('[')
                } else {
                    let negate = c[i] == '!';
                    let body = &c[i + negate as usize..j];
                    let (mut ranges, mut k) = (Vec::new(), 0);
                    while k < body.len() {
                        let range = k + 2 < body.len() && body[k + 1] == '-';
                        ranges.push((body[k], body[if range { k + 2 } else { k }]));
                        k += if range { 3 } else { 1 };
                    }
                    i = j + 1;
                    Tok::Set(negate, ranges)
                }
            }
            ch => Tok::Lit(ch),
        });
    }
    toks
}

fn matches_one(tok: &Tok, ch: char) -> bool {
    match tok {
        Tok::Lit(c) => *c == ch,
        Tok::Any => true,
        Tok::Set(negate, ranges) => ranges.iter().any(|&(a, b)| a <= ch && ch <= b) != *negate,
        Tok::Star => false,
    }
}

fn glob(toks: &[Tok], name: &str) -> bool {
    let s: Vec<char> = name.chars().collect();
    let (mut p, mut i, mut star, mut mark) = (0, 0, None, 0);
    while i < s.len() {
        if matches!(toks.get(p), Some(Tok::Star)) {
            star = Some(p);
            mark = i;
            p += 1;
        } else if toks.get(p).is_some_and(|t| matches_one(t, s[i])) {
            p += 1;
            i += 1;
        } else if let Some(sp) = star {
            p = sp + 1;
            mark += 1;
            i = mark;
        } else {
            return false;
        }
    }
    toks[p..].iter().all(|t| matches!(t, Tok::Star))
}

#[derive(Default)]
struct Filter {
    include: Vec<Vec<Tok>>,
    exclude: Vec<Vec<Tok>>,
}

impl Filter {
    fn wants(&self, name: &str) -> bool {
        !name.contains("/.schema/")
            && (self.include.is_empty() || self.include.iter().any(|p| glob(p, name)))
            && !self.exclude.iter().any(|p| glob(p, name))
    }
}

fn read(log: &Log, args: &Args, out: &mut (impl Write + Send)) -> io::Result<()> {
    let (full, full_rx) = mpsc::sync_channel::<Vec<u8>>(1);
    let (empty, empty_rx) = mpsc::channel::<Vec<u8>>();
    std::thread::scope(|s| {
        let writer = s.spawn(move || {
            for mut buf in full_rx {
                out.write_all(&buf)?;
                buf.clear();
                let _ = empty.send(buf);
            }
            io::Result::Ok(())
        });
        format_records(log, args, |buf| {
            let next = empty_rx
                .try_recv()
                .unwrap_or_else(|_| Vec::with_capacity(1 << 21));
            full.send(std::mem::replace(buf, next)).is_ok()
        });
        drop(full);
        writer.join().unwrap()
    })
}

fn format_records(log: &Log, args: &Args, mut flush: impl FnMut(&mut Vec<u8>) -> bool) {
    let mut schemas = SchemaScan::new(log);
    let every = (args.every * 1e6) as i64;
    let mut live: Ids<(Vec<u8>, Kind, i64)> = Ids::default();
    let (mut buf, mut count, mut closed) = (Vec::with_capacity(1 << 21), 0, false);
    let (mut stamp_ts, mut stamp, mut inside) = (None, Vec::new(), false);
    log.scan(&args.filter, |e| {
        schemas.observe(&e);
        match e {
            Event::Start(id, name, ty, _) => {
                if args.filter.wants(name) {
                    let mut head = b",\"name\":".to_vec();
                    put_str(&mut head, name);
                    head.extend_from_slice(b",\"value\":");
                    live.insert(id, (head, Kind::new(ty, name, &schemas.scopes), i64::MIN));
                } else {
                    live.remove(&id);
                }
            }
            Event::Finish(id) => {
                live.remove(&id);
            }
            Event::Data(r) => {
                let Some((head, kind, last)) = live.get_mut(&r.entry) else {
                    return ControlFlow::Continue(());
                };
                if stamp_ts != Some(r.timestamp) {
                    let t = r.timestamp as f64 / 1e6;
                    inside = args.start <= t && t <= args.end;
                    stamp.clear();
                    stamp.extend_from_slice(b"{\"t\":");
                    put_seconds(&mut stamp, r.timestamp);
                    stamp_ts = Some(r.timestamp);
                }
                if inside && (every <= 0 || r.timestamp.saturating_sub(*last) >= every) {
                    *last = r.timestamp;
                    buf.extend_from_slice(&stamp);
                    buf.extend_from_slice(head);
                    kind.put_or_hex(&mut buf, r.data);
                    buf.extend_from_slice(b"}\n");
                    if buf.len() >= 1 << 20 && !flush(&mut buf) {
                        closed = true;
                        return ControlFlow::Break(());
                    }
                    count += 1;
                    if count == args.limit {
                        return ControlFlow::Break(());
                    }
                }
            }
            Event::Metadata(..) => {}
        }
        ControlFlow::Continue(())
    });
    if !closed {
        flush(&mut buf);
    }
}

struct Stat {
    name: String,
    ty: String,
    meta: String,
    count: u64,
    first: i64,
    last: i64,
}

fn info(log: &Log, file: &str, filter: &Filter, out: &mut impl Write) -> io::Result<()> {
    let (mut stats, mut index, mut live) = (
        Vec::<Stat>::new(),
        HashMap::<String, usize>::new(),
        Ids::default(),
    );
    // Only counts and times are listed, so values needn't be decoded
    log.scan_times(filter, |e| {
        match e {
            Event::Start(id, name, ty, meta) if filter.wants(name) => {
                let i = *index.entry(name.to_string()).or_insert_with(|| {
                    stats.push(Stat {
                        name: name.to_string(),
                        ty: String::new(),
                        meta: String::new(),
                        count: 0,
                        first: i64::MAX,
                        last: i64::MIN,
                    });
                    stats.len() - 1
                });
                if stats[i].count == 0 {
                    (stats[i].ty, stats[i].meta) = (ty.to_string(), meta.to_string());
                }
                live.insert(id, i);
            }
            Event::Metadata(id, meta) => {
                if let Some(&i) = live.get(&id).filter(|&&i| stats[i].count == 0) {
                    stats[i].meta = meta.to_string();
                }
            }
            Event::Start(id, ..) | Event::Finish(id) => {
                live.remove(&id);
            }
            Event::Data(r) => {
                if let Some(&i) = live.get(&r.entry) {
                    let s = &mut stats[i];
                    s.count += 1;
                    s.first = s.first.min(r.timestamp);
                    s.last = s.last.max(r.timestamp);
                }
            }
        }
        ControlFlow::Continue(())
    });
    write_info(log, file, &stats, out)
}

fn write_info(log: &Log, file: &str, stats: &[Stat], out: &mut impl Write) -> io::Result<()> {
    let mut entries: Vec<&Stat> = stats.iter().filter(|s| s.count > 0).collect();
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    let seconds = |t: Option<i64>, out: &mut Vec<u8>| match t {
        Some(t) => put_f64(out, t as f64 / 1e6),
        None => out.extend_from_slice(b"null"),
    };
    let mut buf = b"{\"file\":".to_vec();
    put_str(&mut buf, file);
    buf.extend_from_slice(b",\"extraHeader\":");
    put_str(&mut buf, &log.extra_header());
    buf.extend_from_slice(b",\"start\":");
    seconds(entries.iter().map(|s| s.first).min(), &mut buf);
    buf.extend_from_slice(b",\"end\":");
    seconds(entries.iter().map(|s| s.last).max(), &mut buf);
    buf.extend_from_slice(b",\"entries\":");
    put_list(&mut buf, entries.iter(), |out, s| {
        out.extend_from_slice(b"{\"name\":");
        put_str(out, &s.name);
        out.extend_from_slice(b",\"type\":");
        put_str(out, &s.ty);
        out.extend_from_slice(b",\"metadata\":");
        match serde_json::from_str(&s.meta) {
            Ok(Value::Object(o)) => put_json(out, &Value::Object(o)),
            _ => put_str(out, &s.meta),
        }
        out.extend_from_slice(b",\"count\":");
        put_int(out, s.count);
        out.extend_from_slice(b",\"first\":");
        seconds(Some(s.first), out);
        out.extend_from_slice(b",\"last\":");
        seconds(Some(s.last), out);
        out.push(b'}');
    });
    buf.extend_from_slice(b"}\n");
    out.write_all(&buf)
}

fn snapshot(log: &Log, filter: &Filter, at: f64, out: &mut impl Write) -> io::Result<()> {
    let mut schemas = SchemaScan::new(log);
    // Entries that share a name share a slot, which holds the latest record's time, value and entry kind.
    let (mut kinds, mut live) = (Vec::new(), Ids::default());
    let (mut slots, mut latest) = (
        HashMap::<String, usize>::new(),
        Vec::<(String, Option<(i64, Vec<u8>, usize)>)>::new(),
    );
    log.scan(filter, |e| {
        schemas.observe(&e);
        match e {
            Event::Start(id, name, ty, _) if filter.wants(name) => {
                kinds.push(Kind::new(ty, name, &schemas.scopes));
                let slot = *slots.entry(name.to_string()).or_insert_with(|| {
                    latest.push((name.to_string(), None));
                    latest.len() - 1
                });
                live.insert(id, (kinds.len() - 1, slot));
            }
            Event::Start(id, ..) | Event::Finish(id) => {
                live.remove(&id);
            }
            Event::Data(r) => {
                if let Some(&(k, slot)) = live.get(&r.entry)
                    && r.timestamp as f64 / 1e6 <= at
                {
                    match &mut latest[slot].1 {
                        Some((t, _, _)) if r.timestamp < *t => {}
                        Some((t, data, kind)) => {
                            (*t, *kind) = (r.timestamp, k);
                            data.clear();
                            data.extend_from_slice(r.data);
                        }
                        none => *none = Some((r.timestamp, r.data.to_vec(), k)),
                    }
                }
            }
            Event::Metadata(..) => {}
        }
        ControlFlow::Continue(())
    });
    let latest = latest
        .iter()
        .filter_map(|(n, l)| {
            l.as_ref()
                .map(|(t, data, k)| (n.as_str(), *t, &kinds[*k], &data[..]))
        })
        .collect();
    write_snapshot(latest, out)
}

/// Prints each entry's latest record: its name, time, kind and data.
fn write_snapshot(
    mut latest: Vec<(&str, i64, &Kind, &[u8])>,
    out: &mut impl Write,
) -> io::Result<()> {
    latest.sort_by(|a, b| a.0.cmp(b.0));
    let mut buf = Vec::new();
    for (name, t, kind, data) in latest {
        buf.extend_from_slice(b"{\"t\":");
        put_seconds(&mut buf, t);
        buf.extend_from_slice(b",\"name\":");
        put_str(&mut buf, name);
        buf.extend_from_slice(b",\"value\":");
        kind.put_or_hex(&mut buf, data);
        buf.extend_from_slice(b"}\n");
    }
    out.write_all(&buf)
}

struct Summary {
    name: String,
    count: u64,
    min: f64,
    max: f64,
    sum: f64,
}

fn stats(log: &Log, args: &Args, out: &mut impl Write) -> io::Result<()> {
    let (mut sums, mut index, mut live) = (
        Vec::<Summary>::new(),
        HashMap::<String, usize>::new(),
        Ids::default(),
    );
    log.scan(&args.filter, |e| {
        match e {
            Event::Start(id, name, ty, _)
                if args.filter.wants(name)
                    && let Some(decode) = number(ty) =>
            {
                let i = *index.entry(name.to_string()).or_insert_with(|| {
                    sums.push(Summary {
                        name: name.to_string(),
                        count: 0,
                        min: f64::INFINITY,
                        max: f64::NEG_INFINITY,
                        sum: 0.0,
                    });
                    sums.len() - 1
                });
                live.insert(id, (i, decode));
            }
            Event::Start(id, ..) | Event::Finish(id) => {
                live.remove(&id);
            }
            Event::Data(r) => {
                if let Some(&(i, decode)) = live.get(&r.entry)
                    && (args.start..=args.end).contains(&(r.timestamp as f64 / 1e6))
                    && let Some(v) = decode(r.data).filter(|v| v.is_finite())
                {
                    let s = &mut sums[i];
                    s.count += 1;
                    s.min = s.min.min(v);
                    s.max = s.max.max(v);
                    s.sum += v;
                }
            }
            Event::Metadata(..) => {}
        }
        ControlFlow::Continue(())
    });
    write_stats(sums, out)
}

fn write_stats(mut sums: Vec<Summary>, out: &mut impl Write) -> io::Result<()> {
    sums.sort_by(|a, b| a.name.cmp(&b.name));
    let mut buf = Vec::new();
    for s in sums.iter().filter(|s| s.count > 0) {
        buf.extend_from_slice(b"{\"name\":");
        put_str(&mut buf, &s.name);
        buf.extend_from_slice(b",\"count\":");
        put_int(&mut buf, s.count);
        buf.extend_from_slice(b",\"min\":");
        put_f64(&mut buf, s.min);
        buf.extend_from_slice(b",\"max\":");
        put_f64(&mut buf, s.max);
        buf.extend_from_slice(b",\"mean\":");
        put_f64(&mut buf, s.sum / s.count as f64);
        buf.extend_from_slice(b"}\n");
    }
    out.write_all(&buf)
}

const HELP: &str = "Read WPILib .wpilog or CTRE .hoot files as JSON.

Usage: wpilog2json <COMMAND> FILE [OPTIONS]

FILE is a .wpilog or .hoot path, or an http(s) URL to download (cached in the temp folder, gunzipped if needed).

Commands:
  info      List entries with type, metadata, count and time range
  read      Print records as JSON Lines: {t, name, value}
  snapshot  Print each entry's latest value at a time
  stats     Print count, min, max and mean of numeric entries
  update    Replace this executable with the latest release

Options:
  -h, --help     Show this help
  -V, --version  Show the version

Run 'wpilog2json <COMMAND> --help' for a command's options.
";

const VERSION: &str = concat!("wpilog2json ", env!("CARGO_PKG_VERSION"), "\n");

const INFO_HELP: &str = "List entries with type, metadata, count and time range.

Usage: wpilog2json info FILE [-e GLOB ...] [-x GLOB ...] [--owlet] [--redownload]

FILE is a path or an http(s) URL. URLs are downloaded once to the temp folder and gunzipped if needed.

Options:
  -e, --entry GLOB    Entry name glob (*, ?, [...]); repeatable
  -x, --exclude GLOB  Skip entries matching this glob; repeatable
      --owlet         Convert .hoot files with CTRE's owlet instead of reading them directly
      --redownload    Download an HTTP or SSH URL again instead of using the cached copy
  -h, --help          Show this help
";

const READ_HELP: &str = "Print records as JSON Lines: {t, name, value}.

Usage: wpilog2json read FILE [-e GLOB ...] [-x GLOB ...] [--start SEC] [--end SEC] [--every SEC] [--limit N] [--owlet] [--redownload]

FILE is a path or an http(s) URL. URLs are downloaded once to the temp folder and gunzipped if needed.

Options:
  -e, --entry GLOB    Entry name glob (*, ?, [...]); repeatable
  -x, --exclude GLOB  Skip entries matching this glob; repeatable
      --owlet         Convert .hoot files with CTRE's owlet instead of reading them directly
      --redownload    Download an HTTP or SSH URL again instead of using the cached copy
      --start SEC     First timestamp in seconds
      --end SEC       Last timestamp in seconds
      --every SEC     Per entry, skip records less than SEC after the last one printed
      --limit N       Stop after N records
  -h, --help          Show this help
";

const SNAPSHOT_HELP: &str =
    "Print each entry's latest value at a time, as JSON Lines: {t, name, value}.

Usage: wpilog2json snapshot FILE --at SEC [-e GLOB ...] [-x GLOB ...] [--owlet] [--redownload]

FILE is a path or an http(s) URL. URLs are downloaded once to the temp folder and gunzipped if needed.

Options:
      --at SEC        Time in seconds
  -e, --entry GLOB    Entry name glob (*, ?, [...]); repeatable
  -x, --exclude GLOB  Skip entries matching this glob; repeatable
      --owlet         Convert .hoot files with CTRE's owlet instead of reading them directly
      --redownload    Download an HTTP or SSH URL again instead of using the cached copy
  -h, --help          Show this help
";

const STATS_HELP: &str = "Print count, min, max and mean of numeric entries, as JSON Lines.

Usage: wpilog2json stats FILE [-e GLOB ...] [-x GLOB ...] [--start SEC] [--end SEC] [--owlet] [--redownload]

FILE is a path or an http(s) URL. URLs are downloaded once to the temp folder and gunzipped if needed.

Options:
  -e, --entry GLOB    Entry name glob (*, ?, [...]); repeatable
  -x, --exclude GLOB  Skip entries matching this glob; repeatable
      --owlet         Convert .hoot files with CTRE's owlet instead of reading them directly
      --redownload    Download an HTTP or SSH URL again instead of using the cached copy
      --start SEC     First timestamp in seconds
      --end SEC       Last timestamp in seconds
  -h, --help          Show this help
";

const UPDATE_HELP: &str = "Replace this executable with the latest release from GitHub.

Usage: wpilog2json update

Options:
  -h, --help          Show this help
";

#[derive(Clone, Copy, PartialEq)]
enum Cmd {
    Info,
    Read,
    Snapshot,
    Stats,
    Update,
}

struct Args {
    cmd: Cmd,
    file: PathBuf,
    filter: Filter,
    start: f64,
    end: f64,
    every: f64,
    limit: u64,
    at: f64,
    owlet: bool,
    redownload: bool,
}

fn parse(
    args: impl IntoIterator<Item = OsString>,
    help: &mut &'static str,
) -> Result<Option<Args>, lexopt::Error> {
    use lexopt::prelude::*;
    let mut p = lexopt::Parser::from_args(args);
    let cmd = match p.next()? {
        Some(Value(c)) if c == "info" => Cmd::Info,
        Some(Value(c)) if c == "read" => Cmd::Read,
        Some(Value(c)) if c == "snapshot" => Cmd::Snapshot,
        Some(Value(c)) if c == "stats" => Cmd::Stats,
        Some(Value(c)) if c == "update" => Cmd::Update,
        Some(Value(c)) => return Err(format!("unknown command '{}'", c.display()).into()),
        Some(Short('h') | Long("help")) => return Ok(None),
        Some(Short('V') | Long("version")) => {
            *help = VERSION;
            return Ok(None);
        }
        Some(arg) => return Err(arg.unexpected()),
        None => return Err("missing command".into()),
    };
    *help = match cmd {
        Cmd::Info => INFO_HELP,
        Cmd::Read => READ_HELP,
        Cmd::Snapshot => SNAPSHOT_HELP,
        Cmd::Stats => STATS_HELP,
        Cmd::Update => UPDATE_HELP,
    };
    let windowed = matches!(cmd, Cmd::Read | Cmd::Stats);
    let (mut file, mut filter, mut at, mut owlet) = (None, Filter::default(), None, false);
    let mut redownload = false;
    let (mut start, mut end, mut every, mut limit) = (f64::NEG_INFINITY, f64::INFINITY, 0.0, 0);
    while let Some(arg) = p.next()? {
        match arg {
            Short('h') | Long("help") => return Ok(None),
            _ if cmd == Cmd::Update => return Err(arg.unexpected()),
            Short('e') | Long("entry") => filter.include.push(compile(&p.value()?.string()?)),
            Short('x') | Long("exclude") => filter.exclude.push(compile(&p.value()?.string()?)),
            Long("start") if windowed => start = p.value()?.parse()?,
            Long("end") if windowed => end = p.value()?.parse()?,
            Long("every") if cmd == Cmd::Read => every = p.value()?.parse()?,
            Long("limit") if cmd == Cmd::Read => limit = p.value()?.parse()?,
            Long("at") if cmd == Cmd::Snapshot => at = Some(p.value()?.parse()?),
            Long("owlet") => owlet = true,
            Long("redownload") => redownload = true,
            Value(v) if file.is_none() => file = Some(PathBuf::from(v)),
            _ => return Err(arg.unexpected()),
        }
    }
    if cmd != Cmd::Update && file.is_none() {
        return Err("missing FILE".into());
    }
    if cmd == Cmd::Snapshot && at.is_none() {
        return Err("missing --at".into());
    }
    Ok(Some(Args {
        cmd,
        file: file.unwrap_or_default(),
        filter,
        start,
        end,
        every,
        limit,
        at: at.unwrap_or_default(),
        owlet,
        redownload,
    }))
}

pub enum Error {
    Usage(&'static str, String),
    Fatal(String),
}

pub fn run(
    args: impl IntoIterator<Item = OsString>,
    out: &mut (impl Write + Send),
) -> Result<(), Error> {
    let mut help = HELP;
    let Some(mut args) = parse(args, &mut help).map_err(|e| Error::Usage(help, e.to_string()))?
    else {
        let _ = out.write_all(help.as_bytes());
        return Ok(());
    };
    if args.cmd == Cmd::Update {
        let message = update::update(
            "tervay/wpilog2json",
            "wpilog2json",
            env!("CARGO_PKG_VERSION"),
        )
        .map_err(Error::Fatal)?;
        let _ = writeln!(out, "{message}");
        return Ok(());
    }
    let shown = args.file.display().to_string();
    if remote::is_url(&shown) {
        args.file = remote::fetch(&shown, args.redownload).map_err(Error::Fatal)?;
    }
    if !args.file.is_file() {
        return Err(Error::Fatal(format!("{shown} not found")));
    }
    let is_hoot = args
        .file
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("hoot"));
    let converted = match is_hoot && args.owlet {
        true => Some(owlet::to_wpilog(&args.file).map_err(Error::Fatal)?),
        false => None,
    };
    let path = converted.as_ref().map_or(args.file.as_path(), |t| &t.0);
    let log = match is_hoot && !args.owlet {
        true => Log::Hoot(hoot::Hoot::open(&args.file).map_err(Error::Fatal)?),
        false => Log::open_wpilog(path, &shown).map_err(Error::Fatal)?,
    };
    let result = match &log {
        Log::Wpilog(buf) => {
            let chunk = par::chunk(buf.len());
            match args.cmd {
                Cmd::Info => write_info(&log, &shown, &par::info(buf, chunk, &args.filter), out),
                Cmd::Read => par::read(&par::Plan::new(buf, chunk), &args, out),
                Cmd::Snapshot => par::snapshot(buf, chunk, &args.filter, args.at, out),
                Cmd::Stats => write_stats(par::stats(buf, chunk, &args), out),
                Cmd::Update => unreachable!(),
            }
        }
        Log::Hoot(_) => match args.cmd {
            Cmd::Info => info(&log, &shown, &args.filter, out),
            Cmd::Read => read(&log, &args, out),
            Cmd::Snapshot => snapshot(&log, &args.filter, args.at, out),
            Cmd::Stats => stats(&log, &args, out),
            Cmd::Update => unreachable!(),
        },
    };
    // Unmapping a big log that many threads have read takes milliseconds, which the process
    // needn't wait for when it exits next. A converted log is unmapped first, so its temporary file
    // can be removed.
    match converted {
        None => drop(std::thread::spawn(move || drop(log))),
        Some(temp) => drop((log, temp)),
    }
    match result.and_then(|_| out.flush()) {
        Err(e) if e.kind() == ErrorKind::BrokenPipe => Ok(()),
        r => r.map_err(|e| Error::Fatal(e.to_string())),
    }
}
