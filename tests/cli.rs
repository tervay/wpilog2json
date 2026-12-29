mod wpilog;

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use serde_json::{Value, json};
use wpilog::{Writer, lp, save};

const INNER: &str = "double x;double y";
const OUTER: &str = "Inner pos; enum {OFF=0, ON=1} int8 mode; uint8 a:3; uint8 b:5; bool c:1; int16 s:4; char tag[4]; float vals[2]";
const S: u64 = 1_000_000;

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_wpilog2json"))
        .args(args)
        .output()
        .unwrap()
}

fn stdout(args: &[&str]) -> String {
    let out = run(args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stderr.is_empty());
    String::from_utf8(out.stdout).unwrap()
}

fn lines(args: &[&str]) -> Vec<Value> {
    stdout(args)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn read(args: &[&str]) -> Vec<Value> {
    lines(&[&["read"], args].concat())
}

fn values(log: &str, name: &str) -> Vec<Value> {
    read(&[log, "-e", name])
        .into_iter()
        .map(|r| r["value"].clone())
        .collect()
}

fn info(log: &str) -> Value {
    serde_json::from_str(&stdout(&["info", log])).unwrap()
}

fn names(records: &[Value]) -> BTreeSet<&str> {
    records
        .iter()
        .map(|r| r["name"].as_str().unwrap())
        .collect()
}

fn f64s(values: &[f64]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn f32s(values: &[f32]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn main_log() -> &'static str {
    static LOG: OnceLock<String> = OnceLock::new();
    LOG.get_or_init(|| {
        let mut w = Writer::new("extra");
        let mut start = |name: &str, ty: &str| w.start(name, ty, &format!(r#"{{"src":"{name}"}}"#));
        let ids: Vec<u32> = [
            ("/.schema/struct:Inner", "structschema"),
            ("/.schema/struct:Outer", "structschema"),
            ("/.schema/struct:Broken", "structschema"),
            ("/bool", "boolean"),
            ("/int", "int64"),
            ("/float", "float"),
            ("/double", "double"),
            ("/string", "string"),
            ("/bools", "boolean[]"),
            ("/ints", "int64[]"),
            ("/floats", "float[]"),
            ("/doubles", "double[]"),
            ("/strings", "string[]"),
            ("/json", "json"),
            ("/outer", "struct:Outer"),
            ("/inners", "struct:Inner[]"),
            ("/early", "struct:Inner"),
            ("/missing", "struct:Missing"),
            ("/broken", "struct:Broken"),
            ("/raw", "raw"),
        ]
        .iter()
        .map(|(name, ty)| start(name, ty))
        .collect();
        let [
            inner,
            outer,
            broken,
            b,
            i,
            f,
            d,
            s,
            bs,
            is,
            fs,
            ds,
            ss,
            j,
            o,
            inners,
            early,
            missing,
            brk,
            raw,
        ] = ids[..]
        else {
            unreachable!()
        };
        w.append(early, S, &f64s(&[7.0, 8.0]));
        w.append(inner, 2, INNER.as_bytes());
        w.append(outer, 2, OUTER.as_bytes());
        w.append(broken, 2, b"Missing m;double x");
        for (t, v) in [
            (1, 1.0),
            (2, 2.0),
            (3, 3.0),
            (4, f64::NAN),
            (5, f64::INFINITY),
        ] {
            w.append(d, t * S, &v.to_le_bytes());
        }
        w.append(b, S, &[1]);
        w.append(i, S, &(-42i64).to_le_bytes());
        w.append(f, S, &0.25f32.to_le_bytes());
        w.append(s, S, "héllo".as_bytes());
        w.append(bs, S, &[1, 0]);
        w.append(is, S, &[1i64.to_le_bytes(), (-2i64).to_le_bytes()].concat());
        w.append(fs, S, &f32s(&[0.5, f32::NAN]));
        w.append(ds, S, &f64s(&[1.5, f64::NEG_INFINITY]));
        w.append(
            ss,
            S,
            &[&2u32.to_le_bytes()[..], &lp(b"a"), &lp(b"b")].concat(),
        );
        w.append(j, S, br#"{"k": [1, 2]}"#);
        let outer_bytes = [
            &f64s(&[1.5, -2.0])[..],
            &[1, 5 | 17 << 3, 1],
            &13i16.to_le_bytes(),
            b"ab\0\0",
            &f32s(&[0.5, 2.5]),
        ]
        .concat();
        w.append(o, S, &outer_bytes);
        w.append(inners, S, &f64s(&[1.0, 2.0, 3.0, 4.0]));
        w.append(missing, S, &[1, 2]);
        w.append(brk, S, &[3, 4]);
        w.append(raw, S, &[0xde, 0xad]);
        save("main.wpilog", &w.buf)
    })
}

#[test]
fn every_value_type() {
    let cases = [
        ("/bool", json!([true])),
        ("/int", json!([-42])),
        ("/float", json!([0.25])),
        ("/double", json!([1.0, 2.0, 3.0, null, null])),
        ("/string", json!(["héllo"])),
        ("/bools", json!([[true, false]])),
        ("/ints", json!([[1, -2]])),
        ("/floats", json!([[0.5, null]])),
        ("/doubles", json!([[1.5, null]])),
        ("/strings", json!([["a", "b"]])),
        ("/json", json!([{"k": [1, 2]}])),
        ("/raw", json!(["dead"])),
    ];
    for (name, expected) in cases {
        assert_eq!(Value::from(values(main_log(), name)), expected, "{name}");
    }
}

#[test]
fn structs() {
    let outer = json!({"pos": {"x": 1.5, "y": -2.0}, "mode": "ON", "a": 5, "b": 17, "c": true, "s": -3, "tag": "ab", "vals": [0.5, 2.5]});
    assert_eq!(values(main_log(), "/outer"), [outer]);
    assert_eq!(
        values(main_log(), "/inners"),
        [json!([{"x": 1.0, "y": 2.0}, {"x": 3.0, "y": 4.0}])]
    );
}

#[test]
fn data_before_schema() {
    assert_eq!(values(main_log(), "/early"), [json!({"x": 7.0, "y": 8.0})]);
}

#[test]
fn missing_schemas_print_hex() {
    assert_eq!(values(main_log(), "/missing"), ["0102"]);
    assert_eq!(values(main_log(), "/broken"), ["0304"]);
}

#[test]
fn info_lists_entries() {
    let info = info(main_log());
    assert_eq!(info["file"], main_log());
    assert_eq!(info["extraHeader"], "extra");
    assert_eq!(
        (info["start"].as_f64(), info["end"].as_f64()),
        (Some(1.0), Some(5.0))
    );
    let entries = info["entries"].as_array().unwrap();
    assert!(
        entries
            .iter()
            .all(|e| !e["name"].as_str().unwrap().starts_with("/.schema"))
    );
    let double = entries.iter().find(|e| e["name"] == "/double").unwrap();
    assert_eq!(
        double,
        &json!({"name": "/double", "type": "double", "metadata": {"src": "/double"}, "count": 5, "first": 1.0, "last": 5.0})
    );
}

#[test]
fn info_metadata() {
    let mut w = Writer::new("");
    let cases = [
        (r#"{"unit":"Volt"}"#, json!({"unit": "Volt"})),
        ("", json!("")),
        ("plain text", json!("plain text")),
        ("42", json!("42")),
        ("[1]", json!("[1]")),
    ];
    for (n, (meta, _)) in cases.iter().enumerate() {
        let id = w.start(&format!("/{n}"), "double", meta);
        w.append(id, S, &1.0f64.to_le_bytes());
    }
    let id = w.start("/set", "double", "old");
    w.set_metadata(id, r#"{"unit":"m"}"#);
    w.append(id, S, &1.0f64.to_le_bytes());
    w.set_metadata(id, "ignored after data");
    let info = info(&save("metadata.wpilog", &w.buf));
    let metadata: Vec<&Value> = info["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| &e["metadata"])
        .collect();
    let expected: Vec<Value> = cases
        .into_iter()
        .map(|(_, v)| v)
        .chain([json!({"unit": "m"})])
        .collect();
    assert_eq!(metadata, expected.iter().collect::<Vec<_>>());
}

#[test]
fn filters() {
    let window = read(&[main_log(), "-e", "/doub*", "--start", "2", "--end", "4"]);
    assert_eq!(
        window
            .iter()
            .map(|r| r["t"].as_f64().unwrap())
            .collect::<Vec<_>>(),
        [2.0, 3.0, 4.0]
    );
    assert_eq!(
        names(&read(&[main_log(), "-e", "/bool*", "-e", "/int"])),
        BTreeSet::from(["/bool", "/bools", "/int"])
    );
    assert_eq!(read(&[main_log(), "--limit", "3"]).len(), 3);
    assert_eq!(
        names(&read(&[main_log(), "-e", "/bool*", "-x", "/bools"])),
        BTreeSet::from(["/bool"])
    );
}

#[test]
fn every() {
    let times: Vec<f64> = read(&[main_log(), "-e", "/d*", "--every", "1.5"])
        .iter()
        .map(|r| r["t"].as_f64().unwrap())
        .collect();
    assert_eq!(times, [1.0, 3.0, 5.0, 1.0]);
}

#[test]
fn info_filters() {
    let info: Value = serde_json::from_str(&stdout(&[
        "info",
        main_log(),
        "-e",
        "/d*",
        "-x",
        "/doubles",
    ]))
    .unwrap();
    assert_eq!(
        info["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| &e["name"])
            .collect::<Vec<_>>(),
        ["/double"]
    );
}

#[test]
fn snapshot() {
    let at = |t: &str| lines(&["snapshot", main_log(), "--at", t, "-e", "/d*"]);
    assert_eq!(
        at("3.5"),
        [
            json!({"t": 3.0, "name": "/double", "value": 3.0}),
            json!({"t": 1.0, "name": "/doubles", "value": [1.5, null]})
        ]
    );
    assert_eq!(at("0.5"), Vec::<Value>::new());
}

#[test]
fn stats() {
    let stats = |args: &[&str]| lines(&[&["stats", main_log()], args].concat());
    assert_eq!(
        stats(&["-e", "/double"]),
        [json!({"name": "/double", "count": 3, "min": 1.0, "max": 3.0, "mean": 2.0})]
    );
    assert_eq!(
        stats(&["-e", "/double", "--start", "2"]),
        [json!({"name": "/double", "count": 2, "min": 2.0, "max": 3.0, "mean": 2.5})]
    );
    assert_eq!(
        names(&stats(&[])),
        BTreeSet::from(["/double", "/float", "/int"])
    );
}

#[test]
fn prefixed_schemas() {
    let mut w = Writer::new("");
    let ids: Vec<u32> = [
        ("/.schema/struct:Inner", "structschema"),
        ("/.schema/struct:Only", "structschema"),
        ("NT:/.schema/struct:Inner", "structschema"),
        ("NT:/.schema/struct:Pair", "structschema"),
        ("/inner", "struct:Inner"),
        ("NT:/inner", "struct:Inner"),
        ("NT:/pair", "struct:Pair"),
    ]
    .iter()
    .map(|(name, ty)| w.start(name, ty, ""))
    .collect();
    w.append(ids[0], 1, INNER.as_bytes());
    w.append(ids[1], 1, b"int8 v");
    w.append(ids[2], 1, b"float x;float y");
    w.append(ids[3], 1, b"Inner a;Only b");
    w.append(ids[4], S, &f64s(&[1.0, 2.0]));
    w.append(ids[5], S, &f32s(&[3.0, 4.0]));
    w.append(ids[6], S, &[&f32s(&[5.0, 6.0])[..], &[-7i8 as u8]].concat());
    let log = save("prefixed.wpilog", &w.buf);
    assert_eq!(values(&log, "/inner"), [json!({"x": 1.0, "y": 2.0})]);
    assert_eq!(values(&log, "NT:/inner"), [json!({"x": 3.0, "y": 4.0})]);
    assert_eq!(
        values(&log, "NT:/pair"),
        [json!({"a": {"x": 5.0, "y": 6.0}, "b": {"v": -7}})]
    );
    assert_eq!(
        names(&read(&[&log])),
        BTreeSet::from(["/inner", "NT:/inner", "NT:/pair"])
    );
    let entries: Vec<Value> = info(&log)["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].clone())
        .collect();
    assert_eq!(entries, ["/inner", "NT:/inner", "NT:/pair"]);
}

#[test]
fn finished_entries_are_skipped() {
    let mut w = Writer::new("");
    let id = w.start("/d", "double", "");
    w.append(id, S, &1.0f64.to_le_bytes());
    w.finish(id);
    w.append(id, 2 * S, &2.0f64.to_le_bytes());
    let log = save("finished.wpilog", &w.buf);
    assert_eq!(values(&log, "/d"), [1.0]);
    assert_eq!(info(&log)["entries"][0]["count"], 1);
}

#[test]
fn truncated_log_stops_at_last_full_record() {
    let mut w = Writer::new("");
    let id = w.start("/d", "double", "");
    for t in 1..=3 {
        w.append(id, t * S, &(t as f64).to_le_bytes());
    }
    let log = save("truncated.wpilog", &w.buf[..w.buf.len() - 3]);
    let times: Vec<f64> = read(&[&log])
        .iter()
        .map(|r| r["t"].as_f64().unwrap())
        .collect();
    assert_eq!(times, [1.0, 2.0]);
}

#[test]
fn help() {
    let cases: [(&[&str], &str); 8] = [
        (&["--help"], "Read WPILib"),
        (&["-h"], "Read WPILib"),
        (&["info", "--help"], "List entries"),
        (&["read", "-h"], "Print records"),
        (&["read", "x.wpilog", "--help"], "Print records"),
        (&["snapshot", "-h"], "Print each entry's latest"),
        (&["stats", "-h"], "Print count"),
        (&["update", "--help"], "Replace this executable"),
    ];
    for (args, first) in cases {
        assert!(stdout(args).starts_with(first), "{args:?}");
    }
}

#[test]
fn version() {
    let expected = concat!("wpilog2json ", env!("CARGO_PKG_VERSION"), "\n");
    assert_eq!(stdout(&["--version"]), expected);
    assert_eq!(stdout(&["-V"]), expected);
}

#[test]
fn usage_errors() {
    let log = main_log();
    let cases: [&[&str]; 15] = [
        &[],
        &["bogus"],
        &["read"],
        &["read", log, "--frob"],
        &["read", log, "--limit", "-1"],
        &["read", log, "--start", "abc"],
        &["read", log, "-e"],
        &["read", log, "--at", "1"],
        &["info", log, "extra"],
        &["info", log, "--start", "1"],
        &["snapshot", log],
        &["snapshot", log, "--at", "1", "--start", "0"],
        &["stats", log, "--every", "1"],
        &["update", "foo"],
        &["update", "-e", "x"],
    ];
    for args in cases {
        let out = run(args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(out.stdout.is_empty(), "{args:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).starts_with("error: "),
            "{args:?}"
        );
    }
}

#[test]
fn file_errors() {
    let not_wpilog = save("not.wpilog", b"hello");
    for (args, message) in [
        (
            ["info", "nope.wpilog"],
            "error: nope.wpilog not found\n".to_string(),
        ),
        (
            ["read", not_wpilog.as_str()],
            format!("error: {not_wpilog} is not a valid wpilog file\n"),
        ),
    ] {
        let out = run(&args);
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        assert_eq!(String::from_utf8_lossy(&out.stderr), message);
    }
}

#[test]
fn hoot_errors() {
    let mut old = [0; 81];
    old[70] = 5;
    let mut newer = std::fs::read(fixture("hoot-c21.hoot")).unwrap();
    newer[70] = 22;
    let cases: [(&[u8], &str, &[&str]); 4] = [
        (&old, "before Phoenix 2024", &[]),
        (&old, "before Phoenix 2024", &["--owlet"]),
        (b"short", "is not a valid hoot file", &[]),
        (
            &newer,
            "hoot compliancy 22 is not supported natively; rerun with --owlet",
            &[],
        ),
    ];
    for (i, (bytes, message, flags)) in cases.into_iter().enumerate() {
        let out = run(&[&["info", &save(&format!("err{i}.HOOT"), bytes)], flags].concat());
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(message),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

fn fixture(name: &str) -> String {
    format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"))
}

fn at(log: &str, name: &str, t: f64) -> Value {
    read(&[log, "-e", name])
        .into_iter()
        .find(|r| r["t"] == t)
        .map(|r| r["value"].clone())
        .unwrap_or_default()
}

#[test]
fn hoot_c19_custom_signals() {
    let log = fixture("hoot-c19.hoot");
    let strs: Vec<String> = values(&log, "str")
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    let expected = [
        ("A", 64),
        ("B", 63),
        ("C", 65),
        ("D", 66),
        ("E", 64),
        ("F", 2),
        ("G", 66),
    ];
    assert_eq!(strs, expected.map(|(c, n)| c.repeat(n)));
    assert_eq!(
        values(&log, "ints")[4..],
        [
            json!([-84, -71, -58, -45, -32, -19, -6, 7]),
            json!([]),
            json!([-126, -113, -100, -87, -74, -61, -48, -35])
        ]
    );
    // Timestamps past 32 bits of microseconds.
    assert_eq!(at(&log, "highTimestamp", 5000.330247), json!(-15.75));
    let i = info(&log);
    assert_eq!(i["extraHeader"], "Simulation");
    assert_eq!(
        i["entries"][0],
        json!({"name": "highTimestamp", "type": "double", "metadata": {"units": "V"}, "count": 7, "first": 5000.199977, "last": 5000.456261})
    );
}

#[test]
fn hoot_c21_device_and_custom_signals() {
    let log = fixture("hoot-c21.hoot");
    let position = read(&[&log, "-e", "Phoenix6/sim/TalonFX-9/Position"]);
    assert_eq!(
        position
            .iter()
            .rfind(|r| r["t"].as_f64().unwrap() < 0.820839)
            .unwrap()["value"],
        json!(0.85400390625)
    );
    assert_eq!(
        at(&log, "Phoenix6/sim/TalonFX-9/Position", 0.820839),
        json!(-2.68701171875)
    );
    assert_eq!(values(&log, "names")[0], json!(["a", "beta", "µ", ""]));
    assert_eq!(
        values(&log, "varying")[..3],
        [
            json!(["abcd", "α"]),
            json!(["w", "longer"]),
            json!(["abcd", "α"])
        ]
    );
    let entries = &info(&log)["entries"];
    let entry = |name: &str| {
        entries
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"] == name)
            .unwrap()
            .clone()
    };
    assert_eq!(entry("voltage")["metadata"], json!({"units": "V"}));
    assert_eq!(
        entry("Phoenix6/sim/TalonFX-9/Velocity")["metadata"],
        json!({"units": "rotations per second"})
    );
    assert_eq!(
        entry("Phoenix6/sim/TalonFX-9/ControlMode")["type"],
        "string"
    );
}

#[test]
fn hoot_matches_owlet_export() {
    // Owlet 26.70.0's export of hoot-c21.hoot. Owlet exports fewer samples, but each one it does must match.
    let key = |r: &Value| {
        (
            r["name"].as_str().unwrap().to_string(),
            r["t"].to_string(),
            r["value"].to_string(),
        )
    };
    let native: BTreeSet<_> = read(&[&fixture("hoot-c21.hoot")]).iter().map(key).collect();
    let owlet = read(&[&fixture("hoot-c21.owlet-26.70.0.wpilog")]);
    assert!(owlet.len() > 8000);
    for r in &owlet {
        assert!(native.contains(&key(r)), "{r}");
    }
    let types = |log: &str| -> BTreeSet<(String, String)> {
        info(log)["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| {
                (
                    e["name"].as_str().unwrap().into(),
                    e["type"].as_str().unwrap().into(),
                )
            })
            .collect()
    };
    assert_eq!(
        types(&fixture("hoot-c21.hoot")),
        types(&fixture("hoot-c21.owlet-26.70.0.wpilog"))
    );
}

#[test]
fn hoot_c19_bus_name_from_header() {
    let rio = fixture("hoot-c19-rio.hoot");
    let buses = |log: &str| -> BTreeSet<String> {
        info(log)["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| {
                Some(
                    e["name"]
                        .as_str()?
                        .strip_prefix("Phoenix6/")?
                        .split('/')
                        .next()?
                        .to_string(),
                )
            })
            .collect()
    };
    assert_eq!(buses(&rio), BTreeSet::from(["rio".to_string()]));
    assert!(!values(&rio, "Phoenix6/rio/TalonFX-16/Velocity").is_empty());
    assert_eq!(
        values(&rio, "Phoenix6/rio/TalonFX-16/DeviceTemp"),
        vec![json!(27.0); 3]
    );
    assert_eq!(
        values(&rio, "Phoenix6/rio/TalonFX-16/ControlMode"),
        vec![json!("DisabledOutput"); 3]
    );
    let mut canivore = std::fs::read(&rio).unwrap();
    canivore[..64].fill(0);
    canivore[..11].copy_from_slice(b"581CANivore");
    let canivore = save("canivore.hoot", &canivore);
    assert_eq!(
        buses(&canivore),
        BTreeSet::from(["581CANivore".to_string()])
    );
    assert_eq!(info(&canivore)["extraHeader"], "581CANivore");
}

#[test]
fn hoot_talon_pid_faults_and_resets() {
    let log = fixture("hoot-c21-talon-probe.hoot");
    let talon = |signal: &str, t: f64| at(&log, &format!("Phoenix6/sim/TalonFX-9/{signal}"), t);
    assert_eq!(talon("PIDTorqueCurrent_FeedForward", 2.180909), json!(-8.6));
    assert_eq!(talon("PIDPosition_Reference", 2.180909), json!(10000.0));
    assert_eq!(talon("PIDVelocity_ClosedLoopError", 2.180909), json!(-2.75));
    assert_eq!(
        talon("ControlMode", 2.180909),
        json!("MotionMagicExpoVoltage")
    );
    assert_eq!(talon("FaultField", 2.190909), json!(0x8200_0201u32 as f64));
    assert_eq!(
        talon("StickyFaultField", 2.190909),
        json!(0x0401_0004 as f64)
    );
    assert_eq!(talon("Fault_RotorFault1", 2.190909), json!(1.0));
    assert_eq!(talon("StickyFault_RotorFault1", 2.190909), json!(0.0));
    assert_eq!(talon("Fault_RotorFault2", 2.190909), json!(0.0));
    assert_eq!(talon("StickyFault_RotorFault2", 2.190909), json!(1.0));
    // Startup frames count only after the device has sent telemetry, separately on each bus.
    let resets = |bus: &str| -> Vec<(f64, i64)> {
        read(&[&log, "-e", &format!("Phoenix6/{bus}/TalonFX-9/ResetCount")])
            .iter()
            .map(|r| (r["t"].as_f64().unwrap(), r["value"].as_i64().unwrap()))
            .collect()
    };
    assert_eq!(resets("sim"), [(0.131005, 0), (0.1311, 1), (0.1314, 2)]);
    assert_eq!(resets("aux"), [(0.1312, 0), (0.1313, 1)]);
}

#[test]
fn hoot_structs() {
    let log = fixture("hoot-structs.hoot");
    let poses = read(&[&log, "-e", "poses"]);
    assert_eq!(
        info(&log)["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"] == "poses")
            .unwrap()["type"],
        "struct:Pose2d[]"
    );
    let pose =
        |x: f64, y: f64, r: f64| json!({"translation": {"x": x, "y": y}, "rotation": {"value": r}});
    assert_eq!(poses[1]["value"], json!([pose(2.0, -1.0, 0.2)]));
    assert_eq!(
        poses[2]["value"],
        json!([pose(4.0, -2.0, 0.4), pose(6.0, -4.0, 0.5)])
    );
    let snap = lines(&["snapshot", &log, "--at", "100", "-e", "poses"]);
    assert_eq!(snap.len(), 1);
    assert!(snap[0]["value"].is_array());
}

#[test]
fn hoot_truncated_keeps_complete_records() {
    let bytes = std::fs::read(fixture("hoot-c19.hoot")).unwrap();
    let log = save("truncated.hoot", &bytes[..bytes.len() - 5]);
    assert_eq!(
        values(&log, "highTimestamp"),
        [-0.0, -5.25, -10.5, -15.75, -21.0, -26.25].map(|v| json!(v))
    );
}

#[test]
fn hoot_filters_limit_and_stats() {
    let log = fixture("hoot-c21.hoot");
    let records = read(&[&log, "-e", "Phoenix6/*", "-x", "*Fault*", "--limit", "25"]);
    assert_eq!(records.len(), 25);
    assert!(
        records
            .iter()
            .all(|r| r["name"].as_str().unwrap().starts_with("Phoenix6/")
                && !r["name"].as_str().unwrap().contains("Fault"))
    );
    let stats = lines(&["stats", &log, "-e", "*/SupplyVoltage"]);
    assert_eq!(
        names(&stats),
        BTreeSet::from(["Phoenix6/sim/TalonFX-9/SupplyVoltage"])
    );
    assert!(stats[0]["count"].as_u64().unwrap() > 0);
}

#[test]
fn broken_pipe_exits_quietly() {
    let mut w = Writer::new("");
    let id = w.start("/d", "double", "");
    for t in 0..200_000 {
        w.append(id, t, &0.5f64.to_le_bytes());
    }
    let log = save("big.wpilog", &w.buf);
    let mut child = Command::new(env!("CARGO_BIN_EXE_wpilog2json"))
        .args(["read", &log])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdout
        .take()
        .unwrap()
        .read_exact(&mut [0; 16])
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    assert!(
        out.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Serves `body` with `status` to every request on a local port; returns the base URL and a request counter.
fn serve(status: &str, body: Vec<u8>) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let (status, counter) = (status.to_string(), hits.clone());
    std::thread::spawn(move || {
        for mut conn in listener.incoming().flatten() {
            let mut request = Vec::new();
            let mut byte = [0];
            while !request.ends_with(b"\r\n\r\n") && conn.read(&mut byte).unwrap_or(0) == 1 {
                request.push(byte[0]);
            }
            counter.fetch_add(1, Ordering::SeqCst);
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = conn.write_all(head.as_bytes());
            let _ = conn.write_all(&body);
        }
    });
    (url, hits)
}

/// Runs wpilog2json with its temp dir set to a fresh folder named `tmp`.
fn run_in(tmp: &str, args: &[&str]) -> Output {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(tmp);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    run_with_tmp(&dir, args)
}

fn run_with_tmp(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_wpilog2json"))
        .args(args)
        .env("TMPDIR", dir)
        .output()
        .unwrap()
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    e.write_all(bytes).unwrap();
    e.finish().unwrap()
}

fn info_without_file(out: &Output) -> Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut v: Value = serde_json::from_slice(&out.stdout).unwrap();
    v.as_object_mut().unwrap().remove("file");
    v
}

#[test]
fn remote_gzipped_and_plain_logs() {
    let raw = std::fs::read(main_log()).unwrap();
    let mut local = info(main_log());
    local.as_object_mut().unwrap().remove("file");
    for (tmp, body) in [("remote-gz", gzip(&raw)), ("remote-plain", raw.clone())] {
        let (base, hits) = serve("200 OK", body);
        let url = format!("{base}/api/logs/download?key=event/x/main.wpilog.gz");
        let out = run_in(tmp, &["info", &url]);
        assert_eq!(info_without_file(&out), local, "{tmp}");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "{tmp}");
    }
}

#[test]
fn remote_cache_and_redownload() {
    let (base, hits) = serve("200 OK", gzip(&std::fs::read(main_log()).unwrap()));
    let url = format!("{base}/logs/main.wpilog.gz");
    let first = run_in("remote-cache", &["info", &url]);
    assert!(String::from_utf8_lossy(&first.stderr).contains("downloading"));
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("remote-cache");
    let second = run_with_tmp(&dir, &["info", &url]);
    assert_eq!(info_without_file(&second), info_without_file(&first));
    assert!(second.stderr.is_empty());
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let again = run_with_tmp(&dir, &["info", &url, "--redownload"]);
    assert_eq!(info_without_file(&again), info_without_file(&first));
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[test]
fn remote_http_error() {
    let (base, _) = serve("404 Not Found", b"nope".to_vec());
    let url = format!("{base}/missing.wpilog");
    let out = run_in("remote-404", &["info", &url]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("cannot download"));
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("remote-404")
        .join("wpilog2json");
    let left = std::fs::read_dir(&dir).into_iter().flatten().count();
    assert_eq!(left, 0);
}

#[test]
fn wpilogxz_matches_uncompressed_log() {
    let compressed = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/sample.wpilogxz"
    );
    let mut writer = Writer::new("xz test");
    let speed = writer.start("/speed", "double", "");
    writer.append(speed, S, &1.25f64.to_le_bytes());
    writer.append(speed, 2 * S, &3.5f64.to_le_bytes());
    let plain = save("xz-test.wpilog", &writer.buf);

    let mut expected = info(&plain);
    expected["file"] = json!(compressed);
    assert_eq!(info(compressed), expected);
    for (command, options) in [
        ("read", &[][..]),
        ("stats", &[][..]),
        ("snapshot", &["--at", "1.5"][..]),
    ] {
        assert_eq!(
            stdout(&[&[command, compressed], options].concat()),
            stdout(&[&[command, &plain], options].concat()),
        );
    }

    let bytes = include_bytes!("fixtures/sample.wpilogxz");
    let (base, hits) = serve("200 OK", bytes.to_vec());
    let url = format!("{base}/sample.wpilogxz?token=test");
    expected.as_object_mut().unwrap().remove("file");
    assert_eq!(
        info_without_file(&run_in("remote-xz", &["info", &url])),
        expected
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    let truncated = save("truncated.wpilogxz", &bytes[..bytes.len() - 4]);
    let out = run(&["info", &truncated]);
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("cannot decompress"));
}

#[cfg(unix)]
#[test]
fn ssh_download_cache_and_failed_refresh() {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("ssh-download");
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let ssh = dir.join("ssh");
    fs::write(
        &ssh,
        r#"#!/bin/sh
while [ "$#" -gt 0 ] && [ "$1" != nas ]; do shift; done
[ "$#" -gt 0 ] || exit 2
shift
sh -c "$*" || exit $?
if [ "$FAIL_TRANSFER" = 1 ]; then
    printf '%s\n' 'connection closed' >&2
    exit 255
fi
"#,
    )
    .unwrap();
    fs::set_permissions(&ssh, fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::join_paths(
        std::iter::once(dir.clone())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    )
    .unwrap();
    let log = dir.join("drive's match #1.wpilog");
    let zipped = log.with_extension("wpilog.gz");
    let bytes = fs::read(main_log()).unwrap();
    fs::write(&log, &bytes).unwrap();
    fs::write(&zipped, gzip(&bytes)).unwrap();
    let run = |source: &str, refresh: bool, fail: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wpilog2json"));
        command
            .env("PATH", &path)
            .env("TMPDIR", &dir)
            .env("FAIL_TRANSFER", if fail { "1" } else { "0" })
            .args(["info", source]);
        if refresh {
            command.arg("--redownload");
        }
        command.output().unwrap()
    };

    let mut expected = info(main_log());
    expected.as_object_mut().unwrap().remove("file");
    let replacement = Writer::new("refreshed log").buf;
    for (file, new_bytes) in [(&log, replacement.clone()), (&zipped, gzip(&replacement))] {
        let source = format!("ssh://nas{}", file.display());
        let first = run(&source, false, false);
        assert_eq!(info_without_file(&first), expected);
        let first: Value = serde_json::from_slice(&first.stdout).unwrap();
        assert_eq!(first["file"], source);

        fs::write(file, new_bytes).unwrap();
        let failed = run(&source, true, true);
        assert!(!failed.status.success());
        assert!(String::from_utf8_lossy(&failed.stderr).contains("connection closed"));
        assert_eq!(info_without_file(&run(&source, false, true)), expected);
        let refreshed = info_without_file(&run(&source, true, false));
        assert_eq!(refreshed["extraHeader"], "refreshed log");
    }
}
