//! Streaming decoder for CTRE hoot logs (compliancy 19 and 21).
//! A hoot file is an 80-byte header followed by one stream of static-Huffman-coded bytes. Each record
//! is a short header and a payload, and each payload is stored as a byte-wise delta from the previous
//! payload with the same ID. The decoder turns records into the same events a wpilog produces, one at
//! a time, so memory stays bounded by the number of signals rather than the size of the file.

use std::collections::HashMap;
use std::hash::BuildHasherDefault;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::OnceLock;

use crate::{Event, Filter, IdHasher, IdMap, Record, SCHEMA_PREFIX};

const HEADER: usize = 80;

// Static Huffman codes in byte order, then the end-of-stream symbol. The leading 1 marks the code length.
const CODES: [u16; 257] = [
    0x3, 0x56, 0x15d, 0x2c7, 0x2f, 0x272, 0x24a, 0x223, 0x2bd, 0x58b, 0x57d, 0x54a, 0x5d1, 0x52f,
    0x51b, 0x52a, 0x224, 0x4eb, 0x54c, 0xb0, 0xbb, 0x53d, 0x4de, 0x4dc, 0x5d7, 0x4d9, 0x4d8, 0x4cf,
    0x536, 0x4cb, 0x4ca, 0x4cd, 0x292, 0x4cc, 0x49c, 0x49d, 0x528, 0x49a, 0x49f, 0x5d0, 0x58a,
    0x496, 0x490, 0x48f, 0x51a, 0x48a, 0x47f, 0x486, 0x546, 0x477, 0x46c, 0x472, 0x504, 0x473,
    0x470, 0x467, 0x570, 0x45d, 0x46b, 0x460, 0x4fd, 0x454, 0x455, 0x48e, 0x14e, 0x499, 0x5c,
    0x47e, 0x509, 0x479, 0x483, 0x59, 0x53c, 0x482, 0x47b, 0x478, 0x501, 0x47c, 0x489, 0x46f,
    0x537, 0x475, 0x474, 0x476, 0x515, 0x46a, 0x465, 0x462, 0x534, 0x464, 0x463, 0x461, 0x500,
    0x45c, 0x457, 0x485, 0x274, 0x44c, 0x2d, 0x54b, 0x4f4, 0x424, 0x426, 0x432, 0x521, 0x422,
    0x429, 0x547, 0x4f5, 0x42f, 0x434, 0x421, 0x522, 0x47a, 0x40d, 0x42c, 0x4fb, 0x435, 0x42d,
    0x420, 0x527, 0x819, 0x40e, 0x425, 0x508, 0x423, 0x42a, 0x54d, 0x80, 0x296, 0x28e, 0x28b,
    0x2a2, 0x288, 0x287, 0x289, 0x2b9, 0x286, 0x283, 0x285, 0x2a0, 0x281, 0x27f, 0x28f, 0x526,
    0x439, 0x42e, 0x428, 0x4f6, 0x40f, 0x431, 0x42b, 0x523, 0x427, 0x433, 0x430, 0x4f8, 0x436,
    0x437, 0x46d, 0x22f, 0x456, 0x438, 0x43a, 0x4f9, 0x43f, 0x43c, 0x43b, 0x52e, 0x43e, 0x44e,
    0x43d, 0x4f7, 0x444, 0x440, 0x450, 0x529, 0x44a, 0x445, 0x441, 0x4fa, 0x443, 0x442, 0x44b,
    0x535, 0x44d, 0x44f, 0x453, 0x4fc, 0x451, 0x452, 0x497, 0x14c, 0x98, 0x83, 0x94, 0x9a, 0x95,
    0x96, 0x46e, 0x571, 0x468, 0x466, 0x469, 0x505, 0x97, 0x471, 0x47d, 0x543, 0x480, 0x481, 0x484,
    0x514, 0x487, 0x488, 0x48b, 0x57c, 0x48d, 0x48c, 0x491, 0x520, 0x492, 0x493, 0x4df, 0x28c,
    0x4e7, 0x498, 0x49b, 0x52b, 0x49e, 0x4c8, 0x4c9, 0x5d6, 0x4ce, 0x4da, 0x4db, 0x542, 0x4dd,
    0x4e6, 0x4ea, 0x2ea, 0x2a7, 0x29f, 0x2a4, 0x2c6, 0x2bc, 0x2bf, 0x2c4, 0x138, 0x2e9, 0x102,
    0x116, 0x13b, 0x13c, 0x82, 0x55, 0x818,
];
const EOS: u16 = 256;
const MAX_CODE: u32 = 11;

// For every 11-bit window, the symbol whose code it starts with, and that code's length in bits 9 and up.
static PREFIXES: [u16; 1 << MAX_CODE] = {
    let mut table = [0u16; 1 << MAX_CODE];
    let mut symbol = 0;
    while symbol < CODES.len() {
        let (mut bits, mut prefix, mut len) = (CODES[symbol], 0usize, 0u32);
        while bits > 1 {
            prefix = prefix << 1 | (bits & 1) as usize;
            len += 1;
            bits >>= 1;
        }
        let mut i = prefix;
        while i < table.len() {
            table[i] = (len << 9) as u16 | symbol as u16;
            i += 1 << len;
        }
        symbol += 1;
    }
    table
};

struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    bits: u64,
    buffered: u32,
}

impl BitReader<'_> {
    /// Bits not yet decoded.
    fn remaining(&self) -> u64 {
        (self.data.len() - self.pos) as u64 * 8 + self.buffered as u64
    }

    /// Consumes a run of up to `max` zero bytes at once. Byte 0's code is the single bit 1, so a run of
    /// unchanged payload bytes (delta 0) is a run of 1 bits.
    #[inline]
    fn zeros(&mut self, max: usize) -> usize {
        self.refill();
        let n = self.bits.trailing_ones().min(self.buffered).min(max as u32);
        self.bits = self.bits.checked_shr(n).unwrap_or(0);
        self.buffered -= n;
        n as usize
    }

    #[inline]
    fn refill(&mut self) {
        if self.buffered < MAX_CODE {
            if let Some(chunk) = self.data.get(self.pos..self.pos + 8) {
                // Bytes past the ones counted are ORed in again, unchanged, by the next refill.
                self.bits |= u64::from_le_bytes(chunk.try_into().unwrap()) << self.buffered;
                let n = (63 - self.buffered) / 8;
                self.pos += n as usize;
                self.buffered += n * 8;
            } else {
                while self.buffered <= 56 && self.pos < self.data.len() {
                    self.bits |= (self.data[self.pos] as u64) << self.buffered;
                    self.pos += 1;
                    self.buffered += 8;
                }
            }
        }
    }

    /// A byte, the end-of-stream symbol, or None when the input ends mid-code.
    #[inline]
    fn symbol(&mut self) -> Option<u16> {
        self.refill();
        let m = PREFIXES[(self.bits & ((1 << MAX_CODE) - 1)) as usize];
        let len = (m >> 9) as u32;
        // Zero-filled lookahead can run past the end, but the code itself must fit.
        if len == 0 || len > self.buffered {
            return None;
        }
        self.bits >>= len;
        self.buffered -= len;
        Some(m & 0x1ff)
    }

    fn byte(&mut self) -> Option<u8> {
        self.symbol().filter(|&s| s != EOS).map(|s| s as u8)
    }

    fn fill(&mut self, out: &mut [u8]) -> Option<()> {
        out.iter_mut().try_for_each(|b| self.byte().map(|v| *b = v))
    }
}

const CAN_LENGTHS: [usize; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 12, 16, 20, 24, 32, 48, 64];
const VALUE: u32 = 0xe0;
const NAME: u32 = 0xe1;
const UNIT: u32 = 0xe2;
const SCHEMA: u32 = 0xe3;
const SCHEMA_TYPE: u32 = 11;
const STRUCT_TYPE: u32 = 12;
const NETWORK_TYPE: u32 = 13;
const TALON_STARTUP: u32 = 0x0204_1c80;
const VALUE_TYPES: [&str; 11] = [
    "",
    "boolean",
    "int64",
    "float",
    "double",
    "string",
    "boolean[]",
    "int64[]",
    "float[]",
    "double[]",
    "string[]",
];

#[derive(Clone, Copy)]
enum Decode {
    Scale(f64),
    /// An unsigned field: raw * scale + offset.
    Offset(f64, f64),
    Enum(&'static [&'static str]),
    Func(fn(u32) -> f64),
}

struct CanField {
    name: String,
    unit: Option<&'static str>,
    bit: u32,
    width: u32,
    decode: Decode,
}

struct Frame {
    id: u32,
    device: &'static str,
    len: usize,
    fields: Vec<CanField>,
}

const ROT: &str = "rotations";
const RPS: &str = "rotations per second";
const RPS2: &str = "rotations per second²";

const CONTROL_MODES: &[&str] = &[
    "DisabledOutput",
    "NeutralOut",
    "StaticBrake",
    "DutyCycleOut",
    "PositionDutyCycle",
    "VelocityDutyCycle",
    "MotionMagicDutyCycle",
    "DutyCycleFOC",
    "PositionDutyCycleFOC",
    "VelocityDutyCycleFOC",
    "MotionMagicDutyCycleFOC",
    "VoltageOut",
    "PositionVoltage",
    "VelocityVoltage",
    "MotionMagicVoltage",
    "VoltageFOC",
    "PositionVoltageFOC",
    "VelocityVoltageFOC",
    "MotionMagicVoltageFOC",
    "TorqueCurrentFOC",
    "PositionTorqueCurrentFOC",
    "VelocityTorqueCurrentFOC",
    "MotionMagicTorqueCurrentFOC",
    "Follower",
    "Reserved",
    "CoastOut",
    "UnauthorizedDevice",
    "MusicTone",
    "MotionMagicVelocityDutyCycle",
    "MotionMagicVelocityDutyCycleFOC",
    "MotionMagicVelocityVoltage",
    "MotionMagicVelocityVoltageFOC",
    "MotionMagicVelocityTorqueCurrentFOC",
    "MotionMagicExpoDutyCycle",
    "MotionMagicExpoDutyCycleFOC",
    "MotionMagicExpoVoltage",
    "MotionMagicExpoVoltageFOC",
    "MotionMagicExpoTorqueCurrentFOC",
];
const BRIDGE_OUTPUTS: &[&str] = &[
    "BridgeReq_Coast",
    "BridgeReq_Brake",
    "",
    "",
    "",
    "",
    "BridgeReq_Trapez",
    "BridgeReq_FOCTorque",
    "BridgeReq_MusicTone",
    "BridgeReq_FOCEasy",
    "",
    "",
    "BridgeReq_FaultBrake",
    "BridgeReq_FaultCoast",
    "BridgeReq_ActiveBrake",
    "BridgeReq_VariableBrake",
];
const CONNECTED_MOTORS: &[&str] = &[
    "Unknown",
    "Falcon500_Integrated",
    "KrakenX60_Integrated",
    "KrakenX44_Integrated",
    "Minion_JST",
    "Brushed_AB",
    "Brushed_AC",
    "Brushed_BC",
    "NEO_JST",
    "NEO550_JST",
    "VORTEX_JST",
    "Custom Brushless",
];
const MOTOR_OUTPUT_STATUSES: &[&str] = &[
    "Unknown",
    "Off",
    "StaticBraking",
    "Motoring",
    "DiscordantMotoring",
    "RegenBraking",
];
const LIMIT_STATES: &[&str] = &["Closed To Ground", "Open"];
const ENABLE_STATES: &[&str] = &["Disabled", "Enabled"];
const POLARITIES: &[&str] = &["PositiveIsCounterClockwise", "PositiveIsClockwise"];
const FAULTS: &[&str] = &[
    "Hardware",
    "ProcTemp",
    "DeviceTemp",
    "Undervoltage",
    "BootDuringEnable",
    "UnlicensedFeatureInUse",
    "StaticBrakeDisabled",
    "UsingFusedCANcoderWhileUnlicensed",
    "SupplyCurrLimit",
    "StatorCurrLimit",
    "FusedSensorOutOfSync",
    "RemoteSensorDataInvalid",
    "MissingHardLimitRemote",
    "MissingSoftLimitRemote",
    "ForwardSoftLimit",
    "ReverseSoftLimit",
    "ForwardHardLimit",
    "ReverseHardLimit",
    "OverSupplyV",
    "UnstableSupplyV",
    "RemoteSensorPosOverflow",
    "MissingDifferentialFX",
    "RemoteSensorReset",
    "BridgeBrownout",
    "",
    "RotorFault1",
    "RotorFault2",
];

fn pid_float(raw: u32) -> f64 {
    (f32::from_bits(raw) as f64).clamp(-10_000.0, 10_000.0)
}

fn field(
    name: impl Into<String>,
    unit: Option<&'static str>,
    bit: u32,
    width: u32,
    decode: Decode,
) -> CanField {
    CanField {
        name: name.into(),
        unit,
        bit,
        width,
        decode,
    }
}

fn count(name: &str, bit: u32, width: u32) -> CanField {
    field(name, None, bit, width, Decode::Offset(1.0, 0.0))
}

fn motor_voltage() -> CanField {
    field("MotorVoltage", Some("V"), 2, 13, Decode::Scale(0.01))
}

fn currents(at: u32) -> [CanField; 3] {
    [
        field("StatorCurrent", Some("A"), at, 15, Decode::Scale(0.02)),
        field("SupplyCurrent", Some("A"), at + 15, 15, Decode::Scale(0.02)),
        field(
            "SupplyVoltage",
            Some("V"),
            at + 30,
            10,
            Decode::Offset(0.025, 4.0),
        ),
    ]
}

fn motion(at: u32) -> [CanField; 2] {
    [
        field(
            "Velocity",
            Some(RPS),
            at + 2,
            19,
            Decode::Scale(1.0 / 512.0),
        ),
        field(
            "Position",
            Some(ROT),
            at + 21,
            27,
            Decode::Scale(1.0 / 4096.0),
        ),
    ]
}

fn talon_status() -> Vec<CanField> {
    let mut f = vec![
        motor_voltage(),
        field("ForwardLimit", None, 29, 1, Decode::Enum(LIMIT_STATES)),
        field("ReverseLimit", None, 30, 1, Decode::Enum(LIMIT_STATES)),
        field(
            "AppliedRotorPolarity",
            None,
            31,
            1,
            Decode::Enum(POLARITIES),
        ),
        field(
            "DutyCycle",
            Some("fractional"),
            32,
            12,
            Decode::Scale(1.0 / 1024.0),
        ),
        field("BridgeOutput", None, 44, 4, Decode::Enum(BRIDGE_OUTPUTS)),
        field("TorqueCurrent", Some("A"), 48, 16, Decode::Scale(0.01)),
    ];
    f.extend(currents(64));
    f.extend([
        field("DeviceTemp", Some("℃"), 104, 8, Decode::Offset(1.0, 0.0)),
        field("ProcessorTemp", Some("℃"), 112, 8, Decode::Offset(1.0, 0.0)),
        field(
            "AncillaryDeviceTemp",
            Some("℃"),
            120,
            8,
            Decode::Offset(1.0, 0.0),
        ),
        field(
            "RotorVelocity",
            Some(RPS),
            130,
            19,
            Decode::Scale(1.0 / 512.0),
        ),
        field(
            "RotorPosition",
            Some(ROT),
            149,
            27,
            Decode::Scale(1.0 / 4096.0),
        ),
    ]);
    f.extend(motion(192));
    f.push(field(
        "Acceleration",
        Some(RPS2),
        240,
        14,
        Decode::Scale(0.25),
    ));
    // Each closed-loop output is exported in duty cycle, voltage and torque-current units.
    for (name, bit, width, volts, amps) in [
        ("IntegratedAccum", 256, 18, 0.01, 0.1),
        ("FeedForward", 274, 12, 0.02, 0.2),
        ("ProportionalOutput", 392, 18, 0.01, 0.1),
        ("DerivativeOutput", 410, 18, 0.01, 0.1),
        ("Output", 428, 18, 0.01, 0.1),
    ] {
        f.push(field(
            format!("PIDDutyCycle_{name}"),
            Some("fractional"),
            bit,
            width,
            Decode::Scale(1.0 / 1024.0),
        ));
        f.push(field(
            format!("PIDMotorVoltage_{name}"),
            Some("V"),
            bit,
            width,
            Decode::Scale(volts),
        ));
        f.push(field(
            format!("PIDTorqueCurrent_{name}"),
            Some("A"),
            bit,
            width,
            Decode::Scale(amps),
        ));
    }
    f.extend([
        field("ControlMode", None, 286, 6, Decode::Enum(CONTROL_MODES)),
        count("MotionMagicAtTarget", 315, 1),
        count("MotionMagicIsRunning", 316, 1),
        field("RobotEnable", None, 317, 1, Decode::Enum(ENABLE_STATES)),
        field("DeviceEnable", None, 318, 1, Decode::Enum(ENABLE_STATES)),
        field(
            "PIDPosition_Reference",
            Some(ROT),
            320,
            32,
            Decode::Func(pid_float),
        ),
        field(
            "PIDVelocity_Reference",
            Some(RPS),
            320,
            32,
            Decode::Func(pid_float),
        ),
        // The error omits the least significant mantissa bit of the float32.
        field(
            "PIDPosition_ClosedLoopError",
            Some(ROT),
            352,
            31,
            Decode::Func(|raw| pid_float(raw << 1)),
        ),
        field(
            "PIDVelocity_ClosedLoopError",
            Some(RPS),
            352,
            31,
            Decode::Func(|raw| pid_float(raw << 1)),
        ),
        field(
            "ConnectedMotor",
            None,
            386,
            4,
            Decode::Enum(CONNECTED_MOTORS),
        ),
        field(
            "ClosedLoopSlot",
            None,
            446,
            2,
            Decode::Func(|raw| raw.min(2) as f64),
        ),
        field(
            "PIDPosition_ReferenceSlope",
            Some(RPS),
            448,
            16,
            Decode::Scale(1.0 / 64.0),
        ),
        field(
            "PIDVelocity_ReferenceSlope",
            Some(RPS2),
            448,
            16,
            Decode::Scale(1.0 / 64.0),
        ),
        field(
            "MotorOutputStatus",
            None,
            465,
            3,
            Decode::Enum(MOTOR_OUTPUT_STATUSES),
        ),
    ]);
    f
}

fn faults() -> Vec<CanField> {
    let mut f = vec![
        count("FaultField", 0, 32),
        count("StickyFaultField", 32, 32),
    ];
    for (bit, name) in FAULTS.iter().enumerate().filter(|(_, n)| !n.is_empty()) {
        f.push(count(&format!("Fault_{name}"), bit as u32, 1));
        f.push(count(&format!("StickyFault_{name}"), bit as u32 + 32, 1));
    }
    f
}

/// Verified layouts of public device signals. The frame ID leaves out the logger flags and the CAN device number.
fn frames() -> &'static [Frame] {
    static FRAMES: OnceLock<Vec<Frame>> = OnceLock::new();
    FRAMES.get_or_init(|| {
        let talon = |id, len, fields| Frame {
            id,
            device: "TalonFX",
            len,
            fields,
        };
        let classic = [
            0x2042c40, 0x2042d40, 0x2042d80, 0x2042dc0, 0x2042e00, 0x2042e40, 0x2042e80, 0x2042ec0,
        ];
        let mut frames: Vec<Frame> = (0..)
            .zip(classic)
            .map(|(i, id)| {
                let fields = talon_status()
                    .into_iter()
                    .filter(|f| f.bit / 64 == i)
                    .map(|f| CanField {
                        bit: f.bit - 64 * i,
                        ..f
                    })
                    .collect();
                talon(id, 8, fields)
            })
            .collect();
        frames.extend([
            talon(0x2042b40, 64, talon_status()),
            talon(
                0x2046bc0,
                6,
                vec![
                    count("VersionBuild", 0, 8),
                    count("VersionBugfix", 8, 8),
                    count("VersionMinor", 16, 8),
                    count("VersionMajor", 24, 8),
                    count("Version", 0, 32),
                    count("IsProLicensed", 47, 1),
                ],
            ),
            talon(0x2044740, 8, faults()),
            talon(
                0x2043040,
                8,
                vec![
                    field("MotorKT", Some("Nm/A"), 2, 8, Decode::Offset(0.0001, 0.0)),
                    field("MotorKV", Some("RPM/V"), 10, 11, Decode::Offset(1.0, 0.0)),
                    field(
                        "MotorStallCurrent",
                        Some("A"),
                        21,
                        10,
                        Decode::Offset(1.0, 0.0),
                    ),
                ],
            ),
            Frame {
                id: 0x5042bc0,
                device: "CANcoder",
                len: 32,
                fields: vec![
                    field("Velocity", Some(RPS), 0, 19, Decode::Scale(1.0 / 512.0)),
                    field("Position", Some(ROT), 19, 27, Decode::Scale(1.0 / 4096.0)),
                    field(
                        "SupplyVoltage",
                        Some("V"),
                        128,
                        8,
                        Decode::Offset(0.05, 4.0),
                    ),
                ],
            },
            Frame {
                id: 0x15042c00,
                device: "Pigeon2",
                len: 64,
                fields: vec![
                    field(
                        "Yaw",
                        Some("degrees"),
                        0,
                        28,
                        Decode::Scale(360.0 / 131072.0),
                    ),
                    field(
                        "AngularVelocityZWorld",
                        Some("degrees per second"),
                        360,
                        20,
                        Decode::Scale(1.0 / 256.0),
                    ),
                    field(
                        "SupplyVoltage",
                        Some("V"),
                        448,
                        12,
                        Decode::Offset(1.0 / 2048.0, 12.0),
                    ),
                ],
            },
        ]);
        frames
    })
}

enum FieldValue {
    Number(f64),
    Text(&'static str),
}

fn read_field(payload: &[u8], f: &CanField) -> FieldValue {
    let (start, end) = ((f.bit >> 3) as usize, ((f.bit + f.width - 1) >> 3) as usize);
    // A field spans at most 5 bytes, so one 8-byte load covers it whenever the payload has room
    let word = match payload.get(start..start + 8) {
        Some(b) => u64::from_le_bytes(b.try_into().unwrap()),
        None => payload[start..=end]
            .iter()
            .rev()
            .fold(0u64, |acc, &b| acc << 8 | b as u64),
    } >> (f.bit & 7);
    let raw = (word & ((1u64 << f.width) - 1)) as u32;
    FieldValue::Number(match f.decode {
        Decode::Func(g) => g(raw),
        Decode::Enum(names) => {
            return FieldValue::Text(
                names
                    .get(raw as usize)
                    .filter(|n| !n.is_empty())
                    .unwrap_or(&"Invalid Value"),
            );
        }
        Decode::Offset(scale, offset) => raw as f64 * scale + offset,
        Decode::Scale(scale) => {
            let pad = 32 - f.width;
            (((raw << pad) as i32) >> pad) as f64 * scale
        }
    })
}

/// Re-encodes hoot's string[] (a run of length-prefixed strings) as wpilog's (a count, then the same).
fn string_array(value: &[u8], out: &mut Vec<u8>) -> Option<()> {
    out.clear();
    out.extend_from_slice(&[0; 4]);
    let (mut rest, mut n) = (value, 0u32);
    while !rest.is_empty() {
        let len = u32::from_le_bytes(rest.get(..4)?.try_into().unwrap()) as usize;
        let s = rest[4..].get(..len)?;
        std::str::from_utf8(s).ok()?;
        out.extend_from_slice(&rest[..4 + len]);
        rest = &rest[4 + len..];
        n += 1;
    }
    out[..4].copy_from_slice(&n.to_le_bytes());
    Some(())
}

/// A hoot value of a wpilog scalar or array type is already in wpilog's encoding; check that its length fits.
fn valid(ty: u32, value: &[u8]) -> bool {
    match ty {
        1 => value.len() == 1,
        2 | 4 => value.len() == 8,
        3 => value.len() == 4,
        5 | 6 => true,
        7 | 9 => value.len().is_multiple_of(8),
        8 => value.len().is_multiple_of(4),
        _ => false,
    }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn metadata(unit: Option<&str>) -> String {
    match unit {
        Some(u) => serde_json::json!({ "units": u }).to_string(),
        None => "{}".into(),
    }
}

pub struct Hoot {
    buf: memmap2::Mmap,
    layout: u8,
    name: String,
}

impl Hoot {
    pub fn open(path: &Path) -> Result<Hoot, String> {
        let invalid = || format!("{} is not a valid hoot file", path.display());
        let buf = crate::map(path).ok_or_else(invalid)?;
        let (version, layout) = match buf.get(70..72) {
            Some(&[v, l]) => (v, l),
            _ => return Err(invalid()),
        };
        match (version, layout) {
            (..6, _) => Err("hoot logs from before Phoenix 2024 are not supported".into()),
            (19, 1) | (21, 2) if buf.len() > HEADER => {
                let name = String::from_utf8_lossy(&buf[..64])
                    .split('\0')
                    .next()
                    .unwrap_or_default()
                    .to_string();
                Ok(Hoot { buf, layout, name })
            }
            (19, 1) | (21, 2) => Err(invalid()),
            (v, _) => Err(format!(
                "hoot compliancy {v} is not supported natively; rerun with --owlet"
            )),
        }
    }

    /// The name in the header: the CAN bus a C19 log was recorded from.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// With `values` false, CAN device fields come with empty data: decoding them is most of the
    /// work after decompression, and callers that only count records or read times don't need it.
    pub fn scan(&self, filter: &Filter, values: bool, f: impl FnMut(Event<'_>) -> ControlFlow<()>) {
        let c19_bus = match self.name.as_str() {
            "roboRIO Native CAN Bus" => "rio",
            "Simulation" => "sim",
            n => n,
        };
        let mut d = Decoder {
            reader: BitReader {
                data: &self.buf,
                pos: HEADER,
                bits: 0,
                buffered: 0,
            },
            c21: self.layout == 2,
            values,
            c19_bus,
            sink: Sink {
                f,
                filter,
                ids: HashMap::new(),
                next: 1,
            },
            previous: IdMap::default(),
            custom: IdMap::default(),
            networks: HashMap::new(),
            labels: HashMap::default(),
            talons: IdMap::default(),
            scratch: Vec::new(),
        };
        let _ = d.run();
    }
}

/// Assigns wpilog-style entry IDs to (name, type) pairs and passes events on. Entries the filter
/// rejects get no ID, so the decoder can skip them.
struct Sink<'a, F> {
    f: F,
    filter: &'a Filter,
    ids: HashMap<(String, String), Option<u32>>,
    next: u32,
}

impl<F: FnMut(Event<'_>) -> ControlFlow<()>> Sink<'_, F> {
    fn entry(&mut self, name: &str, ty: &str, unit: Option<&str>) -> ControlFlow<(), Option<u32>> {
        let key = (name.to_string(), ty.to_string());
        if let Some(&id) = self.ids.get(&key) {
            return ControlFlow::Continue(id);
        }
        let wanted = name.starts_with(SCHEMA_PREFIX) || self.filter.wants(name);
        let id = wanted.then_some(self.next);
        self.ids.insert(key, id);
        if wanted {
            self.next += 1;
            (self.f)(Event::Start(self.next - 1, name, ty, &metadata(unit)))?;
        }
        ControlFlow::Continue(id)
    }

    fn data(&mut self, entry: Option<u32>, timestamp: i64, data: &[u8]) -> ControlFlow<()> {
        match entry {
            Some(entry) => (self.f)(Event::Data(Record {
                entry,
                timestamp,
                data,
            })),
            None => ControlFlow::Continue(()),
        }
    }
}

#[derive(Default)]
struct Custom {
    name: Option<String>,
    unit: Option<String>,
    schema: Option<u16>,
    /// The entry, once resolved (None inside if filtered out); reset when the name, unit or schema changes.
    entry: Option<Option<u32>>,
}

struct Labels {
    path: String,
    entries: Vec<Option<u32>>,
    timestamp: Option<u32>,
}

struct Talon {
    timestamp: i64,
    resets: i64,
}

struct Decoder<'a, F> {
    reader: BitReader<'a>,
    c21: bool,
    /// Whether CAN device fields are decoded, see `Hoot::scan`
    values: bool,
    c19_bus: &'a str,
    sink: Sink<'a, F>,
    /// The last payload of each record ID, which the next one is a delta from.
    previous: IdMap<Vec<u8>>,
    custom: IdMap<Custom>,
    networks: HashMap<u32, String>,
    labels: HashMap<u64, Labels, BuildHasherDefault<IdHasher>>,
    talons: IdMap<Talon>,
    scratch: Vec<u8>,
}

impl<F: FnMut(Event<'_>) -> ControlFlow<()>> Decoder<'_, F> {
    fn bus(&self, network: u8) -> String {
        match self.c21 {
            true => self
                .networks
                .get(&(network as u32))
                .cloned()
                .unwrap_or_else(|| format!("CAN-{network}")),
            false => self.c19_bus.to_string(),
        }
    }

    /// Decodes records until the end-of-stream symbol, a truncated record, or the sink stops.
    fn run(&mut self) -> ControlFlow<()> {
        let mut header = [0u8; 11];
        let header = &mut header[..if self.c21 { 11 } else { 10 }];
        loop {
            let Some(first) = self.reader.symbol().filter(|&s| s != EOS) else {
                return ControlFlow::Continue(());
            };
            header[0] = first as u8;
            if self.reader.fill(&mut header[1..]).is_none() {
                return ControlFlow::Continue(());
            }
            let id = u32::from_le_bytes(header[..4].try_into().unwrap());
            let low = u32::from_le_bytes(header[4..8].try_into().unwrap());
            let flags = u16::from_le_bytes([header[8], header[9]]);
            let network = header.get(10).copied().unwrap_or(0);
            let (kind, ty) = (id >> 24, (id >> 18) & 63);
            let mut len = CAN_LENGTHS[(flags >> 12) as usize];
            let mut exact = ((id >> 12) & 63) as usize;
            // A 64-byte payload doesn't fit in the six-bit length; the DLC tells it apart from an empty value.
            if exact == 0 && len == 64 {
                exact = 64;
            }
            if (VALUE..=UNIT).contains(&kind) && flags & 0x800 != 0 {
                let mut ext = [0; 4];
                if self.reader.fill(&mut ext).is_none() {
                    return ControlFlow::Continue(());
                }
                len = u32::from_le_bytes(ext) as usize;
                exact = len;
            }
            if len as u64 > self.reader.remaining() {
                return ControlFlow::Continue(());
            }
            let frame_id = id & 0x1fff_ffc0;
            let frame = (kind < VALUE)
                .then(|| {
                    frames()
                        .iter()
                        .position(|f| f.id == frame_id && f.len == len)
                })
                .flatten();
            let custom = (VALUE..=SCHEMA).contains(&kind)
                && (1..=NETWORK_TYPE).contains(&ty)
                && exact <= len;
            let timestamp = low as i64 + ((flags as i64 & 0x7ff) << 32) + 1;

            if frame.is_none() && !custom {
                let mut i = 0;
                while i < len {
                    i += self.reader.zeros(len - i);
                    if i < len {
                        if self.reader.byte().is_none() {
                            return ControlFlow::Continue(());
                        }
                        i += 1;
                    }
                }
                if kind < VALUE && frame_id == TALON_STARTUP {
                    self.startup(network, id, timestamp)?;
                }
                continue;
            }
            // Delta history uses the full ID, including the packed length of short custom values, but not the bus.
            let mut payload = self.previous.remove(&id).unwrap_or_default();
            payload.resize(len, 0);
            let mut i = 0;
            while i < len {
                // Unchanged bytes are a delta of 0, which leaves the byte as it was
                i += self.reader.zeros(len - i);
                if i < len {
                    let Some(delta) = self.reader.byte() else {
                        return ControlFlow::Continue(());
                    };
                    payload[i] = payload[i].wrapping_add(delta);
                    i += 1;
                }
            }
            let result = match frame {
                Some(i) => self.device(&frames()[i], network, id, timestamp, &payload),
                None => self.custom(kind, ty, id, timestamp, &payload[..exact]),
            };
            self.previous.insert(id, payload);
            result?;
        }
    }

    fn startup(&mut self, network: u8, id: u32, timestamp: i64) -> ControlFlow<()> {
        // Startup frames only count after the device has been seen sending telemetry.
        let Some(talon) = self.talons.get_mut(&((network as u32) << 6 | (id & 63))) else {
            return ControlFlow::Continue(());
        };
        talon.resets += 1;
        let resets = talon.resets;
        let name = format!(
            "Phoenix6/{}/TalonFX-{}/ResetCount",
            self.bus(network),
            id & 63
        );
        let entry = self.sink.entry(&name, "int64", None)?;
        self.sink.data(entry, timestamp, &resets.to_le_bytes())
    }

    fn device(
        &mut self,
        frame: &Frame,
        network: u8,
        id: u32,
        timestamp: i64,
        payload: &[u8],
    ) -> ControlFlow<()> {
        // Key by bus and the full 29-bit CAN ID, without the record flags.
        let key = (network as u64) << 29 | (id & 0x1fff_ffff) as u64;
        if !self.labels.contains_key(&key) {
            let path = format!(
                "Phoenix6/{}/{}-{}",
                self.bus(network),
                frame.device,
                id & 63
            );
            let mut entries = Vec::with_capacity(frame.fields.len());
            for f in &frame.fields {
                let ty = if matches!(f.decode, Decode::Enum(_)) {
                    "string"
                } else {
                    "double"
                };
                entries.push(self.sink.entry(&format!("{path}/{}", f.name), ty, f.unit)?);
            }
            let timestamp = match frame.device {
                "TalonFX" => {
                    self.sink
                        .entry(&format!("{path}/Timestamp"), "double", Some("seconds"))?
                }
                _ => None,
            };
            self.labels.insert(
                key,
                Labels {
                    path,
                    entries,
                    timestamp,
                },
            );
        }
        let labels = &self.labels[&key];
        for (f, &entry) in frame
            .fields
            .iter()
            .zip(&labels.entries)
            .filter(|(_, e)| e.is_some())
        {
            if !self.values {
                self.sink.data(entry, timestamp, &[])?;
                continue;
            }
            match read_field(payload, f) {
                FieldValue::Number(v) => self.sink.data(entry, timestamp, &v.to_le_bytes())?,
                FieldValue::Text(s) => self.sink.data(entry, timestamp, s.as_bytes())?,
            }
        }
        if frame.device != "TalonFX" {
            return ControlFlow::Continue(());
        }
        let timestamp_entry = labels.timestamp;
        match self.talons.get_mut(&((network as u32) << 6 | (id & 63))) {
            Some(talon) if timestamp <= talon.timestamp => ControlFlow::Continue(()),
            Some(talon) => {
                talon.timestamp = timestamp;
                self.sink.data(
                    timestamp_entry,
                    timestamp,
                    &(timestamp as f64 / 1e6).to_le_bytes(),
                )
            }
            None => {
                self.talons.insert(
                    (network as u32) << 6 | (id & 63),
                    Talon {
                        timestamp,
                        resets: 0,
                    },
                );
                self.sink.data(
                    timestamp_entry,
                    timestamp,
                    &(timestamp as f64 / 1e6).to_le_bytes(),
                )?;
                // Only on a device's first frame, so formatting the name here is cheap
                let name = format!("{}/ResetCount", self.labels[&key].path);
                let entry = self.sink.entry(&name, "int64", None)?;
                self.sink.data(entry, timestamp, &0i64.to_le_bytes())
            }
        }
    }

    fn custom(
        &mut self,
        kind: u32,
        ty: u32,
        id: u32,
        timestamp: i64,
        value: &[u8],
    ) -> ControlFlow<()> {
        let signal_id = id & 0xfff;
        if ty == NETWORK_TYPE {
            if kind == NAME {
                self.networks.insert(signal_id, text(value));
                self.labels.clear();
            }
            return ControlFlow::Continue(());
        }
        let signal = self.custom.entry(ty << 12 | signal_id).or_default();
        match kind {
            NAME => signal.name = Some(text(value)),
            UNIT => signal.unit = Some(text(value)),
            SCHEMA => {
                signal.schema = (value.len() == 2)
                    .then(|| u16::from_le_bytes([value[0], value[1]]))
                    .or(signal.schema)
            }
            _ => {}
        }
        if kind != VALUE {
            signal.entry = None;
            return ControlFlow::Continue(());
        }
        let entry = match signal.entry {
            Some(e) => e,
            None => {
                let Some(name) = signal.name.clone().filter(|n| !n.is_empty()) else {
                    return ControlFlow::Continue(());
                };
                let (unit, schema) = (signal.unit.clone(), signal.schema);
                let resolved = match ty {
                    SCHEMA_TYPE if schema == Some(1) => {
                        self.sink
                            .entry(&format!("{SCHEMA_PREFIX}{name}"), "structschema", None)?
                    }
                    STRUCT_TYPE => {
                        let schema = schema.and_then(|s| {
                            self.custom
                                .get(&(SCHEMA_TYPE << 12 | s as u32))?
                                .name
                                .clone()
                        });
                        let Some(schema) = schema.filter(|s| !s.is_empty()) else {
                            return ControlFlow::Continue(());
                        };
                        self.sink
                            .entry(&name, &format!("struct:{schema}"), unit.as_deref())?
                    }
                    1..=10 => self
                        .sink
                        .entry(&name, VALUE_TYPES[ty as usize], unit.as_deref())?,
                    _ => None,
                };
                self.custom.get_mut(&(ty << 12 | signal_id)).unwrap().entry = Some(resolved);
                resolved
            }
        };
        match ty {
            _ if entry.is_none() => ControlFlow::Continue(()),
            STRUCT_TYPE => self.sink.data(entry, timestamp, value),
            SCHEMA_TYPE if !value.is_empty() => self.sink.data(entry, timestamp, value),
            10 => {
                let mut buf = std::mem::take(&mut self.scratch);
                let r = match string_array(value, &mut buf) {
                    Some(()) => self.sink.data(entry, timestamp, &buf),
                    None => ControlFlow::Continue(()),
                };
                self.scratch = buf;
                r
            }
            1..=9 if valid(ty, value) => self.sink.data(entry, timestamp, value),
            _ => ControlFlow::Continue(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn huffman_table_is_complete() {
        assert!(PREFIXES.iter().all(|&m| m >> 9 != 0));
    }

    #[test]
    fn fields_fit_their_frames() {
        for frame in frames() {
            for f in &frame.fields {
                assert!(
                    f.bit + f.width <= frame.len as u32 * 8 && f.width <= 32,
                    "{}",
                    f.name
                );
            }
        }
    }
}
