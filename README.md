# wpilog2json

A small command-line tool that reads WPILib `.wpilog` files, and CTRE `.hoot` files, and prints JSON. It is built for AI agents (and people) who debug robot code from logs. All output can be piped straight into `jq`.

## Install

On macOS or Linux:

```sh
curl -fsSL https://raw.githubusercontent.com/tervay/wpilog2json/main/install.sh | sh
```

On Windows, in PowerShell:

```powershell
irm https://raw.githubusercontent.com/tervay/wpilog2json/main/install.ps1 | iex
```

The script downloads the latest release to `~/.local/bin/wpilog2json` (on Windows, `%LOCALAPPDATA%\Programs\wpilog2json\wpilog2json.exe`) and adds that folder to your PATH. Open a new terminal afterwards.

To update, run `wpilog2json update`. It downloads the latest release for your OS and replaces the executable in place, keeping its name and folder. A copy from `cargo install` is replaced with the release binary too.

You can also download the binary for your OS from the [Releases](../../releases) page. It is a single file with nothing else to install. On macOS, a binary downloaded in a browser may be blocked the first time it runs. To unblock it, run `xattr -d com.apple.quarantine wpilog2json-macos-*`.

Or build it from source with [Rust](https://rustup.rs/):

```sh
cargo install --git https://github.com/tervay/wpilog2json
```

The examples below use [jq](https://jqlang.org/). On Windows, install it with `winget install jqlang.jq`, then open a new terminal.

## Usage

```sh
wpilog2json info LOG [-e GLOB ...] [-x GLOB ...] [--owlet] [--redownload]
wpilog2json read LOG [-e GLOB ...] [-x GLOB ...] [--start SEC] [--end SEC] [--every SEC] [--limit N] [--owlet] [--redownload]
wpilog2json snapshot LOG --at SEC [-e GLOB ...] [-x GLOB ...] [--owlet] [--redownload]
wpilog2json stats LOG [-e GLOB ...] [-x GLOB ...] [--start SEC] [--end SEC] [--owlet] [--redownload]
wpilog2json update
wpilog2json --version
```

`LOG` is a file path or an `http://`, `https://`, or `ssh://` URL. A URL is downloaded to `wpilog2json/` in the system temp folder (`/tmp` on Linux), named after the end of the URL, and later runs reuse that copy. Gzipped downloads are unpacked automatically. To fetch the file again, add `--redownload`.

An SSH URL takes a host or SSH config alias and one absolute file path. It uses OpenSSH on your PATH with your usual SSH config and requires noninteractive authentication. Quote the URL when the path contains spaces or shell punctuation. Write the remote path literally, including spaces.

`.wpilogxz` files are XZ-compressed WPILOGs. Pass one to any read command using a local path or URL. Decompression uses temporary disk space for the unpacked log.

Every command takes `-e` and `-x`. `-e` takes a glob (`*`, `?`, `[...]`) that is matched against the full entry name. `-x` skips the entries that match its glob. You can repeat both. Without `-e`, the tool uses every entry.

`info` prints one JSON object that lists every entry in the log:

```json
{"file":"match.wpilog","extraHeader":"","start":5.29,"end":487.33,"entries":[
  {"name":"/Drive/Pose","type":"struct:Pose2d","metadata":{"source":"AdvantageKit"},"count":22409,"first":5.29,"last":487.33}]}
```

`metadata` is an object when the log stores it as a JSON object (AdvantageKit puts units there), and a string otherwise.

`read` prints one JSON object per record. `t` is the time in seconds.

```json
{"t":12.34,"name":"/Drive/Pose","value":{"translation":{"x":1.2,"y":3.4},"rotation":{"value":0.5}}}
```

- `--start` and `--end` limit the output to a time window, in seconds.
- `--every` thins out fast entries: for each entry, it skips records that come less than SEC after the last record it printed.
- `--limit` stops after N records.

`snapshot` prints, for each entry, its latest record at or before `--at`, in the same format as `read`, sorted by name. Entries with no record by then are left out.

`stats` prints one line per `int64`, `float` and `double` entry, over the `--start`/`--end` window. NaN and ±Infinity are skipped.

```json
{"name":"/Drive/LeftVelocity","count":7482,"min":-3.91,"max":4.02,"mean":0.37}
```

### Examples

```sh
wpilog2json info match.wpilog | jq -r '.entries[] | "\(.name)\t\(.type)\t\(.count)"'
wpilog2json info match.wpilog | jq -r '.entries[] | select(.metadata.unit?) | "\(.name)\t\(.metadata.unit)"'
wpilog2json read match.wpilog -e '/Drive/*' --start 20 --end 25
wpilog2json read match.wpilog -e '/RealOutputs/Odometry/RobotPose' | jq -c '[.t, .value.translation.x, .value.translation.y]'
wpilog2json read match.wpilog -e '/DriverStation/Enabled' | jq -s 'map(select(.value)) | first'
wpilog2json read match.wpilog -e '/RealOutputs/Odometry/*' --every 0.5
wpilog2json snapshot match.wpilog --at 132.4 -e '/RealOutputs/*' -x '*/Pose*'
wpilog2json stats match.wpilog -e '*Current*' | jq -s 'sort_by(-.max) | .[:5]'
wpilog2json info 'https://logs.example.com/api/logs/download?key=event/match.wpilog.gz'
wpilog2json info 'ssh://nas/mnt/user/frc/match.wpilog'
```

### How values are printed

| Log type | JSON value |
|---|---|
| `boolean`, `int64`, `float`, `double`, `string` | the JSON scalar |
| `boolean[]`, `int64[]`, `float[]`, `double[]`, `string[]` | an array |
| `json` | the parsed JSON |
| `struct:X`, `struct:X[]` | an object (or an array of objects), decoded with the schemas in the log, including nested structs, enums and bit-fields |
| anything else (`raw`, `proto:*`, `msgpack`, ...) | a hex string |

Values that JSON can't represent (NaN and ±Infinity) are printed as `null`. Errors go to stderr, so stdout always holds valid JSON.

## Hoot files

`wpilog2json` reads CTRE `.hoot` files directly, from compliancy 19 and 21 (Phoenix 26). It streams the file, so a 1 GB log needs little memory and no disk space. It handles the same commands and options as wpilog.

- Custom signals (`SignalLogger.write*`), including structs and struct arrays, keep the names they were logged under. Units go into the metadata as `{"units": "V"}`.
- Device signals are named like owlet's: `Phoenix6/<bus>/<device>-<id>/<signal>`, for example `Phoenix6/rio/TalonFX-16/Velocity`. The bus is `rio` for the roboRIO's bus. On a CANivore it is the CANivore's name. The decoder knows these device signals:
  - TalonFX: status (voltages, currents, temperatures, position, velocity, acceleration, control mode, PID terms), faults, firmware version, motor constants, `Timestamp` and `ResetCount`
  - CANcoder: `Position`, `Velocity`, `SupplyVoltage`
  - Pigeon2: `Yaw`, `AngularVelocityZWorld`, `SupplyVoltage`
- `read` prints records in file order, which is close to, but not exactly, time order. `snapshot` and `stats` don't depend on order.
- A log that was cut off (for example, when the robot lost power) is read up to its last complete record.

For other device signals, or other compliancy versions, add `--owlet`. This converts the log with CTRE's [owlet](https://docs.ctr-electronics.com/cli-tools.html) and reads the result. The tool picks the owlet version that matches the log and downloads it from CTRE the first time you need it. The download goes into the same folder as the `wpilog2json` executable (`~/.cargo/bin` if you used `cargo install`), as `owlet-<version>-C<compliancy>`, and later runs reuse it. To get a newer owlet, delete that file. Owlet's progress output goes to stderr. Owlet is CTRE software, covered by [CTRE's license](https://raw.githubusercontent.com/CrossTheRoadElec/Phoenix-Releases/refs/heads/master/CTRE_LICENSE.txt).

## Development

```sh
cargo test
cargo build --release
```

The binary is `target/release/wpilog2json`. Push a tag such as `v0.4.0` to build binaries for Linux (x86_64 and arm64), Windows, and macOS (arm64 and x86_64) and attach them to a GitHub release.

## License

[MIT](LICENSE)
