use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

pub fn is_url(file: &str) -> bool {
    file.starts_with("http://") || file.starts_with("https://") || file.starts_with("ssh://")
}

/// A readable file name for the cache, prefixed with a hash of the whole URL so that
/// two URLs ending in the same name do not share a cache entry.
fn cache_name(url: &str) -> String {
    let hash = sha1_smol::Sha1::from(url).digest().to_string();
    let last = if url.starts_with("ssh://") {
        let name = url.rsplit('/').next().unwrap_or_default();
        match name.rsplit_once('.') {
            Some((stem, ext)) if ext.eq_ignore_ascii_case("gz") => stem,
            _ => name,
        }
    } else {
        let name = url
            .split(['/', '?', '=', '&', '#'])
            .rfind(|s| !s.is_empty())
            .unwrap_or_default();
        name.strip_suffix(".gz").unwrap_or(name)
    };
    let safe: String = last
        .chars()
        .map(|c| match c.is_ascii_alphanumeric() || "._-".contains(c) {
            true => c,
            false => '_',
        })
        .collect();
    format!("{}-{safe}", &hash[..12])
}

/// Returns a local copy of the log at `url`, downloading it unless the temp folder already has it.
pub fn fetch(url: &str, redownload: bool) -> Result<PathBuf, String> {
    let is_ssh = url.starts_with("ssh://");
    if is_ssh {
        ssh_source(url)?;
    }
    let folder = std::env::temp_dir().join("wpilog2json");
    let path = folder.join(cache_name(url));
    if path.is_file() && !redownload {
        return Ok(path);
    }
    if is_ssh {
        static NEXT_PART: AtomicU64 = AtomicU64::new(0);
        let part = folder.join(format!(
            "{}.{}.{}.part",
            cache_name(url),
            std::process::id(),
            NEXT_PART.fetch_add(1, Ordering::Relaxed)
        ));
        let error = |e| format!("cannot download {url}: {e}");
        fs::create_dir_all(&folder).map_err(error)?;
        download_ssh(url, &part)?;
        if let Err(e) = fs::rename(&part, &path) {
            let _ = fs::remove_file(&part);
            return Err(error(e));
        }
        return Ok(path);
    }
    eprintln!("downloading {url}");
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut response = ureq::get(url)
        .call()
        .map_err(|e| format!("cannot download {url}: {e}"))?;
    let body = response.body_mut().with_config().limit(u64::MAX).reader();
    // Write to a .part file first, so an interrupted download is never mistaken for a cached log.
    let part = folder.join(format!("{}.part", cache_name(url)));
    let save = || {
        fs::create_dir_all(&folder)?;
        copy_log(body, &mut fs::File::create(&part)?)?;
        fs::rename(&part, &path)
    };
    save().map_err(|e: io::Error| {
        let _ = fs::remove_file(&part);
        format!("cannot download {url}: {e}")
    })?;
    Ok(path)
}

fn copy_log(mut source: impl Read, destination: &mut impl Write) -> io::Result<u64> {
    // The filename and HTTP headers may omit gzip, and a pipe can split the magic bytes.
    let mut prefix = Vec::with_capacity(2);
    (&mut source).take(2).read_to_end(&mut prefix)?;
    let mut stream = prefix.as_slice().chain(source);
    if prefix == [0x1f, 0x8b] {
        io::copy(&mut flate2::read::MultiGzDecoder::new(stream), destination)
    } else {
        io::copy(&mut stream, destination)
    }
}

fn ssh_source(url: &str) -> Result<(&str, &str), String> {
    url.strip_prefix("ssh://")
        .and_then(|source| source.find('/').map(|slash| source.split_at(slash)))
        .filter(|(host, path)| {
            !host.is_empty()
                && !host.starts_with('-')
                && host
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
                && !path.contains('\0')
        })
        .ok_or_else(|| format!("invalid SSH URL {url}: expected ssh://HOST/absolute/path"))
}

fn shell_arg(path: &str) -> String {
    format!("'{}'", path.replace('\'', "'\\''"))
}

fn ssh(host: &str, script: &str) -> Command {
    let mut command = Command::new("ssh");
    command.args(["-n", "-T", "-o", "BatchMode=yes", "--", host, script]);
    command
}

/// Lists an explicit SSH file or recursively discovers WPILOG files in an SSH directory.
pub fn ssh_logs(url: &str) -> Result<Vec<String>, String> {
    let (host, path) = ssh_source(url)?;
    let path = path.trim_end_matches('/');
    let path = if path.is_empty() { "/" } else { path };
    let script = format!(
        "p={}; if [ -f \"$p\" ]; then printf '%s\\0' \"$p\"; \
         elif [ -d \"$p\" ]; then find -H \"$p\" -type f \\( -iname '*.wpilog' -o -iname '*.wpilog.gz' -o -iname '*.wpilogxz' \\) -print0; \
         else printf 'file or directory not found: %s\\n' \"$p\" >&2; exit 1; fi",
        shell_arg(path)
    );
    let out = ssh(host, &script)
        .output()
        .map_err(|e| format!("cannot list {url} using ssh: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "cannot list {url}: ssh exited with {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim_end()
        ));
    }
    let listing = std::str::from_utf8(&out.stdout)
        .map_err(|e| format!("cannot list {url}: SSH paths must be UTF-8: {e}"))?;
    if !listing.is_empty()
        && (!listing.ends_with('\0') || listing.split_terminator('\0').any(|p| !p.starts_with('/')))
    {
        return Err(format!(
            "cannot list {url}: expected NUL-delimited absolute SSH paths"
        ));
    }
    let mut urls = listing
        .split_terminator('\0')
        .map(|path| format!("ssh://{host}{path}"))
        .collect::<Vec<_>>();
    urls.sort_unstable();
    Ok(urls)
}

/// Downloads and decompresses an SSH log into a new caller-owned file.
pub fn download_ssh(url: &str, destination: &Path) -> Result<(), String> {
    let (host, path) = ssh_source(url)?;
    let error = |e| format!("cannot download {url}: {e}");
    let mut file = fs::File::create_new(destination).map_err(error)?;
    eprintln!("downloading {url}");
    let result = (|| {
        let mut child = ssh(host, &format!("cat {}", shell_arg(path)))
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|e| format!("cannot download {url} using ssh: {e}"))?;
        let copied = copy_log(child.stdout.take().unwrap(), &mut file);
        if copied.is_err() {
            let _ = child.kill();
        }
        let status = child.wait().map_err(error)?;
        copied.map_err(error)?;
        if !status.success() {
            return Err(format!("cannot download {url}: ssh exited with {status}"));
        }
        Ok(())
    })();
    drop(file);
    if result.is_err() {
        let _ = fs::remove_file(destination);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_names() {
        let name = |url| cache_name(url)[13..].to_string();
        assert_eq!(
            name(
                "https://logs.frc6324.com/api/logs/download?key=event/2026cmptx/akit_26-05-02_20-36-01_cmptx_e6.wpilog.gz"
            ),
            "akit_26-05-02_20-36-01_cmptx_e6.wpilog"
        );
        assert_eq!(name("http://h/logs/a.wpilog"), "a.wpilog");
        assert_eq!(name("http://h/x/robot.hoot.gz"), "robot.hoot");
        assert_eq!(name("http://h/x/a b.wpilog/"), "a_b.wpilog");
        assert_ne!(
            cache_name("http://a/x.wpilog"),
            cache_name("http://b/x.wpilog")
        );
    }
}
