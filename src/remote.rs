use std::fs;
use std::io::{self, BufRead, BufReader, Read};
use std::path::PathBuf;

pub fn is_url(file: &str) -> bool {
    file.starts_with("http://") || file.starts_with("https://")
}

/// A readable file name for the cache, prefixed with a hash of the whole URL so that
/// two URLs ending in the same name do not share a cache entry.
fn cache_name(url: &str) -> String {
    let hash = sha1_smol::Sha1::from(url).digest().to_string();
    let last = url
        .split(['/', '?', '=', '&', '#'])
        .rfind(|s| !s.is_empty())
        .unwrap_or_default();
    let last = last.strip_suffix(".gz").unwrap_or(last);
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
    let folder = std::env::temp_dir().join("wpilog2json");
    let path = folder.join(cache_name(url));
    if path.is_file() && !redownload {
        return Ok(path);
    }
    eprintln!("downloading {url}");
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut response = ureq::get(url)
        .call()
        .map_err(|e| format!("cannot download {url}: {e}"))?;
    let mut body = BufReader::new(response.body_mut().with_config().limit(u64::MAX).reader());
    // Servers may send the log gzipped without saying so in a header, so check the gzip magic number.
    let gzipped = body
        .fill_buf()
        .map_err(|e| format!("cannot download {url}: {e}"))?
        .starts_with(&[0x1f, 0x8b]);
    let mut reader: Box<dyn Read> = match gzipped {
        true => Box::new(flate2::bufread::MultiGzDecoder::new(body)),
        false => Box::new(body),
    };
    // Write to a .part file first, so an interrupted download is never mistaken for a cached log.
    let part = folder.join(format!("{}.part", cache_name(url)));
    let mut save = || {
        fs::create_dir_all(&folder)?;
        io::copy(&mut reader, &mut fs::File::create(&part)?)?;
        fs::rename(&part, &path)
    };
    save().map_err(|e: io::Error| {
        let _ = fs::remove_file(&part);
        format!("cannot download {url}: {e}")
    })?;
    Ok(path)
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
