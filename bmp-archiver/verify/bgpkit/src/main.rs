// Authoritative BGPKit verifier.
//
// For each archive file given on the command line (or every .bz2/.gz in a
// directory), decompress it and:
//   * BMP files  (first byte 0x03): frame per RFC 7854 and parse each message
//     with bgpkit_parser's BMP parser.
//   * RIS-Live   (first byte '{'):  parse each NDJSON line with bgpkit_parser's
//     RIS-Live parser.
// Exit non-zero if any record fails to parse -- that is the req-5 gate.

use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use bytes::Bytes;

fn read_all(path: &Path) -> Result<Vec<u8>> {
    let mut f = File::open(path).with_context(|| format!("open {path:?}"))?;
    let mut raw = Vec::new();
    f.read_to_end(&mut raw)?;
    let name = path.to_string_lossy();
    let mut out = Vec::new();
    if name.ends_with(".bz2") {
        bzip2::read::BzDecoder::new(&raw[..]).read_to_end(&mut out)?;
    } else if name.ends_with(".gz") {
        flate2::read::GzDecoder::new(&raw[..]).read_to_end(&mut out)?;
    } else {
        out = raw;
    }
    Ok(out)
}

fn verify_bmp(data: &[u8]) -> Result<usize> {
    let mut buf = Bytes::copy_from_slice(data);
    let mut count = 0usize;
    while !buf.is_empty() {
        if buf.len() < 6 || buf[0] != 3 {
            bail!("bad BMP framing at message {count}");
        }
        let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
        if len < 6 || len > buf.len() {
            bail!("bad BMP length {len} at message {count}");
        }
        let mut msg = buf.split_to(len);
        bgpkit_parser::parse_bmp_msg(&mut msg)
            .with_context(|| format!("BGPKit failed to parse BMP message {count}"))?;
        count += 1;
    }
    Ok(count)
}

fn verify_ris(data: &[u8]) -> Result<usize> {
    let text = String::from_utf8_lossy(data);
    let mut count = 0usize;
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        // Accept either the full envelope or the inner `data` object.
        let attempt = bgpkit_parser::rislive::parse_ris_live_message(line);
        if attempt.is_err() {
            let v: serde_json::Value = serde_json::from_str(line)
                .with_context(|| format!("line {i} is not JSON"))?;
            if let Some(d) = v.get("data") {
                bgpkit_parser::rislive::parse_ris_live_message(&d.to_string())
                    .with_context(|| format!("BGPKit failed RIS-Live line {i}"))?;
            } else {
                attempt.with_context(|| format!("BGPKit failed RIS-Live line {i}"))?;
            }
        }
        count += 1;
    }
    Ok(count)
}

fn collect(paths: &[String]) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for p in paths {
        let pb = PathBuf::from(p);
        if pb.is_dir() {
            if let Ok(rd) = fs::read_dir(&pb) {
                let mut v: Vec<_> = rd
                    .filter_map(|e| e.ok().map(|e| e.path()))
                    .filter(|p| {
                        let n = p.to_string_lossy();
                        n.ends_with(".bz2") || n.ends_with(".gz")
                    })
                    .collect();
                v.sort();
                files.extend(v);
            }
        } else {
            files.push(pb);
        }
    }
    files
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        bail!("usage: bgpkit-verify <file-or-dir>...");
    }
    let files = collect(&args);
    if files.is_empty() {
        bail!("no .bz2/.gz files found");
    }

    let mut total = 0usize;
    let mut failed = 0usize;
    for path in &files {
        let data = read_all(path)?;
        let first = data.first().copied().unwrap_or(0);
        let res = match first {
            3 => verify_bmp(&data).map(|n| ("bmp", n)),
            b'{' | b'[' => verify_ris(&data).map(|n| ("ris-live", n)),
            other => Err(anyhow::anyhow!("unknown content byte 0x{other:02x}")),
        };
        match res {
            Ok((kind, n)) => {
                total += 1;
                println!("[OK ] {:<45} {:<8} records={n}",
                         path.file_name().unwrap().to_string_lossy(), kind);
            }
            Err(e) => {
                total += 1;
                failed += 1;
                println!("[BAD] {:<45} {e:#}",
                         path.file_name().unwrap().to_string_lossy());
            }
        }
    }
    println!("\n{}/{} files parsed by BGPKit", total - failed, total);
    if failed > 0 {
        std::process::exit(1);
    }
    Ok(())
}
