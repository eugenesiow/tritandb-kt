//! `tritan-server`: serves a TritanDB database over HTTP.

use std::process::ExitCode;
use std::time::Duration;
use tritan::{Db, Options, Precision, SyncMode};
use tritan_server::{Config, Server};

const USAGE: &str = "\
tritan-server: a TritanDB database over HTTP/1.1

USAGE:
    tritan-server [OPTIONS]

OPTIONS:
    --dir <path>             Database directory [default: data]
    --listen <addr>          Address to listen on [default: 127.0.0.1:8086]
    --sync <mode>            always | <seconds> | never [default: always]
                             always: a write is acknowledged once durable (group commit)
    --precision <unit>       s | ms | us | ns, for a new database [default: ms]
    --retention-days <n>     Keep this many whole days [default: keep everything]
    --cache-mb <n>           Decoded-block cache [default: 64]
    --queue <n>              Write requests queued before 429 [default: 64]
    --max-connections <n>    Open connections before 503 [default: 512]
    --max-body-mb <n>        Largest request body [default: 64]
    -h, --help               Print this help
    -V, --version            Print the version

Stopping the process (any signal) is safe: the write-ahead log is replayed on the next start.
";

fn parse() -> Result<Option<(String, Options, Config)>, String> {
    let mut dir = "data".to_owned();
    let mut opts = Options::default();
    let mut cfg = Config::default();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut val = || args.next().ok_or_else(|| format!("{a} needs a value"));
        let num = |v: String| {
            v.parse::<u64>()
                .map_err(|_| format!("{a}: bad number {v:?}"))
        };
        match a.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("tritan-server {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "--dir" => dir = val()?,
            "--listen" => {
                let v = val()?;
                cfg.listen = v
                    .parse()
                    .map_err(|_| format!("--listen: bad address {v:?}"))?;
            }
            "--sync" => {
                opts.sync = match val()?.as_str() {
                    "always" => SyncMode::Always,
                    "never" => SyncMode::Never,
                    v => SyncMode::Interval(Duration::from_secs_f64(
                        v.parse::<f64>()
                            .ok()
                            .filter(|s| s.is_finite() && *s > 0.0)
                            .ok_or_else(|| format!("--sync: bad mode {v:?}"))?,
                    )),
                }
            }
            "--precision" => {
                opts.precision = match val()?.as_str() {
                    "s" => Precision::Seconds,
                    "ms" => Precision::Millis,
                    "us" => Precision::Micros,
                    "ns" => Precision::Nanos,
                    v => return Err(format!("--precision: bad unit {v:?}")),
                }
            }
            "--retention-days" => {
                let n = num(val()?)?;
                opts.retention_days =
                    Some(u32::try_from(n).map_err(|_| "--retention-days: too large")?);
            }
            "--cache-mb" => opts.cache_bytes = (num(val()?)? as usize) << 20,
            "--queue" => cfg.queue = num(val()?)? as usize,
            "--max-connections" => cfg.max_connections = num(val()?)? as usize,
            "--max-body-mb" => cfg.max_body = (num(val()?)? as usize) << 20,
            _ => return Err(format!("unknown option {a:?} (see --help)")),
        }
    }
    Ok(Some((dir, opts, cfg)))
}

fn main() -> ExitCode {
    let (dir, opts, cfg) = match parse() {
        Ok(Some(x)) => x,
        Ok(None) => return ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let db = match Db::open(&dir, opts) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("error: cannot open {dir:?}: {e}");
            return ExitCode::FAILURE;
        }
    };
    let server = match Server::start(db, cfg) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: cannot listen: {e}");
            return ExitCode::FAILURE;
        }
    };
    eprintln!(
        "tritan-server {} serving {dir:?} on http://{}",
        env!("CARGO_PKG_VERSION"),
        server.addr()
    );
    loop {
        std::thread::park();
    }
}
