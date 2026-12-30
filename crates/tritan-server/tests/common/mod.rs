//! A test server on a temporary directory, and a minimal HTTP client.

#![allow(clippy::unwrap_used, clippy::panic, dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use tritan::{Db, Options, SyncMode};
use tritan_server::{Config, Server};

pub struct TestServer {
    pub server: Option<Server>,
    pub db: Db,
    pub addr: SocketAddr,
    dir: PathBuf,
}

static N: AtomicU64 = AtomicU64::new(0);

impl TestServer {
    pub fn start(cfg: Config) -> TestServer {
        let opts = Options {
            sync: SyncMode::Never,
            ..Options::default()
        };
        TestServer::start_with(opts, cfg)
    }

    pub fn start_with(opts: Options, cfg: Config) -> TestServer {
        let dir = std::env::temp_dir().join(format!(
            "tritan-server-test-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Db::open(&dir, opts).unwrap();
        let cfg = Config {
            listen: "127.0.0.1:0".parse().unwrap(),
            ..cfg
        };
        let server = Server::start(db.clone(), cfg).unwrap();
        let addr = server.addr();
        TestServer {
            server: Some(server),
            db,
            addr,
            dir,
        }
    }

    pub fn new() -> TestServer {
        TestServer::start(Config::default())
    }

    pub fn client(&self) -> Client {
        Client::connect(self.addr)
    }

    /// One request on a fresh connection.
    pub fn req(&self, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Resp {
        self.client().send(method, path, headers, body)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(s) = self.server.take() {
            let _ = s.shutdown();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Debug)]
pub struct Resp {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Resp {
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

pub struct Client {
    pub r: BufReader<TcpStream>,
    pub w: TcpStream,
}

impl Client {
    pub fn connect(addr: SocketAddr) -> Client {
        let w = TcpStream::connect(addr).unwrap();
        w.set_read_timeout(Some(std::time::Duration::from_secs(30)))
            .unwrap();
        Client {
            r: BufReader::new(w.try_clone().unwrap()),
            w,
        }
    }

    pub fn send(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Resp {
        let mut head = format!("{method} {path} HTTP/1.1\r\nHost: test\r\n");
        let chunked = headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("transfer-encoding") && *v == "chunked");
        for (k, v) in headers {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        if !chunked {
            head.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        head.push_str("\r\n");
        self.w.write_all(head.as_bytes()).unwrap();
        if headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("expect"))
        {
            let r = self.read_response();
            assert_eq!(r.status, 100, "expected 100 Continue");
        }
        if chunked {
            for part in body.chunks(7) {
                self.w
                    .write_all(format!("{:x}\r\n", part.len()).as_bytes())
                    .unwrap();
                self.w.write_all(part).unwrap();
                self.w.write_all(b"\r\n").unwrap();
            }
            self.w.write_all(b"0\r\n\r\n").unwrap();
        } else {
            self.w.write_all(body).unwrap();
        }
        self.read_response()
    }

    pub fn read_response(&mut self) -> Resp {
        let mut line = String::new();
        self.r.read_line(&mut line).unwrap();
        let status: u16 = line
            .split(' ')
            .nth(1)
            .unwrap_or_else(|| panic!("bad status line {line:?}"))
            .parse()
            .unwrap();
        let mut headers = Vec::new();
        loop {
            let mut h = String::new();
            self.r.read_line(&mut h).unwrap();
            let h = h.trim_end();
            if h.is_empty() {
                break;
            }
            let (k, v) = h.split_once(':').unwrap();
            headers.push((k.trim().to_owned(), v.trim().to_owned()));
        }
        let mut resp = Resp {
            status,
            headers,
            body: Vec::new(),
        };
        if status == 100 || status == 204 {
            return resp;
        }
        if resp.header("transfer-encoding") == Some("chunked") {
            loop {
                let mut size = String::new();
                self.r.read_line(&mut size).unwrap();
                let n = usize::from_str_radix(size.trim(), 16).unwrap();
                if n == 0 {
                    let mut end = String::new();
                    self.r.read_line(&mut end).unwrap();
                    break;
                }
                let at = resp.body.len();
                resp.body.resize(at + n, 0);
                self.r.read_exact(&mut resp.body[at..]).unwrap();
                let mut crlf = [0; 2];
                self.r.read_exact(&mut crlf).unwrap();
            }
        } else if let Some(n) = resp.header("content-length") {
            let n: usize = n.parse().unwrap();
            resp.body.resize(n, 0);
            self.r.read_exact(&mut resp.body).unwrap();
        }
        resp
    }
}

/// A gzip member (stored with deflate level 6).
pub fn gzip(data: &[u8]) -> Vec<u8> {
    let mut out = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255];
    out.extend(miniz_oxide::deflate::compress_to_vec(data, 6));
    out.extend(tritan_server::http::crc32(data).to_le_bytes());
    out.extend((data.len() as u32).to_le_bytes());
    out
}
