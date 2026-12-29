//! A minimal HTTP/1.1 server: one thread per connection, persistent connections, request bodies
//! by `Content-Length` or chunked, `Expect: 100-continue`, gzip request bodies, and responses
//! either whole or streamed with chunked transfer encoding.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// Longest request line plus headers.
const MAX_HEAD: usize = 64 << 10;
/// Most headers per request.
const MAX_HEADERS: usize = 100;

/// A parsed request.
#[derive(Debug)]
pub struct Request {
    /// Upper-case method.
    pub method: String,
    /// Path, percent-decoded.
    pub path: String,
    /// Query parameters, then (for form posts) body parameters, percent-decoded.
    pub params: Vec<(String, String)>,
    /// Headers with lower-case names.
    pub headers: Vec<(String, String)>,
    /// The body (gzip already inflated).
    pub body: Vec<u8>,
    /// An HTTP/1.0 request.
    pub http10: bool,
}

impl Request {
    /// The first header named `name` (lower case).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// The first parameter named `name`.
    pub fn param(&self, name: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Every parameter named `name`.
    pub fn params_named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.params
            .iter()
            .filter(move |(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

/// Why a request could not be read.
#[derive(Debug)]
pub enum ReadError {
    /// The connection closed or timed out between requests.
    Closed,
    /// A malformed request: answer with this status and message, then close.
    Bad(u16, String),
    /// I/O error.
    Io(io::Error),
}

impl From<io::Error> for ReadError {
    fn from(e: io::Error) -> Self {
        ReadError::Io(e)
    }
}

fn bad(status: u16, msg: impl Into<String>) -> ReadError {
    ReadError::Bad(status, msg.into())
}

/// A connection: a buffered reader plus the stream for writing.
pub struct Conn {
    reader: BufReader<TcpStream>,
    stream: TcpStream,
    max_body: usize,
}

impl Conn {
    /// Wraps an accepted stream.
    pub fn new(stream: TcpStream, max_body: usize, idle: Duration) -> io::Result<Conn> {
        stream.set_read_timeout(Some(idle))?;
        stream.set_nodelay(true)?;
        Ok(Conn {
            reader: BufReader::with_capacity(64 << 10, stream.try_clone()?),
            stream,
            max_body,
        })
    }

    /// The stream (for writing responses).
    pub fn stream(&mut self) -> &mut TcpStream {
        &mut self.stream
    }

    /// True if the peer has closed its side (checked without blocking; data waiting counts as
    /// open). Used to cancel work for a client that went away.
    pub fn peer_closed(&self) -> bool {
        let s = &self.stream;
        if s.set_nonblocking(true).is_err() {
            return false;
        }
        let mut b = [0u8; 1];
        let closed = matches!(s.peek(&mut b), Ok(0));
        let _ = s.set_nonblocking(false);
        closed
    }

    /// Reads one request head line (without CRLF), counting bytes against `budget`.
    fn line(&mut self, budget: &mut usize) -> Result<String, ReadError> {
        let mut buf = Vec::new();
        let n = (&mut self.reader)
            .take(*budget as u64 + 1)
            .read_until(b'\n', &mut buf)?;
        if n == 0 {
            return Err(ReadError::Closed);
        }
        if n > *budget || buf.last() != Some(&b'\n') {
            return Err(bad(431, "request head too large"));
        }
        *budget -= n;
        buf.pop();
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
        String::from_utf8(buf).map_err(|_| bad(400, "request head is not UTF-8"))
    }

    /// Reads the next request. Answers `Expect: 100-continue` itself.
    pub fn read_request(&mut self) -> Result<Request, ReadError> {
        let mut budget = MAX_HEAD;
        let mut start = self.line(&mut budget)?;
        while start.is_empty() {
            start = self.line(&mut budget)?; // tolerate stray CRLF between requests
        }
        let mut parts = start.split(' ');
        let (Some(method), Some(target), Some(version), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(bad(400, "bad request line"));
        };
        if version != "HTTP/1.1" && version != "HTTP/1.0" {
            return Err(bad(505, "HTTP/1.0 or HTTP/1.1 only"));
        }
        let mut headers = Vec::new();
        loop {
            let line = self.line(&mut budget).map_err(|e| match e {
                ReadError::Closed => bad(400, "truncated request head"),
                e => e,
            })?;
            if line.is_empty() {
                break;
            }
            if headers.len() == MAX_HEADERS {
                return Err(bad(431, "too many headers"));
            }
            let (k, v) = line
                .split_once(':')
                .ok_or_else(|| bad(400, "bad header line"))?;
            headers.push((k.trim().to_ascii_lowercase(), v.trim().to_owned()));
        }
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let mut req = Request {
            method: method.to_ascii_uppercase(),
            path: percent_decode(path, false).ok_or_else(|| bad(400, "bad path encoding"))?,
            params: parse_query(query).ok_or_else(|| bad(400, "bad query encoding"))?,
            headers,
            body: Vec::new(),
            http10: version == "HTTP/1.0",
        };
        let chunked = req
            .header("transfer-encoding")
            .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
        let length = match req.header("content-length") {
            Some(v) if !chunked => Some(
                v.parse::<usize>()
                    .map_err(|_| bad(400, "bad Content-Length"))?,
            ),
            _ => None,
        };
        if length.is_some_and(|n| n > self.max_body) {
            return Err(bad(413, "request body too large"));
        }
        if (chunked || length.is_some_and(|n| n > 0))
            && req
                .header("expect")
                .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
        {
            self.stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
        }
        let mut body = if chunked {
            self.read_chunked()?
        } else {
            let n = length.unwrap_or(0);
            let mut body = vec![0; n];
            self.reader
                .read_exact(&mut body)
                .map_err(|e| match e.kind() {
                    io::ErrorKind::UnexpectedEof => bad(400, "truncated body"),
                    _ => ReadError::Io(e),
                })?;
            body
        };
        match req.header("content-encoding").map(str::to_ascii_lowercase) {
            None => {}
            Some(e) if e == "identity" => {}
            Some(e) if e == "gzip" || e == "x-gzip" => {
                body = gunzip(&body, self.max_body)?;
            }
            Some(e) if e == "snappy" => {} // Prometheus remote write: framing per endpoint
            Some(e) => return Err(bad(415, format!("unsupported Content-Encoding {e:?}"))),
        }
        let form = req.header("content-type").is_some_and(|t| {
            t.to_ascii_lowercase()
                .starts_with("application/x-www-form-urlencoded")
        });
        if form {
            let text = std::str::from_utf8(&body).map_err(|_| bad(400, "form is not UTF-8"))?;
            let more = parse_query(text).ok_or_else(|| bad(400, "bad form encoding"))?;
            req.params.extend(more);
        }
        req.body = body;
        Ok(req)
    }

    fn read_chunked(&mut self) -> Result<Vec<u8>, ReadError> {
        let mut body = Vec::new();
        loop {
            let mut budget = 1024;
            let line = self.line(&mut budget)?;
            let size = line.split(';').next().unwrap_or("").trim();
            let n = usize::from_str_radix(size, 16).map_err(|_| bad(400, "bad chunk size"))?;
            if n == 0 {
                // Trailers, up to the empty line.
                let mut budget = MAX_HEAD;
                while !self.line(&mut budget)?.is_empty() {}
                return Ok(body);
            }
            if body.len() + n > self.max_body {
                return Err(bad(413, "request body too large"));
            }
            let at = body.len();
            body.resize(at + n, 0);
            self.reader.read_exact(&mut body[at..])?;
            let mut crlf = [0u8; 2];
            self.reader.read_exact(&mut crlf)?;
            if crlf != *b"\r\n" {
                return Err(bad(400, "bad chunk terminator"));
            }
        }
    }
}

/// Inflates a gzip member (RFC 1952), refusing output past `limit`.
fn gunzip(data: &[u8], limit: usize) -> Result<Vec<u8>, ReadError> {
    let err = || bad(400, "bad gzip body");
    if data.len() < 18 || data[0] != 0x1f || data[1] != 0x8b || data[2] != 8 {
        return Err(err());
    }
    let flags = data[3];
    let mut at = 10;
    if flags & 4 != 0 {
        let xlen = usize::from(u16::from_le_bytes([
            *data.get(at).ok_or_else(err)?,
            *data.get(at + 1).ok_or_else(err)?,
        ]));
        at += 2 + xlen;
    }
    for bit in [8, 16] {
        if flags & bit != 0 {
            let nul = data
                .get(at..)
                .and_then(|d| d.iter().position(|&b| b == 0))
                .ok_or_else(err)?;
            at += nul + 1;
        }
    }
    if flags & 2 != 0 {
        at += 2;
    }
    let n = data.len();
    let deflated = data.get(at..n - 8).ok_or_else(err)?;
    let out =
        miniz_oxide::inflate::decompress_to_vec_with_limit(deflated, limit).map_err(|e| match e
            .status
        {
            miniz_oxide::inflate::TINFLStatus::HasMoreOutput => bad(413, "request body too large"),
            _ => err(),
        })?;
    let le = |b: &[u8]| u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    if le(&data[n - 8..n - 4]) != crc32(&out) || le(&data[n - 4..]) != out.len() as u32 {
        return Err(err());
    }
    Ok(out)
}

const CRC_TABLE: [u32; 256] = {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = (c >> 1) ^ (0xEDB8_8320 & (c & 1).wrapping_neg());
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
};

/// CRC-32 (IEEE, as in gzip).
pub fn crc32(data: &[u8]) -> u32 {
    !data.iter().fold(!0u32, |c, &b| {
        CRC_TABLE[((c ^ u32::from(b)) & 0xff) as usize] ^ (c >> 8)
    })
}

fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Decodes `%XX` (and `+` as space in query strings).
pub fn percent_decode(s: &str, plus_is_space: bool) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hi = hex(*b.get(i + 1)?)?;
                let lo = hex(*b.get(i + 2)?)?;
                out.push(hi << 4 | lo);
                i += 3;
            }
            b'+' if plus_is_space => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// `a=1&b=2` into decoded pairs.
pub fn parse_query(q: &str) -> Option<Vec<(String, String)>> {
    q.split('&')
        .filter(|kv| !kv.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            Some((percent_decode(k, true)?, percent_decode(v, true)?))
        })
        .collect()
}

fn reason(status: u16) -> &'static str {
    match status {
        100 => "Continue",
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        415 => "Unsupported Media Type",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        505 => "HTTP Version Not Supported",
        _ => "",
    }
}

/// A whole response.
#[derive(Debug)]
pub struct Response {
    /// Status code.
    pub status: u16,
    /// Extra headers.
    pub headers: Vec<(String, String)>,
    /// Body.
    pub body: Vec<u8>,
}

impl Response {
    /// A response with a body and content type.
    pub fn new(status: u16, content_type: &str, body: impl Into<Vec<u8>>) -> Response {
        Response {
            status,
            headers: vec![("Content-Type".into(), content_type.into())],
            body: body.into(),
        }
    }

    /// A JSON response.
    pub fn json(status: u16, body: impl Into<Vec<u8>>) -> Response {
        Response::new(status, "application/json", body)
    }

    /// A plain-text response.
    pub fn text(status: u16, body: impl Into<String>) -> Response {
        Response::new(status, "text/plain; charset=utf-8", body.into())
    }

    /// An empty response.
    pub fn empty(status: u16) -> Response {
        Response {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// Adds a header.
    pub fn with(mut self, name: &str, value: impl Into<String>) -> Response {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Writes the response.
    pub fn write_to(&self, w: &mut impl Write, keep_alive: bool) -> io::Result<()> {
        let mut head = format!("HTTP/1.1 {} {}\r\n", self.status, reason(self.status));
        for (k, v) in &self.headers {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        if self.status != 204 {
            head.push_str(&format!("Content-Length: {}\r\n", self.body.len()));
        }
        if !keep_alive {
            head.push_str("Connection: close\r\n");
        }
        head.push_str("\r\n");
        let mut out = head.into_bytes();
        out.extend_from_slice(&self.body);
        w.write_all(&out)?;
        w.flush()
    }
}

/// A streamed response body: chunked transfer encoding, flushed in chunks of about
/// `FLUSH_BYTES`. Dropping it without [`finish`](Chunked::finish) leaves the response
/// truncated (the client sees an error), which is how a failed stream is reported.
pub struct Chunked<'a> {
    out: &'a mut TcpStream,
    buf: Vec<u8>,
}

/// Bytes buffered before a chunk is sent.
pub const FLUSH_BYTES: usize = 1 << 20;

impl<'a> Chunked<'a> {
    /// Writes the head of a 200 response with this content type.
    pub fn start(
        out: &'a mut TcpStream,
        content_type: &str,
        keep_alive: bool,
    ) -> io::Result<Chunked<'a>> {
        let mut head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nTransfer-Encoding: chunked\r\n"
        );
        if !keep_alive {
            head.push_str("Connection: close\r\n");
        }
        head.push_str("\r\n");
        out.write_all(head.as_bytes())?;
        Ok(Chunked {
            out,
            buf: Vec::with_capacity(FLUSH_BYTES + (64 << 10)),
        })
    }

    /// Buffered output; call [`maybe_flush`](Chunked::maybe_flush) after appending.
    pub fn buf(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    /// Sends a chunk if enough is buffered.
    pub fn maybe_flush(&mut self) -> io::Result<()> {
        if self.buf.len() >= FLUSH_BYTES {
            self.flush_chunk()?;
        }
        Ok(())
    }

    fn flush_chunk(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        self.out
            .write_all(format!("{:x}\r\n", self.buf.len()).as_bytes())?;
        self.out.write_all(&self.buf)?;
        self.out.write_all(b"\r\n")?;
        self.buf.clear();
        Ok(())
    }

    /// Sends the rest and the terminating chunk.
    pub fn finish(mut self) -> io::Result<()> {
        self.flush_chunk()?;
        self.out.write_all(b"0\r\n\r\n")?;
        self.out.flush()
    }
}

/// True if the connection stays open after this request.
pub fn keep_alive(req: &Request) -> bool {
    let conn = req.header("connection").map(str::to_ascii_lowercase);
    if req.http10 {
        conn.is_some_and(|c| c.contains("keep-alive"))
    } else {
        !conn.is_some_and(|c| c.contains("close"))
    }
}
