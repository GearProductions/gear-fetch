# Gear Fetch

One blocking HTTP client for the Gear apps. Rust 1.90, no C toolchain on Windows.
Linux uses built-in rustls with system certificates or the PEM bundle in `SSL_CERT_FILE`. Windows and macOS use system TLS and the system trust store.

## Which call to use

| What the app needs | Call on `Client` | Result |
|---|---|---|
| An HTTP answer the app handles itself | `send_once(url, request)` | `Reply` for every status, including 3xx, 4xx and 5xx. No retries or redirects |
| A POST from a file or another reader | `send_reader(url, content_type, &mut reader, size, request)` | Same `Reply`, one streamed POST with a Content-Length |
| A small body with retries | `get`, `post_form`, `post_json`, or `body` with a `Method` | Decoded bytes |
| A tile that may be missing | `get_or_missing` | Bytes or `None` on 404 |
| The size without the body | `length_or_missing` | HEAD length or `None` on 404 |
| Part of a file | `get_range` | Bytes in the inclusive range |
| A file on disk | `download` | Byte count after resume, optional size and SHA-256 checks and rename |
| A file with a notice before each retry | `download_with_notice(url, dest, opts, &mut notice)` | Same byte count, plus a callback with the reason, try number and wait |
| A Hugging Face file pinned to a commit | `download_hf` | Same, with the size and SHA-256 from `hf::File` |
| A pinned file with retry notices | `download_hf_with_notice(file, dest, opts, &mut notice)` | Same checks and callback |

Use `client()` for the shared defaults. The free functions use that client too. For a private local server,
keep a separate client and use it for every call to that server.

```rust
use gear_fetch::{Client, Config, Method, Request, Rules};
use std::time::Duration;

let local = Client::new(Config { rules: Rules::LocalOnly, ..Config::default() });
let reply = local.send_once("http://127.0.0.1:8188/prompt", Request {
    method: Method::Json("{}"),
    headers: &[("Accept", "application/json")],
    total: Duration::from_secs(600),
    stall: Duration::from_secs(90),
})?;
let status = reply.status();
let body = reply.into_bytes(1 << 20)?;
```

`Request` defaults to GET, 30 minutes total including the body, and 60 seconds per read. For POST use
`Method::Json`, `Method::Form` or `Method::Bytes { content_type, body }`. Inspect `reply.header(name)` or
`reply.headers()` before taking the body. Use `reply.into_reader()` to stream it as it arrives, or
`reply.into_bytes(limit)` to read it into memory and fail if the decoded body exceeds the byte limit.

`send_reader` uses the headers and time limits from `Request` and always posts the reader. Leave Content-Type,
Content-Length, Transfer-Encoding and Expect to the client. The reader must return EOF immediately after
`size` bytes. A shorter or longer body fails. A nonempty POST uses `Expect: 100-continue` so an early refusal
can return a reply without consuming the reader. The time limits cover network I/O. A blocking reader
must provide its own timeout.

The retrying calls retry connection failures, 408, 429 and transient 5xx responses. Downloads keep
`<dest>.part` on interruption and resume by range. Set the atomic flag in `Download::cancel` to stop even
while connecting or waiting for bytes. The caller owns the file and runs both callbacks.

For files, `Retry::tries` counts consecutive tries without new bytes. Passing the furthest byte reached
restores all tries and resets the backoff. Replaying a prefix does neither. The optional notice
`|why: &str, attempt: u64, wait: Duration|` runs before each retry wait, including a server's Retry-After.
Try numbers start at one and keep increasing across resumes within the call. A final error goes to the caller directly.

The Hugging Face token (from `HF_TOKEN` or the hf command line) goes only to
`https://huggingface.co`, a redirect to another host goes without it. Keep `ureq_proto` below TRACE. Its raw HTTP dump includes
headers and bodies, so the client refuses automatic token use when that dump is enabled.
`GEAR_HF_ORG` overrides the app's organisation.

## Addresses and proxies

Set `Config::rules` directly. No policy file is needed.

- `Rules::Open` (default) permits any host. Retrying calls follow redirects and choose the route again at each hop.
- `Rules::LocalOnly` permits exactly `localhost`, `127.0.0.1` and `::1`.
- `Rules::Closed { allow: vec!["models.example".into()] }` also permits the listed hosts. Entries may be
  host names or URLs. Only the exact host matters, ignoring case, scheme and port.

Both restricted modes stop at redirects. Retrying calls return `Error::Status` for a redirect.
A disallowed host or proxy gives `Error::Refused` before connecting, without retries.

The environment supplies `ALL_PROXY`, `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY`. Without them the
Windows user's manual proxy and exclusions apply, as in a browser. `Config::system_proxy: false` turns that off. Loopback always goes direct.
`Client::direct` makes a client that uses no proxy at all, not even the environment's: for a server in the studio's own network.
Where a proxy is used its host must also pass the rules.

Each request logs its method and address through `log`, at info level, or debug for this computer itself. The line omits credentials, query,
fragment, headers and body. Keep secrets out of URL paths.

## Adding the crate

```toml
gear-fetch = { git = "https://github.com/GearProductions/gear-fetch", tag = "v0.2.3" }
```

To work on both at once, point the app at a local checkout.

```toml
[patch."https://github.com/GearProductions/gear-fetch"]
gear-fetch = { path = "../gear-fetch" }
```

## Contributing

Pure Rust on Windows and macOS. `cargo test` and `cargo clippy --release --all-targets` stay clean; the code is not
formatted with rustfmt. Every app uses this interface, so a change to it gets a line in `CHANGES.md`.

## Licence

[Apache License 2.0](LICENSE). Whoever passes it on keeps the [NOTICE](NOTICE) file with it.
