# Changes

## 0.2.3

- Linux HTTPS uses rustls and system certificates, including `SSL_CERT_FILE`, without OpenSSL.

## 0.2.2

- `Client::direct`: a client that never uses a proxy, not even one from the environment.

## 0.2.1

- `Client::send_reader` streams a fixed-length POST once, checks the reader's length and accepts early refusals.
- `Download::cancel` stops a download during connection setup and blocked reads, keeping the part for resume.
- `download_with_notice` and `download_hf_with_notice` report the reason, try number and wait before each retry.
- Downloads regain all tries and reset the wait on new bytes. Repeated drops at the same offset still exhaust the tries.
- Automatic use of the Hugging Face token fails if the raw HTTP trace would log it.

## 0.2.0

- `Config::rules` controls access for every request. Open by default, closed with a host list, or local only.
  Restricted clients stop at redirects. `Error::Refused` names the destination or proxy before a connection.
- The Windows user's proxy settings are used when the environment names no proxy; `Config::system_proxy: false` turns that off. Loopback goes direct even after a redirect.
- `Client::send_once` returns the status, headers and body on every HTTP answer. Stream with separate total and
  stall limits or read up to a byte limit after decompression. Supports extra headers, GET, HEAD and form, JSON or binary POST.
- Requests log the method and address without credentials, query, fragment, headers or body: at info level, to this computer at debug.

## 0.1.0

- A repository of its own.
- `gear-fetch`: one blocking download client for the Gear apps: ureq 3 on native TLS, retries with backoff on transient failures only (429 and 503 honour Retry-After, up
  to 5 minutes), Range resume of a body cut short and of a `<dest>.part` left by a run that died, sha256 and size
  checked before the rename (a resumed part hashed from its start), progress callback, cancel flag; `get`,
  `get_or_missing`, `post_form`, `post_json`, `length_or_missing`, `get_range`, `download`; `hf::url` (a commit hash
  only), `hf::token`, `hf::org`, `hf::File` and `download_hf` (refuses a file not published yet). User agent
  `gear-fetch/<version>`, or the app's own (`set_user_agent`: tile and geocoding services ask an app to name itself).
