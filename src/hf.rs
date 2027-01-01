//! Hugging Face: a file's address pinned to a commit, the token (`HF_TOKEN`, else the one the hf command line
//! stores), sent to huggingface.co over https and nowhere else (its redirects to a CDN go without it), and the
//! organisation an app takes its files from (`GEAR_HF_ORG` overrides the app's own constant).

use std::path::{Path, PathBuf};

use crate::{Client, Download, Error, Result, RetryNotice};

/// The host a token goes to.
pub const HOST: &str = "huggingface.co";

/// The organisation an app's files are in: `GEAR_HF_ORG` when set, else the app's `default`.
pub fn org(default: &str) -> String {
    std::env::var("GEAR_HF_ORG").ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).unwrap_or_else(|| default.to_string())
}

/// A commit hash (40 hex digits): what a revision is pinned to.
pub fn is_commit(revision: &str) -> bool {
    revision.len() == 40 && revision.bytes().all(|b| b.is_ascii_hexdigit())
}

/// A sha256 (64 hex digits).
pub fn is_sha256(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The address of `file` in `repo` (`owner/name`) at `revision`, which must be a commit hash: a branch moves, and
/// the file with it.
pub fn url(repo: &str, revision: &str, file: &str) -> Result<String> {
    if !is_commit(revision) {
        return Err(Error::Unpinned { revision: revision.to_string() });
    }
    Ok(format!("https://{HOST}/{}/resolve/{revision}/{}", crate::encode(repo.trim_matches('/'), true), crate::encode(file.trim_start_matches('/'), true)))
}

/// Whether a request to `url` carries the token: https to huggingface.co itself, nothing else.
pub fn takes_token(url: &str) -> bool {
    url.get(..8).is_some_and(|s| s.eq_ignore_ascii_case("https://")) && url[8..].split(['/', '?', '#']).next().is_some_and(|h| h.eq_ignore_ascii_case(HOST))
}

/// The token: `HF_TOKEN`, else the file the hf command line stores it in (`HF_TOKEN_PATH`, else `token` in
/// `HF_HOME`, else in `~/.cache/huggingface`).
pub fn token() -> Option<String> {
    token_from(&|k| std::env::var(k).ok(), &|p| std::fs::read_to_string(p).ok())
}

/// `token` with the environment and the file system given (for tests).
pub fn token_from(env: &dyn Fn(&str) -> Option<String>, read: &dyn Fn(&Path) -> Option<String>) -> Option<String> {
    let set = |k: &str| env(k).map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
    if let Some(t) = set("HF_TOKEN") {
        return Some(t);
    }
    let home = || {
        set("HF_HOME").map(PathBuf::from).or_else(|| set("XDG_CACHE_HOME").map(|c| PathBuf::from(c).join("huggingface"))).or_else(|| set("HOME").or_else(|| set("USERPROFILE")).map(|h| PathBuf::from(h).join(".cache").join("huggingface")))
    };
    let path = set("HF_TOKEN_PATH").map(PathBuf::from).or_else(|| home().map(|h| h.join("token")))?;
    read(&path).map(|t| t.trim().to_string()).filter(|t| !t.is_empty())
}

/// A file in a repository, as an app's manifest pins it.
#[derive(Clone, Copy, Debug)]
pub struct File<'a> {
    /// `owner/name`.
    pub repo: &'a str,
    /// The commit it is read at.
    pub revision: &'a str,
    /// Its path in the repository.
    pub path: &'a str,
    pub sha256: &'a str,
    pub size: u64,
}

impl File<'_> {
    /// Uploaded and pinned: a commit, a sha256 and a size (a manifest written before the upload has placeholders).
    pub fn published(&self) -> bool {
        is_commit(self.revision) && is_sha256(self.sha256) && self.size > 0
    }

    pub fn url(&self) -> Result<String> {
        url(self.repo, self.revision, self.path)
    }
}

impl Client {
    /// `file` into `dest`, its size and sha256 checked (those of `opts` are not used); refused when it is not
    /// published yet.
    pub fn download_hf<'a>(&self, file: &File<'a>, dest: &Path, opts: Download<'a>) -> Result<u64> {
        self.download_hf_with_notice(file, dest, opts, &mut |_, _, _| {})
    }

    /// Like [`Self::download_hf`], with the retry notices of [`Self::download_with_notice`].
    pub fn download_hf_with_notice<'a>(&self, file: &File<'a>, dest: &Path, opts: Download<'a>, notice: RetryNotice) -> Result<u64> {
        if !file.published() {
            return Err(Error::NotPublished { what: format!("{} in {}", file.path, file.repo) });
        }
        self.download_with_notice(&file.url()?, dest, Download { sha256: Some(file.sha256), size: Some(file.size), ..opts }, notice)
    }
}

/// `client().download_hf`.
pub fn download<'a>(file: &File<'a>, dest: &Path, opts: Download<'a>) -> Result<u64> {
    crate::client().download_hf(file, dest, opts)
}

#[cfg(test)]
mod tests {
    use super::*;

    const C: &str = "0123456789abcdef0123456789abcdef01234567";

    #[test]
    fn urls_are_pinned() {
        assert_eq!(url("Org/model-a", C, "sub dir/m.onnx").unwrap(), format!("https://huggingface.co/Org/model-a/resolve/{C}/sub%20dir/m.onnx"));
        assert!(matches!(url("Org/m", "main", "m.onnx"), Err(Error::Unpinned { .. })));
        assert!(!is_commit(&C[..39]) && is_commit(C) && !is_commit(&format!("{}g", &C[..39])));
    }

    #[test]
    fn the_token_goes_to_hugging_face_alone() {
        assert!(takes_token("https://huggingface.co/a/b/resolve/x/f"));
        assert!(takes_token("HTTPS://HuggingFace.co/a"));
        assert!(!takes_token("http://huggingface.co/a"));
        assert!(!takes_token("https://huggingface.co.evil.org/a"));
        assert!(!takes_token("https://cdn-lfs.huggingface.co/a"));
        assert!(!takes_token("https://evil.org/huggingface.co"));
        assert!(!takes_token("https://huggingface.co:8443/a"));
        assert!(!takes_token("https://user@huggingface.co/a"));
    }

    #[test]
    fn where_the_token_comes_from() {
        let env = |pairs: &'static [(&'static str, &'static str)]| move |k: &str| pairs.iter().find(|p| p.0 == k).map(|p| p.1.to_string());
        // (Path compares by components: either separator)
        let files = |p: &Path| [("/h/token", "hf_home"), ("/home/u/.cache/huggingface/token", "hf_cache"), ("/x/huggingface/token", "hf_xdg"), ("/t", "hf_path")].iter().find(|f| p == Path::new(f.0)).map(|f| format!(" {}\n", f.1));
        assert_eq!(token_from(&env(&[("HF_TOKEN", " hf_a "), ("HF_HOME", "/h")]), &files).as_deref(), Some("hf_a"));
        assert_eq!(token_from(&env(&[("HF_HOME", "/h")]), &files).as_deref(), Some("hf_home"));
        assert_eq!(token_from(&env(&[("HF_TOKEN_PATH", "/t"), ("HF_HOME", "/h")]), &files).as_deref(), Some("hf_path"));
        assert_eq!(token_from(&env(&[("HOME", "/home/u")]), &files).as_deref(), Some("hf_cache"));
        assert_eq!(token_from(&env(&[("XDG_CACHE_HOME", "/x"), ("HOME", "/home/u")]), &files).as_deref(), Some("hf_xdg"));
        assert_eq!(token_from(&env(&[("HF_TOKEN", "  "), ("HOME", "/nobody")]), &files), None);
    }

    #[test]
    fn placeholders_are_not_published() {
        let f = File { repo: "Org/m", revision: C, path: "m.onnx", sha256: &"ab".repeat(32), size: 10 };
        assert!(f.published());
        assert!(!File { revision: "TODO", ..f }.published());
        assert!(!File { sha256: "TODO", ..f }.published());
        assert!(!File { size: 0, ..f }.published());
        assert!(matches!(Client::new(crate::Config { hf_token: None, ..Default::default() }).download_hf(&File { revision: "TODO", ..f }, Path::new("x"), Download::default()), Err(Error::NotPublished { .. })));
    }
}
