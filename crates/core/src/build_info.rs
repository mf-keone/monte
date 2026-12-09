//! What a deployed binary logs at startup so an operator can tell which build
//! a service runs and where it was started from.

/// `<binary> git_commit=<hash> exe=<path>` for the calling binary. Expands in
/// the binary's own crate, which must use `crates/build_git_commit.rs` as its
/// build script to define `MONTE_GIT_COMMIT`.
#[macro_export]
macro_rules! startup_line {
    () => {
        $crate::build_info::startup_line(env!("CARGO_BIN_NAME"), env!("MONTE_GIT_COMMIT"))
    };
}

/// Identifies the extension repo a downstream binary was built from, so
/// startup logs and the LiveViewer strategy log record both `monte`'s commit
/// and the extension's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtensionBuildInfo<'a> {
    pub name: &'a str,
    pub git_commit: &'a str,
}

impl<'a> ExtensionBuildInfo<'a> {
    pub const fn new(name: &'a str, git_commit: &'a str) -> Self {
        Self { name, git_commit }
    }
}

pub fn startup_line(binary: &str, git_commit: &str) -> String {
    startup_line_with_extension(binary, git_commit, None)
}

pub fn startup_line_with_extension(
    binary: &str,
    git_commit: &str,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> String {
    // Resolved now, at startup: once a rebuild replaces the file, Linux
    // reports a running process's executable as `<path> (deleted)`.
    let exe = std::env::current_exe()
        .map(|path| path.display().to_string())
        .unwrap_or_else(|_| "unknown".to_owned());
    format_startup_line(binary, git_commit, extension, &exe)
}

fn format_startup_line(
    binary: &str,
    git_commit: &str,
    extension: Option<ExtensionBuildInfo<'_>>,
    exe: &str,
) -> String {
    match extension {
        Some(ext) => format!(
            "{binary} git_commit={git_commit} ext={}@{} exe={exe}",
            ext.name, ext.git_commit
        ),
        None => format!("{binary} git_commit={git_commit} exe={exe}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_startup_line_without_extension() {
        assert_eq!(
            format_startup_line("monte_bot", "abcdef123456", None, "/srv/monte/monte_bot"),
            "monte_bot git_commit=abcdef123456 exe=/srv/monte/monte_bot"
        );
    }

    #[test]
    fn formats_startup_line_with_extension() {
        let ext = ExtensionBuildInfo::new("monte-ext1", "90c580339ec9");
        assert_eq!(
            format_startup_line(
                "monte_bot",
                "abcdef123456",
                Some(ext),
                "/srv/monte/monte_bot"
            ),
            "monte_bot git_commit=abcdef123456 ext=monte-ext1@90c580339ec9 exe=/srv/monte/monte_bot"
        );
    }
}
