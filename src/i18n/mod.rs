mod en;
mod zh;

use serde::{Deserialize, Serialize};
#[cfg(target_os = "macos")]
use std::process::Command;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Locale {
    #[default]
    En,
    Zh,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum LangSetting {
    #[default]
    Auto,
    En,
    Zh,
}

impl LangSetting {
    pub fn resolve(self) -> Locale {
        match self {
            LangSetting::En => Locale::En,
            LangSetting::Zh => Locale::Zh,
            LangSetting::Auto => detect_system_locale(),
        }
    }
}

pub fn detect_system_locale() -> Locale {
    for var in ["LC_ALL", "LC_MESSAGES", "LANG"] {
        if let Ok(val) = std::env::var(var) {
            let lower = val.to_lowercase();
            if lower.starts_with("zh") {
                return Locale::Zh;
            }
            if !lower.is_empty() && lower != "c" && lower != "posix" {
                return Locale::En;
            }
        }
    }

    #[cfg(target_os = "macos")]
    {
        if let Ok(output) = Command::new("defaults")
            .args(["read", "-g", "AppleLanguages"])
            .output()
            && output.status.success()
        {
            let text = String::from_utf8_lossy(&output.stdout);
            for line in text.lines() {
                let trimmed = line.trim().trim_matches(&['"', ',', '(', ')', ' '][..]);
                if trimmed.is_empty() {
                    continue;
                }
                if trimmed.to_lowercase().starts_with("zh") {
                    return Locale::Zh;
                }
                return Locale::En;
            }
        }
    }

    Locale::En
}

pub struct PathLabels {
    pub current: &'static str,
    pub terms: &'static str,
    pub uncategorized: &'static str,
    pub contents: &'static str,
    pub assignments: &'static str,
    pub attachments: &'static str,
    pub submissions: &'static str,
    pub announcements: &'static str,
    pub recordings: &'static str,
    pub grades_file: &'static str,
    pub readme_file: &'static str,
    pub info_file: &'static str,
    pub feedback_file: &'static str,
    pub volume_name: &'static str,
}

pub struct MdLabels {
    pub due_date: &'static str,
    pub possible_points: &'static str,
    pub score: &'static str,
    pub status: &'static str,
    pub attempts: &'static str,
    pub unlimited: &'static str,
    pub link: &'static str,
    pub published: &'static str,
    pub modified: &'static str,
    pub submitted_at: &'static str,
    pub description: &'static str,
    pub feedback: &'static str,
    pub grades_title: &'static str,
    pub total: &'static str,
    pub weighted_total: &'static str,
    pub item: &'static str,
    pub no_grades: &'static str,
    pub status_graded: &'static str,
    pub status_pending: &'static str,
    pub status_exempt: &'static str,
    pub status_unsubmitted: &'static str,
}

pub struct AuthMessages {
    pub not_logged_in: &'static str,
    pub no_keychain_password: &'static str,
    pub err_e21_rate_limit: &'static str,
    pub err_e01_bad_credentials: &'static str,
    pub err_e02_inactive: &'static str,
    pub err_e03_captcha: &'static str,
    pub err_e04_sms: &'static str,
    pub err_e05_otp: &'static str,
    pub err_generic: &'static str,
}

#[allow(dead_code)] // Platform-specific fields are read conditionally on macOS vs Linux.
pub struct AgentMessages {
    pub launchctl_failed: &'static str,
    pub installed_launch_agent: &'static str,
    pub removed_launch_agent: &'static str,
    pub launch_agent_not_installed: &'static str,
    pub launch_agent_status_not_installed: &'static str,
    pub launch_agent_status_loaded: &'static str,
    pub launch_agent_status_not_loaded: &'static str,
    pub installed_systemd: &'static str,
    pub removed_systemd: &'static str,
    pub systemd_not_installed: &'static str,
    pub systemd_status_not_installed: &'static str,
    pub systemd_service_label: &'static str,
}

pub struct CliMessages {
    pub prompt_username: &'static str,
    pub err_username_empty: &'static str,
    pub prompt_password: &'static str,
    pub err_password_empty: &'static str,
    pub prompt_otp: &'static str,
    pub signing_in: &'static str,
    pub logged_in_as: &'static str,
    pub logged_out: &'static str,
    pub already_running: &'static str,
    pub mounted_at: &'static str,
    pub daemon_timeout: &'static str,
    pub auth_failed: &'static str,
    pub mounted_pku_at: &'static str,
    pub unmounted: &'static str,
    pub unmount_failed: &'static str,
    pub state: &'static str,
    pub mounted: &'static str,
    pub not_mounted: &'static str,
    pub mount_point: &'static str,
    pub account: &'static str,
    pub locale: &'static str,
    pub loaded_inodes: &'static str,
    pub disk_cache: &'static str,
    pub files_unit: &'static str,
    pub cache_refreshed: &'static str,
    pub nodes_invalidated: &'static str,
    pub cleared_offline_cache: &'static str,
    pub cache_dir: &'static str,
    pub metadata_entries: &'static str,
    pub head_entries: &'static str,
    pub downloaded_files: &'static str,
    pub cache_cleared: &'static str,
    pub updated_lang: &'static str,
    pub updated_ascii_paths: &'static str,
    pub updated_mount_point: &'static str,
    pub updated_current_ttl: &'static str,
    pub updated_past_ttl: &'static str,
    pub updated_max_cache_mb: &'static str,
}

pub struct Catalog {
    pub paths: PathLabels,
    pub md: MdLabels,
    pub auth: AuthMessages,
    pub agent: AgentMessages,
    pub cli: CliMessages,
}

impl Locale {
    pub const fn catalog(self) -> &'static Catalog {
        match self {
            Locale::En => &en::CATALOG,
            Locale::Zh => &zh::CATALOG,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct I18n {
    pub locale: Locale,
    pub ascii_paths: bool,
}

impl I18n {
    pub fn new(locale: Locale, ascii_paths: bool) -> Self {
        Self {
            locale,
            ascii_paths,
        }
    }

    pub const fn path_locale(self) -> Locale {
        if self.ascii_paths {
            Locale::En
        } else {
            self.locale
        }
    }

    pub const fn paths(self) -> &'static PathLabels {
        &self.path_locale().catalog().paths
    }

    pub const fn md(self) -> &'static MdLabels {
        &self.locale.catalog().md
    }

    pub const fn auth(self) -> &'static AuthMessages {
        &self.locale.catalog().auth
    }

    pub const fn agent(self) -> &'static AgentMessages {
        &self.locale.catalog().agent
    }

    pub const fn cli(self) -> &'static CliMessages {
        &self.locale.catalog().cli
    }

    pub fn format_attempt_dir(self, index: usize, date_prefix: Option<&str>) -> String {
        match self.path_locale() {
            Locale::En => match date_prefix {
                Some(d) => format!("{index:02}-{d}_Attempt_{index}"),
                None => format!("{index:02}-Attempt_{index}"),
            },
            Locale::Zh => match date_prefix {
                Some(d) => format!("{index:02}-{d}_第{index}次提交"),
                None => format!("{index:02}-第{index}次提交"),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ascii_paths_keeps_english_dirs_with_zh_ui() {
        let i18n = I18n::new(Locale::Zh, true);
        assert_eq!(i18n.paths().contents, "Contents");
        assert_eq!(i18n.paths().grades_file, "Grades.md");
        assert_eq!(i18n.md().due_date, "截止时间");
        assert_eq!(i18n.cli().cache_cleared, "缓存已清空。");
    }

    #[test]
    fn zh_paths_localized() {
        let i18n = I18n::new(Locale::Zh, false);
        assert_eq!(i18n.paths().current, "当前学期");
        assert_eq!(i18n.paths().terms, "学期");
        assert_eq!(i18n.paths().contents, "课程内容");
        assert_eq!(i18n.paths().assignments, "作业");
        assert_eq!(i18n.paths().announcements, "公告");
        assert_eq!(i18n.paths().grades_file, "成绩.md");
    }
}
