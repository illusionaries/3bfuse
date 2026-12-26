pub mod recordings;

use crate::auth::AuthManager;
use crate::models::{
    AcademicTerm, Announcement, AssignmentAttempt, AssignmentSubmittedFile, ContentFile,
    ContentKind, Course, CourseContent, CourseGrade, CourseRole, GradeColumn, GradeItem, UserGrade,
    UserProfile, term_name,
};
use anyhow::Context as _;
use chrono::{DateTime, Utc};
use futures_util::StreamExt as _;
use regex::Regex;
use reqwest::header::{ACCEPT, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, LAST_MODIFIED, RANGE};
use scraper::{Html, Selector};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use tokio::io::AsyncWriteExt as _;
use tokio::sync::Semaphore;
use url::Url;

pub const BASE_URL: &str = "https://course.pku.edu.cn";

#[derive(Debug, Clone, Copy)]
pub struct RemoteFileHead {
    pub size: Option<u64>,
    pub mtime: Option<i64>,
}

pub struct BlackboardClient {
    auth: Arc<AuthManager>,
    sem: Arc<Semaphore>,
}

impl BlackboardClient {
    pub fn new(auth: Arc<AuthManager>, max_concurrency: usize) -> Self {
        Self {
            auth,
            sem: Arc::new(Semaphore::new(max_concurrency.max(1))),
        }
    }

    fn make_url(path: &str, query: &[(&str, &str)]) -> anyhow::Result<Url> {
        let mut url = if path.starts_with("http://") || path.starts_with("https://") {
            Url::parse(path)?
        } else {
            let base = Url::parse(BASE_URL)?;
            base.join(path)?
        };
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in query {
                pairs.append_pair(k, v);
            }
        }
        Ok(url)
    }

    async fn send_with_reauth<F>(&self, build: F) -> anyhow::Result<reqwest::Response>
    where
        F: Fn(&reqwest::Client) -> reqwest::RequestBuilder,
    {
        for attempt in 0..2 {
            let _permit = self.sem.acquire().await.context("acquire HTTP semaphore")?;
            let resp = build(&self.auth.http).send().await?;
            if is_login_redirect(&resp) {
                drop(_permit);
                if attempt == 0 {
                    self.auth.try_reauth().await?;
                    continue;
                }
                anyhow::bail!("Blackboard session unauthorized after re-auth");
            }
            return Ok(resp);
        }
        unreachable!()
    }

    /// Unified authenticated body fetcher that also detects HTTP 200 HTML login pages
    /// and transparently re-authenticates once without holding the concurrency permit.
    async fn send_checked_bytes<F, P>(
        &self,
        url: &Url,
        build: F,
        is_unauth_body: P,
    ) -> anyhow::Result<Vec<u8>>
    where
        F: Fn(&reqwest::Client) -> reqwest::RequestBuilder,
        P: Fn(&str, &[u8]) -> bool,
    {
        for attempt in 0..2 {
            let resp = self.send_with_reauth(&build).await?;
            let status = resp.status();
            let content_type = resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_ascii_lowercase();
            let bytes = resp.bytes().await?;

            if is_unauth_body(&content_type, &bytes) {
                if attempt == 0 {
                    self.auth.try_reauth().await?;
                    continue;
                }
                anyhow::bail!("Blackboard login required for {}", url.path());
            }

            anyhow::ensure!(
                status.is_success(),
                "GET {} failed with HTTP {}",
                url.path(),
                status
            );
            return Ok(bytes.to_vec());
        }
        unreachable!()
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> anyhow::Result<T> {
        let url = Self::make_url(path, query)?;
        let bytes = self
            .send_checked_bytes(
                &url,
                |c| c.get(url.clone()).header(ACCEPT, "application/json"),
                |ct, _| ct.contains("text/html"),
            )
            .await?;
        serde_json::from_slice(&bytes).with_context(|| format!("decode JSON from {}", url.path()))
    }

    async fn get_all_pages<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
        max_pages: usize,
    ) -> anyhow::Result<Vec<T>> {
        #[derive(Deserialize)]
        struct PagedDto<I> {
            #[serde(default = "Vec::new")]
            results: Vec<I>,
            paging: Option<PagingDto>,
        }
        #[derive(Deserialize)]
        struct PagingDto {
            #[serde(rename = "nextPage")]
            next_page: Option<String>,
        }

        let mut all = Vec::new();
        let mut next: Option<String> = None;
        for page_idx in 0..max_pages {
            let page: PagedDto<T> = if page_idx == 0 {
                self.get_json(path, query).await?
            } else if let Some(ref np) = next {
                self.get_json(np, &[]).await?
            } else {
                break;
            };
            all.extend(page.results);
            match page.paging.and_then(|p| p.next_page) {
                Some(np) if !np.is_empty() => next = Some(np),
                _ => break,
            }
        }
        Ok(all)
    }

    async fn get_html(&self, path: &str, query: &[(&str, &str)]) -> anyhow::Result<String> {
        let url = Self::make_url(path, query)?;
        let bytes = self
            .send_checked_bytes(
                &url,
                |c| {
                    c.get(url.clone())
                        .header(ACCEPT, "text/html,application/xhtml+xml,*/*;q=0.8")
                },
                |_, body| {
                    std::str::from_utf8(body)
                        .map(looks_like_login_html)
                        .unwrap_or(false)
                },
            )
            .await?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    pub async fn profile(&self) -> anyhow::Result<UserProfile> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ProfileDto {
            id: String,
            user_name: String,
            given_name: Option<String>,
            family_name: Option<String>,
            email_address: Option<String>,
        }
        let dto: ProfileDto = self.get_json("/learn/api/v1/users/me", &[]).await?;
        Ok(UserProfile {
            id: dto.id,
            user_name: dto.user_name,
            given_name: dto.given_name.unwrap_or_default(),
            family_name: dto.family_name.unwrap_or_default(),
            email: dto.email_address.unwrap_or_default(),
        })
    }

    pub async fn terms(&self) -> anyhow::Result<Vec<AcademicTerm>> {
        #[derive(Deserialize)]
        struct TermDto {
            id: String,
            name: String,
        }
        let items: Vec<TermDto> = self
            .get_all_pages("/learn/api/v1/terms", &[("limit", "100")], 10)
            .await?;
        let mut seen = HashSet::new();
        let mut terms = Vec::new();
        for item in items {
            if !seen.insert(item.id.clone()) {
                continue;
            }
            let sort_key = term_name::sort_key(&item.name);
            let dir_name = term_name::dir_name(&item.name);
            terms.push(AcademicTerm {
                id: item.id,
                name: item.name,
                dir_name,
                sort_key,
            });
        }
        terms.sort_by(|a, b| {
            b.sort_key
                .cmp(&a.sort_key)
                .then_with(|| a.name.cmp(&b.name))
        });
        Ok(terms)
    }

    pub async fn enrollments(&self) -> anyhow::Result<Vec<Course>> {
        #[derive(Deserialize)]
        struct TermDto {
            name: String,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct CourseDto {
            id: String,
            course_id: Option<String>,
            name: Option<String>,
            display_name: Option<String>,
            description: Option<String>,
            term_id: Option<String>,
            term: Option<TermDto>,
            is_available: Option<bool>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct MembershipDto {
            role: Option<String>,
            is_available: Option<bool>,
            course: Option<CourseDto>,
        }

        let memberships: Vec<MembershipDto> = self
            .get_all_pages(
                "/learn/api/v1/users/me/memberships",
                &[("expand", "course"), ("limit", "200")],
                20,
            )
            .await?;

        // Build term ID -> AcademicTerm lookup for courses that have termId without embedded term object.
        let terms_map: HashMap<String, AcademicTerm> = self
            .terms()
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|t| (t.id.clone(), t))
            .collect();

        let mut seen = HashSet::new();
        let mut courses = Vec::new();
        for m in memberships {
            let Some(dto) = m.course else { continue };
            if !seen.insert(dto.id.clone()) {
                continue;
            }
            let display = dto
                .display_name
                .clone()
                .or_else(|| dto.name.clone())
                .unwrap_or_else(|| dto.id.clone());
            let raw_name = dto.name.unwrap_or_else(|| display.clone());
            let title = term_name::strip_term_suffix(&display);

            let resolved_term_name = dto
                .term
                .map(|t| t.name)
                .or_else(|| {
                    dto.term_id
                        .as_deref()
                        .and_then(|tid| terms_map.get(tid))
                        .map(|t| t.name.clone())
                })
                .or_else(|| term_name::embedded_in_course_name(&raw_name))
                .or_else(|| term_name::embedded_in_course_name(&display));

            let term_sort_key = resolved_term_name
                .as_deref()
                .map(term_name::sort_key)
                .unwrap_or(0);
            let term_dir_name = resolved_term_name.as_deref().map(term_name::dir_name);

            courses.push(Course {
                id: dto.id.clone(),
                external_id: dto.course_id.unwrap_or(dto.id),
                name: raw_name,
                title,
                description: dto.description.unwrap_or_default(),
                term_id: dto.term_id,
                term_name: resolved_term_name,
                term_dir_name,
                term_sort_key,
                role: CourseRole::from_api(m.role.as_deref()),
                is_available: m.is_available.or(dto.is_available).unwrap_or(true),
            });
        }

        courses.sort_by(|a, b| {
            b.term_sort_key
                .cmp(&a.term_sort_key)
                .then_with(|| a.title.cmp(&b.title))
        });
        Ok(courses)
    }

    pub async fn contents(
        &self,
        course_id: &str,
        parent_id: Option<&str>,
    ) -> anyhow::Result<Vec<CourseContent>> {
        let path = match parent_id {
            Some(pid) => format!("/learn/api/v1/courses/{course_id}/contents/{pid}/children"),
            None => format!("/learn/api/v1/courses/{course_id}/contents"),
        };

        let dtos: Vec<ContentDto> = self.get_all_pages(&path, &[("limit", "200")], 20).await?;

        // Augment folder contents with multi-attachments scraped from listContent.jsp.
        let scraped_map = if let Some(folder_id) = parent_id {
            match self.scrape_folder_attachments(course_id, folder_id).await {
                Ok(m) => m,
                Err(e) => {
                    log::debug!(
                        "listContent.jsp attachment scrape skipped for {course_id}/{folder_id}: {e}"
                    );
                    HashMap::new()
                }
            }
        } else {
            HashMap::new()
        };

        let mut items: Vec<CourseContent> = dtos
            .into_iter()
            .map(|dto| {
                let mut item = content_from_dto(dto, course_id);
                if let Some(extra) = scraped_map.get(&item.id) {
                    let mut seen: HashSet<String> = item
                        .file
                        .iter()
                        .map(|f| f.url.clone())
                        .chain(item.attachments.iter().map(|a| a.url.clone()))
                        .collect();
                    for att in extra {
                        if seen.insert(att.url.clone()) {
                            item.attachments.push(att.clone());
                        }
                    }
                }
                item
            })
            .collect();

        // For pure File items whose REST payload lacked permanentUrl, try resolving the redirect URL.
        for item in &mut items {
            if item.kind == ContentKind::File
                && item.all_files().is_empty()
                && let Ok(Some(file)) = self
                    .resolve_content_file_redirect(course_id, &item.id)
                    .await
            {
                item.file = Some(file);
            }
        }

        items.sort_by(|a, b| {
            a.position
                .cmp(&b.position)
                .then_with(|| a.title.cmp(&b.title))
        });
        Ok(items)
    }

    async fn scrape_folder_attachments(
        &self,
        course_id: &str,
        folder_id: &str,
    ) -> anyhow::Result<HashMap<String, Vec<ContentFile>>> {
        let html = self
            .get_html(
                "/webapps/blackboard/content/listContent.jsp",
                &[("course_id", course_id), ("content_id", folder_id)],
            )
            .await?;
        Ok(parse_folder_attachments_html(&html))
    }

    async fn resolve_content_file_redirect(
        &self,
        course_id: &str,
        content_id: &str,
    ) -> anyhow::Result<Option<ContentFile>> {
        let html = self
            .get_html(
                "/webapps/blackboard/execute/content/file",
                &[
                    ("cmd", "view"),
                    ("content_id", content_id),
                    ("course_id", course_id),
                    ("launch_in_new", "true"),
                ],
            )
            .await?;
        static DOC_LOC_RE: OnceLock<Regex> = OnceLock::new();
        let re =
            DOC_LOC_RE.get_or_init(|| Regex::new(r"document\.location\s*=\s*'([^']+)'").unwrap());
        let Some(caps) = re.captures(&html) else {
            return Ok(None);
        };
        let href = caps.get(1).unwrap().as_str();
        let url = Self::make_url(href, &[])?;
        let name = url
            .path_segments()
            .and_then(|mut s| s.next_back())
            .map(|seg| {
                percent_encoding::percent_decode_str(seg)
                    .decode_utf8_lossy()
                    .into_owned()
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "file".to_string());
        Ok(Some(ContentFile {
            name,
            mime_type: None,
            url: url.to_string(),
            size: None,
        }))
    }

    pub async fn announcements(&self, course_id: &str) -> anyhow::Result<Vec<Announcement>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct BodyDto {
            raw_text: Option<String>,
            display_text: Option<String>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct AnnouncementDto {
            id: String,
            course_id: Option<String>,
            title: Option<String>,
            body: Option<BodyDto>,
            created_date: Option<DateTime<Utc>>,
            modified_date: Option<DateTime<Utc>>,
            position: Option<i32>,
            is_draft: Option<bool>,
        }

        let dtos: Vec<AnnouncementDto> = self
            .get_all_pages(
                &format!("/learn/api/v1/courses/{course_id}/announcements"),
                &[("limit", "100")],
                10,
            )
            .await?;

        let mut list: Vec<Announcement> = dtos
            .into_iter()
            .filter(|d| d.is_draft != Some(true))
            .filter_map(|d| {
                let created = d.created_date.or(d.modified_date)?;
                let body_html = d
                    .body
                    .and_then(|b| b.display_text.or(b.raw_text))
                    .unwrap_or_default();
                Some(Announcement {
                    id: d.id,
                    course_id: d.course_id.unwrap_or_else(|| course_id.to_string()),
                    title: d.title.unwrap_or_else(|| "Untitled".to_string()),
                    body_html,
                    created,
                    modified: d.modified_date,
                    position: d.position.unwrap_or(0),
                })
            })
            .collect();

        list.sort_by_key(|a| std::cmp::Reverse(a.created));
        Ok(list)
    }

    pub async fn course_grade(&self, course_id: &str) -> anyhow::Result<CourseGrade> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct GradeColumnDto {
            id: String,
            column_name: Option<String>,
            possible: Option<f64>,
            due_date: Option<DateTime<Utc>>,
            visible: Option<bool>,
            deleted: Option<bool>,
            calculation_type: Option<String>,
            content_id: Option<String>,
            grades_released: Option<bool>,
        }
        #[derive(Deserialize)]
        struct DisplayGradeDto {
            score: Option<f64>,
            text: Option<String>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct UserGradeDto {
            column_id: String,
            status: Option<String>,
            display_grade: Option<DisplayGradeDto>,
            exempt: Option<bool>,
        }
        #[derive(Deserialize)]
        struct UserGradesDto {
            #[serde(default)]
            results: Vec<UserGradeDto>,
        }

        let cols_path = format!("/learn/api/v1/courses/{course_id}/gradebook/columns");
        let grades_path = format!("/learn/api/public/v2/courses/{course_id}/gradebook/users/me");

        let (cols_res, grades_res) = tokio::join!(
            self.get_all_pages::<GradeColumnDto>(&cols_path, &[("limit", "200")], 10),
            self.get_json::<UserGradesDto>(&grades_path, &[])
        );

        let columns: Vec<GradeColumn> = cols_res?
            .into_iter()
            .filter(|c| c.deleted != Some(true))
            .map(|c| GradeColumn {
                id: c.id,
                name: c.column_name.unwrap_or_else(|| "Untitled".to_string()),
                possible: c.possible.unwrap_or(0.0),
                due_date: c.due_date,
                is_visible: c.visible.unwrap_or(true),
                calculation_type: c.calculation_type,
                content_id: c.content_id,
                grades_released: c.grades_released.unwrap_or(false),
            })
            .collect();

        let user_grades: HashMap<String, UserGrade> = grades_res
            .map(|dto| {
                dto.results
                    .into_iter()
                    .map(|g| {
                        let ug = UserGrade {
                            column_id: g.column_id.clone(),
                            score: g.display_grade.as_ref().and_then(|d| d.score),
                            text: g.display_grade.and_then(|d| d.text),
                            status: g.status,
                            exempt: g.exempt.unwrap_or(false),
                        };
                        (g.column_id, ug)
                    })
                    .collect()
            })
            .unwrap_or_default();

        let all: Vec<GradeItem> = columns
            .into_iter()
            .map(|col| {
                let ug = user_grades.get(&col.id);
                GradeItem {
                    score: ug.and_then(|u| u.score),
                    text: ug.and_then(|u| u.text.clone()),
                    status: ug.and_then(|u| u.status.clone()),
                    exempt: ug.map(|u| u.exempt).unwrap_or(false),
                    column: col,
                }
            })
            .collect();

        let total = all
            .iter()
            .find(|i| i.column.is_total() && !i.column.is_weighted_total())
            .cloned();
        let weighted_total = all.iter().find(|i| i.column.is_weighted_total()).cloned();
        let mut items: Vec<GradeItem> = all.into_iter().filter(|i| !i.column.is_total()).collect();
        items.sort_by(|a, b| match (a.column.due_date, b.column.due_date) {
            (Some(la), Some(lb)) if la != lb => la.cmp(&lb),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            _ => a.column.name.cmp(&b.column.name),
        });

        Ok(CourseGrade {
            course_id: course_id.to_string(),
            items,
            total,
            weighted_total,
        })
    }

    pub async fn assignment_upload_attachments(
        &self,
        course_id: &str,
        content_id: &str,
    ) -> anyhow::Result<Vec<ContentFile>> {
        let html = self
            .get_html(
                "/webapps/assignment/uploadAssignment",
                &[
                    ("action", "newAttempt"),
                    ("content_id", content_id),
                    ("course_id", course_id),
                ],
            )
            .await?;
        Ok(parse_bbcswebdav_links(&html))
    }

    pub async fn assignment_attempts(
        &self,
        course_id: &str,
        content_id: &str,
        column_id: &str,
    ) -> anyhow::Result<Vec<AssignmentAttempt>> {
        #[derive(Deserialize)]
        struct DisplayGradeDto {
            score: Option<f64>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ReceiptDto {
            submission_date: Option<DateTime<Utc>>,
            submission_total_size: Option<u64>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct AttemptDto {
            id: String,
            status: Option<String>,
            created: Option<DateTime<Utc>>,
            display_grade: Option<DisplayGradeDto>,
            feedback: Option<String>,
            attempt_receipt: Option<ReceiptDto>,
        }
        #[derive(Deserialize)]
        struct AttemptsDto {
            #[serde(default)]
            results: Vec<AttemptDto>,
        }

        let path = format!(
            "/learn/api/public/v2/courses/{course_id}/gradebook/columns/{column_id}/attempts"
        );
        let dtos = match self.get_json::<AttemptsDto>(&path, &[]).await {
            Ok(d) => d.results,
            Err(e) => {
                log::debug!("attempts fetch failed for {course_id}/{column_id}: {e}");
                return Ok(Vec::new());
            }
        };

        let mut results = Vec::new();
        for (idx, dto) in dtos.into_iter().enumerate() {
            let (label, files) = match self
                .get_html(
                    "/webapps/assignment/uploadAssignment",
                    &[
                        ("mode", "view"),
                        ("content_id", content_id),
                        ("course_id", course_id),
                        ("attempt_id", &dto.id),
                    ],
                )
                .await
            {
                Ok(html) => parse_attempt_view_html(&html),
                Err(e) => {
                    log::debug!("attempt view HTML failed for {}: {e}", dto.id);
                    (None, Vec::new())
                }
            };

            let submission_size = dto
                .attempt_receipt
                .as_ref()
                .and_then(|r| r.submission_total_size);
            results.push(AssignmentAttempt {
                id: dto.id,
                label: label.unwrap_or_else(|| format!("Attempt {}", idx + 1)),
                status: dto.status,
                score: dto.display_grade.and_then(|g| g.score),
                submitted_at: dto
                    .attempt_receipt
                    .and_then(|r| r.submission_date)
                    .or(dto.created),
                submission_size,
                feedback_html: dto.feedback,
                files,
            });
        }

        results.sort_by_key(|a| a.submitted_at);
        Ok(results)
    }

    /// Resolve file size and modification time using HEAD, falling back to Range: bytes=0-0.
    pub async fn probe_remote_file(&self, raw_url: &str) -> anyhow::Result<RemoteFileHead> {
        let url = Self::make_url(raw_url, &[])?;
        let expects_html = url.path().to_ascii_lowercase().ends_with(".html")
            || url.path().to_ascii_lowercase().ends_with(".htm");
        let resp = self.send_with_reauth(|c| c.head(url.clone())).await?;
        let mut size = None;
        let mut mtime = None;

        let head_is_html = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/html"));

        if resp.status().is_success() && (!head_is_html || expects_html) {
            size = resp
                .headers()
                .get(CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok());
            mtime = parse_last_modified(resp.headers().get(LAST_MODIFIED));
        }

        if size.is_none() {
            // Fallback: Range: bytes=0-0 to discover total length from Content-Range.
            let range_resp = self
                .send_with_reauth(|c| c.get(url.clone()).header(RANGE, "bytes=0-0"))
                .await?;
            let range_is_html = range_resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/html"));

            if range_resp.status().is_success() && (!range_is_html || expects_html) {
                if range_resp.status() == reqwest::StatusCode::PARTIAL_CONTENT {
                    if let Some(cr) = range_resp
                        .headers()
                        .get(CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        && let Some((_, total_str)) = cr.rsplit_once('/')
                        && let Ok(total) = total_str.trim().parse::<u64>()
                    {
                        size = Some(total);
                    }
                } else if range_resp.status() == reqwest::StatusCode::OK {
                    size = range_resp
                        .headers()
                        .get(CONTENT_LENGTH)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok());
                }
                if mtime.is_none() {
                    mtime = parse_last_modified(range_resp.headers().get(LAST_MODIFIED));
                }
            }
        }

        Ok(RemoteFileHead { size, mtime })
    }

    /// Stream a remote Blackboard file to a temporary path on disk and return exact bytes written.
    pub async fn download_to_path(&self, raw_url: &str, dest: &Path) -> anyhow::Result<u64> {
        let url = Self::make_url(raw_url, &[])?;
        let resp = self.send_with_reauth(|c| c.get(url.clone())).await?;
        let status = resp.status();
        anyhow::ensure!(
            status.is_success(),
            "download {} failed with HTTP {}",
            url.path(),
            status
        );

        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut file = tokio::fs::File::create(dest).await?;
        let mut stream = resp.bytes_stream();
        let mut total = 0u64;
        while let Some(chunk) = stream.next().await {
            let bytes = chunk?;
            file.write_all(&bytes).await?;
            total += bytes.len() as u64;
        }
        file.flush().await?;
        Ok(total)
    }
}

fn is_login_redirect(resp: &reqwest::Response) -> bool {
    resp.status() == reqwest::StatusCode::UNAUTHORIZED
        || resp.url().path().contains("/webapps/login")
        || resp.url().host_str() == Some("iaaa.pku.edu.cn")
}

fn looks_like_login_html(html: &str) -> bool {
    html.contains("loginForm") && html.contains("webapps/login")
        || (html.contains("统一身份认证") && html.contains("iaaa.pku.edu.cn"))
}

fn parse_last_modified(val: Option<&reqwest::header::HeaderValue>) -> Option<i64> {
    let s = val?.to_str().ok()?;
    DateTime::parse_from_rfc2822(s)
        .ok()
        .map(|dt| dt.timestamp())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileDto {
    file_name: Option<String>,
    mime_type: Option<String>,
    permanent_url: Option<String>,
    size: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GradingColumnDto {
    id: Option<String>,
    due_date: Option<DateTime<Utc>>,
    possible: Option<f64>,
    multiple_attempts: Option<i32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ContentDetailPayloadDto {
    is_folder: Option<bool>,
    file: Option<FileDto>,
    grading_column: Option<GradingColumnDto>,
    url: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BodyDto {
    raw_text: Option<String>,
    display_text: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ContentDto {
    id: String,
    course_id: Option<String>,
    parent_id: Option<String>,
    title: Option<String>,
    content_handler: Option<String>,
    description: Option<String>,
    body: Option<BodyDto>,
    position: Option<i32>,
    is_available: Option<bool>,
    modified_date: Option<DateTime<Utc>>,
    content_detail: Option<HashMap<String, ContentDetailPayloadDto>>,
}

fn content_from_dto(dto: ContentDto, course_id: &str) -> CourseContent {
    let handler = dto.content_handler.unwrap_or_else(|| "unknown".to_string());
    let payload = dto
        .content_detail
        .as_ref()
        .and_then(|m| m.get(&handler).or_else(|| m.values().next()));

    let kind = classify_content(&handler, payload.and_then(|p| p.is_folder));
    let file = payload.and_then(|p| p.file.as_ref()).and_then(|f| {
        let perm = f.permanent_url.as_deref()?;
        let url = Url::parse(BASE_URL).ok()?.join(perm).ok()?.to_string();
        let name = f
            .file_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "file".to_string());
        Some(ContentFile {
            name,
            mime_type: f.mime_type.clone(),
            url,
            size: f.size,
        })
    });

    let external_url = payload
        .and_then(|p| p.url.as_deref())
        .and_then(|u| Url::parse(BASE_URL).ok()?.join(u).ok())
        .map(|u| u.to_string());

    let grading = payload.and_then(|p| p.grading_column.as_ref());
    let body_html = dto
        .body
        .and_then(|b| b.display_text.or(b.raw_text))
        .unwrap_or_default();

    CourseContent {
        id: dto.id,
        course_id: dto.course_id.unwrap_or_else(|| course_id.to_string()),
        parent_id: dto.parent_id,
        title: dto.title.unwrap_or_else(|| "Untitled".to_string()),
        handler,
        kind,
        description: dto.description.unwrap_or_default(),
        body_html,
        position: dto.position.unwrap_or(0),
        due_date: grading.and_then(|g| g.due_date),
        possible_points: grading.and_then(|g| g.possible),
        grade_column_id: grading.and_then(|g| g.id.clone()),
        attempt_limit: grading.and_then(|g| g.multiple_attempts),
        file,
        attachments: Vec::new(),
        external_url,
        is_available: dto.is_available.unwrap_or(true),
        modified: dto.modified_date,
    }
}

fn classify_content(handler: &str, is_folder: Option<bool>) -> ContentKind {
    if is_folder == Some(true) {
        return ContentKind::Folder;
    }
    let lower = handler.to_ascii_lowercase();
    if lower.contains("folder") {
        ContentKind::Folder
    } else if lower.contains("lesson") || lower.contains("learningmodule") {
        ContentKind::Lesson
    } else if lower.contains("assignment") {
        ContentKind::Assignment
    } else if lower.contains("test") || lower.contains("assessment") {
        ContentKind::Test
    } else if lower.contains("externallink") || lower.ends_with("link") {
        ContentKind::Link
    } else if lower.contains("document") || lower.contains("page") {
        ContentKind::Document
    } else if lower.contains("file") {
        ContentKind::File
    } else if lower.contains("discussion") || lower.contains("forum") {
        ContentKind::Discussion
    } else {
        ContentKind::Other
    }
}

/// Parse `listContent.jsp` HTML to map `content_id` -> all `bbcswebdav` attachments.
pub fn parse_folder_attachments_html(html: &str) -> HashMap<String, Vec<ContentFile>> {
    static PID_RE: OnceLock<Regex> = OnceLock::new();
    let pid_re = PID_RE.get_or_init(|| Regex::new(r"pid-(\d+)-").unwrap());
    let base = Url::parse(BASE_URL).unwrap();

    let doc = Html::parse_document(html);
    let a_sel = Selector::parse("a[href]").unwrap();

    let mut result: HashMap<String, Vec<ContentFile>> = HashMap::new();
    let mut seen: HashSet<String> = HashSet::new();

    for a in doc.select(&a_sel) {
        let Some(href_raw) = a.value().attr("href") else {
            continue;
        };
        if !href_raw.contains("bbcswebdav") {
            continue;
        }
        let href = html_escape::decode_html_entities(href_raw);
        let Some(caps) = pid_re.captures(&href) else {
            continue;
        };
        let Ok(url) = base.join(&href) else {
            continue;
        };
        let content_id = format!("_{}_1", &caps[1]);
        let dedup_key = format!("{content_id}|{}", url.as_str());
        if !seen.insert(dedup_key) {
            continue;
        }

        let mut name: String = a.text().collect::<String>();
        name = name
            .trim_matches(|c: char| c.is_whitespace() || c == '\u{a0}')
            .to_string();
        if name.is_empty() {
            name = url
                .path_segments()
                .and_then(|mut s| s.next_back())
                .map(|seg| {
                    percent_encoding::percent_decode_str(seg)
                        .decode_utf8_lossy()
                        .into_owned()
                })
                .unwrap_or_else(|| "attachment".to_string());
        }

        result.entry(content_id).or_default().push(ContentFile {
            name,
            mime_type: None,
            url: url.to_string(),
            size: None,
        });
    }

    for files in result.values_mut() {
        files.sort_by(|a, b| a.name.cmp(&b.name));
    }
    result
}

fn parse_bbcswebdav_links(html: &str) -> Vec<ContentFile> {
    let base = Url::parse(BASE_URL).unwrap();
    let doc = Html::parse_document(html);
    let a_sel = Selector::parse("a[href]").unwrap();
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for a in doc.select(&a_sel) {
        let Some(href_raw) = a.value().attr("href") else {
            continue;
        };
        if !href_raw.contains("bbcswebdav") {
            continue;
        }
        let href = html_escape::decode_html_entities(href_raw);
        let Ok(url) = base.join(&href) else {
            continue;
        };
        if !seen.insert(url.to_string()) {
            continue;
        }
        let mut name: String = a.text().collect();
        name = name
            .trim_matches(|c: char| c.is_whitespace() || c == '\u{a0}')
            .to_string();
        if name.is_empty() {
            name = url
                .path_segments()
                .and_then(|mut s| s.next_back())
                .map(|seg| {
                    percent_encoding::percent_decode_str(seg)
                        .decode_utf8_lossy()
                        .into_owned()
                })
                .unwrap_or_else(|| "attachment".to_string());
        }
        out.push(ContentFile {
            name,
            mime_type: None,
            url: url.to_string(),
            size: None,
        });
    }
    out
}

pub fn parse_attempt_view_html(html: &str) -> (Option<String>, Vec<AssignmentSubmittedFile>) {
    let base = Url::parse(BASE_URL).unwrap();
    let doc = Html::parse_document(html);

    let label = Selector::parse("h3#currentAttempt_label")
        .ok()
        .and_then(|sel| doc.select(&sel).next())
        .map(|el| {
            el.text()
                .collect::<String>()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|s| !s.is_empty());

    let a_sel = Selector::parse("a[href]").unwrap();
    let mut seen = HashSet::new();
    let mut files = Vec::new();
    for a in doc.select(&a_sel) {
        let Some(href_raw) = a.value().attr("href") else {
            continue;
        };
        if !href_raw.contains("/webapps/assignment/download") {
            continue;
        }
        let href = html_escape::decode_html_entities(href_raw);
        let Ok(url) = base.join(&href) else {
            continue;
        };
        if !seen.insert(url.to_string()) {
            continue;
        }
        let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
        let link_text: String = a.text().collect::<String>().trim().to_string();
        let name = query
            .get("fileName")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| (!link_text.is_empty()).then_some(link_text))
            .unwrap_or_else(|| "submission".to_string());
        let id = query
            .get("file_id")
            .cloned()
            .unwrap_or_else(|| url.to_string());
        files.push(AssignmentSubmittedFile {
            id,
            name,
            url: url.to_string(),
        });
    }

    (label, files)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_folder_attachments_from_list_content() {
        let html = r#"
        <ul>
          <li>
            <a href="/bbcswebdav/pid-12345-dt-content-rid-999_1/courses/c1/lec01.pdf">&nbsp;lec01.pdf</a>
            <a href="/bbcswebdav/pid-12345-dt-content-rid-1000_1/courses/c1/code.zip">code.zip</a>
          </li>
        </ul>"#;
        let map = parse_folder_attachments_html(html);
        let files = map.get("_12345_1").expect("matched pid-12345");
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].name, "code.zip");
        assert_eq!(files[1].name, "lec01.pdf");
    }

    #[test]
    fn parses_submitted_files_from_attempt_html() {
        let html = r#"
        <h3 id="currentAttempt_label">第 1 次尝试</h3>
        <a href="/webapps/assignment/download?course_id=_1_1&amp;attempt_id=_2_1&amp;file_id=_3_1&amp;fileName=hw1.pdf">hw1.pdf</a>
        "#;
        let (label, files) = parse_attempt_view_html(html);
        assert_eq!(label.as_deref(), Some("第 1 次尝试"));
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].name, "hw1.pdf");
        assert_eq!(files[0].id, "_3_1");
    }
}
