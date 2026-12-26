//! Blackboard course menu → published lessons → PKU player SSO → HLS VOD.
use super::{BASE_URL, BlackboardClient};
use crate::models::{deduplicate_name, sanitize_filename};
use anyhow::{Context, ensure};
use reqwest::{
    Client, Response,
    header::{CONTENT_TYPE, ORIGIN, REFERER},
};
use scraper::{Html, Selector};
use serde_json::Value;
use std::{collections::HashMap, path::Path, time::Duration};
use tokio::io::AsyncWriteExt as _;
use url::Url;

fn menu_link(html: &str) -> Option<String> {
    let doc = Html::parse_document(html);
    let links = Selector::parse("a[href]").unwrap();
    doc.select(&links).find_map(|link| {
        let text = link.text().collect::<String>();
        let href = link.attr("href")?;
        (href.contains("videoList.action")
            || ["课堂实录", "课程回放", "课堂录像", "录播", "视频回放"]
                .iter()
                .any(|t| text.contains(t)))
        .then(|| href.to_owned())
    })
}

fn course_url(base: &Url, href: &str) -> anyhow::Result<Url> {
    let url = base.join(href)?;
    ensure!(
        url.origin() == Url::parse(BASE_URL)?.origin(),
        "unexpected Blackboard link"
    );
    Ok(url)
}

struct Recording {
    name: String,
    play: Url,
}

fn parse_list(base: &Url, html: &str) -> anyhow::Result<Vec<Recording>> {
    let doc = Html::parse_document(html);
    let rows = Selector::parse("tr").unwrap();
    let title = Selector::parse("th").unwrap();
    let watch = Selector::parse("a[href*='playVideo.action']").unwrap();
    let mut entries = Vec::new();
    let mut used = HashMap::new();
    for row in doc.select(&rows) {
        let Some(href) = row.select(&watch).next().and_then(|a| a.attr("href")) else {
            continue;
        };
        let name = row
            .select(&title)
            .next()
            .map(|cell| cell.text().collect::<String>().trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("{:03}", entries.len() + 1));
        let name = deduplicate_name(sanitize_filename(&name), false, &mut used);
        entries.push(Recording {
            name,
            play: course_url(base, href)?,
        });
    }
    Ok(entries)
}

impl BlackboardClient {
    async fn recordings(&self, course: &str) -> anyhow::Result<Vec<Recording>> {
        let menu = self
            .get_html(
                "/webapps/blackboard/execute/courseMain",
                &[("course_id", course)],
            )
            .await?;
        let Some(href) = menu_link(&menu) else {
            return Ok(vec![]);
        };
        let url = course_url(&Url::parse(BASE_URL)?, &href)?;
        let res = self
            .send_with_reauth(|c| c.get(url.clone()))
            .await
            .map_err(|_| anyhow::anyhow!("could not load recording list"))?;
        ensure!(res.status().is_success(), "recordings list unavailable");
        let base = res.url().clone();
        let html = res.text().await.map_err(|e| e.without_url())?;
        parse_list(&base, &html)
    }

    // The play links are short-lived and contain SSO tokens. Only names leave the client.
    pub async fn recording_names(&self, course: &str) -> anyhow::Result<Vec<String>> {
        Ok(self
            .recordings(course)
            .await?
            .into_iter()
            .map(|r| r.name)
            .collect())
    }

    pub async fn download_segment(&self, file: &MediaFile, path: &Path) -> anyhow::Result<u64> {
        let _permit = self.sem.acquire().await?;
        file.download(path).await
    }

    pub async fn playback(&self, course: &str, name: &str) -> anyhow::Result<Playlist> {
        let lesson = self
            .recordings(course)
            .await?
            .into_iter()
            .find(|r| r.name == name)
            .context("recording no longer published")?;
        let html = self
            .get_html(lesson.play.as_str(), &[])
            .await
            .map_err(|_| anyhow::anyhow!("could not load recording player"))?;
        let frame = player_frame(&html).context("PKU playback frame unavailable")?;
        let _permit = self.sem.acquire().await?;
        // Each playback has its own session. Don't copy Blackboard cookies or persist media cookies.
        let client = Client::builder()
            .cookie_store(true)
            .user_agent(crate::auth::USER_AGENT)
            .timeout(Duration::from_secs(40))
            .redirect(reqwest::redirect::Policy::custom(|r| {
                if r.previous().len() < 8
                    && allowed(r.url(), &["yjapise.pku.edu.cn", PLAYER, RESOURCE])
                {
                    r.follow()
                } else {
                    r.stop()
                }
            }))
            .build()?;
        let player = checked(client.get(frame)).await?;
        let api = info_url(player.url())?;
        let response = checked(
            client
                .get(api)
                .header(ORIGIN, ORIGIN_URL)
                .header(REFERER, ORIGIN_URL),
        )
        .await?;
        let info: Value = response.json().await.map_err(|e| e.without_url())?;
        let media = preview(&info)?;
        let response = fetch(&client, &media).await?;
        let base = response.url().clone();
        let text = response.text().await.map_err(|e| e.without_url())?;
        localize(&base, &text)?.prepare(client).await
    }
}

const PLAYER: &str = "onlineroomse.pku.edu.cn";
const RESOURCE: &str = "resourcese.pku.edu.cn";
const ORIGIN_URL: &str = "https://onlineroomse.pku.edu.cn/";

fn allowed(url: &Url, hosts: &[&str]) -> bool {
    url.scheme() == "https"
        && url.port().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && url.host_str().is_some_and(|h| hosts.contains(&h))
}

fn player_frame(html: &str) -> Option<Url> {
    let doc = Html::parse_document(html);
    doc.select(&Selector::parse("iframe[src]").unwrap())
        .filter_map(|e| Url::parse(e.attr("src")?).ok())
        .find(|u| allowed(u, &["yjapise.pku.edu.cn", PLAYER]))
}

fn info_url(player: &Url) -> anyhow::Result<Url> {
    ensure!(
        allowed(player, &[PLAYER]) && player.path() == "/player",
        "unexpected player redirect"
    );
    let mut api =
        player.join("/courseapi/v2/schedule/get-sub-info-by-auth-data?all=1&with_sub_data=1")?;
    for name in ["course_id", "sub_id", "app_id", "auth_data"] {
        let (_, v) = player
            .query_pairs()
            .find(|(k, _)| k == name)
            .context("incomplete playback authorization")?;
        api.query_pairs_mut().append_pair(name, &v);
    }
    Ok(api)
}

fn preview(info: &Value) -> anyhow::Result<Url> {
    ensure!(info["code"] == 0, "playback not authorized");
    let data: Value = serde_json::from_str(
        info["list"][0]["sub_content"]
            .as_str()
            .context("missing playback metadata")?,
    )?;
    let contents = &data["save_playback"]["contents"];
    let path = contents
        .as_str()
        .or_else(|| {
            contents
                .as_array()?
                .iter()
                .filter_map(|v| v["preview"].as_str())
                .find(|s| s.split('?').next().is_some_and(|p| p.ends_with(".m3u8")))
        })
        .context("no HLS source for this recording")?;
    let media = Url::parse(path)?;
    ensure!(
        allowed(&media, &[RESOURCE]) && media.path().ends_with(".m3u8"),
        "unsupported recording source"
    );
    Ok(media)
}

async fn checked(req: reqwest::RequestBuilder) -> anyhow::Result<Response> {
    let r = req.send().await.map_err(|e| e.without_url())?;
    ensure!(
        r.status().is_success(),
        "PKU playback returned HTTP {}",
        r.status()
    );
    Ok(r)
}

async fn fetch(client: &Client, url: &Url) -> anyhow::Result<Response> {
    ensure!(allowed(url, &[RESOURCE]), "unexpected media host");
    let r = checked(
        client
            .get(url.clone())
            .header(REFERER, ORIGIN_URL)
            .header(ORIGIN, ORIGIN_URL),
    )
    .await?;
    ensure!(
        allowed(r.url(), &[RESOURCE]),
        "unexpected playback response"
    );
    Ok(r)
}

pub struct Playlist {
    pub text: String,
    pub files: Vec<(String, MediaFile)>,
    pub keys: Vec<(String, Vec<u8>)>,
}

#[derive(Clone)]
pub struct MediaFile {
    client: Client,
    url: Url,
}

impl std::fmt::Debug for MediaFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MediaFile").finish_non_exhaustive()
    }
}

impl MediaFile {
    // Use a digest rather than persisting any signed URL in SQLite.
    pub fn cache_id(&self) -> String {
        format!("hls:{}", crate::cache::sha256_hex(self.url.as_str()))
    }

    async fn download(&self, path: &Path) -> anyhow::Result<u64> {
        let mut response = fetch(&self.client, &self.url).await?;
        ensure!(
            !response
                .headers()
                .get(CONTENT_TYPE)
                .is_some_and(|v| v.as_bytes().starts_with(b"text/html")),
            "unexpected segment content type"
        );
        let mut file = tokio::fs::File::create(path).await?;
        let mut size = 0;
        while let Some(chunk) = response.chunk().await.map_err(|e| e.without_url())? {
            file.write_all(&chunk).await?;
            size += chunk.len() as u64;
        }
        ensure!(size > 0, "empty HLS segment");
        file.flush().await?;
        Ok(size)
    }
}

struct Manifest {
    text: String,
    files: Vec<(String, Url)>,
    keys: Vec<(String, Url)>,
}

impl Manifest {
    async fn prepare(self, client: Client) -> anyhow::Result<Playlist> {
        // Resolve key URIs before publishing the playlist: fail once on expired
        // authorization, rather than making a player retry every segment.
        let mut keys = Vec::new();
        for (name, url) in self.keys {
            let key = fetch(&client, &url)
                .await?
                .bytes()
                .await
                .map_err(|e| e.without_url())?;
            ensure!(key.len() == 16, "invalid HLS key response");
            keys.push((name, key.to_vec()));
        }
        let files = self
            .files
            .into_iter()
            .map(|(name, url)| {
                (
                    name,
                    MediaFile {
                        client: client.clone(),
                        url,
                    },
                )
            })
            .collect();
        Ok(Playlist {
            text: self.text,
            files,
            keys,
        })
    }
}

// Accept only a VOD media playlist. Reconstruct URI-bearing lines from local
// names so no remote URL (including a signed URL) reaches the player.
fn localize(base: &Url, text: &str) -> anyhow::Result<Manifest> {
    let mut out = String::new();
    let mut files = Vec::new();
    let mut keys: Vec<(String, Url)> = Vec::new();
    let mut segments = 0;
    let mut ended = false;
    let mut register = |uri: &str, ext: &str| -> anyhow::Result<String> {
        let url = base.join(uri)?;
        ensure!(allowed(&url, &[RESOURCE]), "untrusted HLS resource");
        // FFmpeg limits all local HLS resources to media extensions, including key URIs.
        if ext == "key" {
            if let Some((name, _)) = keys.iter().find(|(_, u)| *u == url) {
                return Ok(String::clone(name));
            }
            let name = format!("{:05}.key.ts", keys.len());
            keys.push((name.clone(), url));
            return Ok(name);
        }
        let name = format!("{:05}.{ext}", files.len());
        files.push((name.clone(), url));
        Ok(name)
    };
    let mut lines = text.trim_start_matches('\u{feff}').lines().map(str::trim);
    ensure!(lines.next() == Some("#EXTM3U"), "invalid HLS playlist");
    out.push_str("#EXTM3U\n");
    for line in lines.filter(|l| !l.is_empty()) {
        if !line.starts_with('#') {
            ensure!(!ended, "unexpected trailing HLS segment");
            let path = base.join(line)?;
            let ext = match path.path().rsplit('.').next() {
                Some("ts") => "ts",
                Some("m4s") => "m4s",
                _ => anyhow::bail!("unsupported HLS segment type"),
            };
            out.push_str(&register(line, ext)?);
            segments += 1;
        } else if line.starts_with("#EXT-X-KEY:") || line.starts_with("#EXT-X-MAP:") {
            if line == "#EXT-X-KEY:METHOD=NONE" {
                out.push_str(line);
            } else {
                let key = line.starts_with("#EXT-X-KEY:");
                let (prefix, tail) = line.split_once("URI=\"").context("missing HLS URI")?;
                let (uri, suffix) = tail.split_once('"').context("invalid HLS URI")?;
                ensure!(
                    !suffix.contains("URI=") && !suffix.contains("://") && !prefix.contains("://"),
                    "invalid HLS attributes"
                );
                ensure!(
                    !key || line
                        .trim_start_matches("#EXT-X-KEY:")
                        .split(',')
                        .any(|a| a == "METHOD=AES-128"),
                    "unsupported HLS key format"
                );
                let local = register(uri, if key { "key" } else { "mp4" })?;
                out.push_str(&format!("{prefix}URI=\"{local}\"{suffix}"));
            }
        } else if let Some(info) = line.strip_prefix("#EXTINF:") {
            let (duration, _) = info.split_once(',').context("invalid HLS duration")?;
            ensure!(
                duration
                    .parse::<f64>()
                    .is_ok_and(|d| d.is_finite() && d > 0.),
                "invalid HLS duration"
            );
            out.push_str(&format!("#EXTINF:{duration},"));
        } else if line == "#EXT-X-ENDLIST" {
            ended = true;
            out.push_str(line);
        } else if matches!(
            line.split(':').next(),
            Some(
                "#EXT-X-TARGETDURATION"
                    | "#EXT-X-ALLOW-CACHE"
                    | "#EXT-X-MEDIA-SEQUENCE"
                    | "#EXT-X-VERSION"
                    | "#EXT-X-PLAYLIST-TYPE"
                    | "#EXT-X-DISCONTINUITY"
                    | "#EXT-X-INDEPENDENT-SEGMENTS"
            )
        ) {
            ensure!(!line.contains("://"), "invalid HLS tag");
            out.push_str(line);
        } else {
            ensure!(
                !line.starts_with("#EXT-X-STREAM-INF") && !line.starts_with("#EXT-X-BYTERANGE"),
                "unsupported HLS playlist"
            );
            continue;
        }
        out.push('\n');
    }
    ensure!(ended && segments > 0, "expected a completed HLS recording");
    Ok(Manifest {
        text: out,
        files,
        keys,
    })
}

#[cfg(test)]
pub(crate) async fn mock_playlist() -> anyhow::Result<Playlist> {
    let base = Url::parse("https://resourcese.pku.edu.cn/test/index.m3u8")?;
    localize(
        &base,
        "#EXTM3U\n#EXTINF:5,\n1.ts?token=private\n#EXTINF:4,\n2.ts\n#EXT-X-ENDLIST",
    )?
    .prepare(Client::new())
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn discovers_published_lessons_and_deduplicates_titles() {
        let base = Url::parse("https://course.pku.edu.cn/tool/videoList.action").unwrap();
        assert_eq!(
            menu_link(r#"<a href="/tool"><span>课堂实录</span></a>"#).as_deref(),
            Some("/tool")
        );
        assert!(menu_link("<a href='/other'>课件</a>").is_none());
        assert!(parse_list(&base, "<table></table>").unwrap().is_empty());
        let rows = parse_list(
            &base,
            r#"<table>
           <tr><th>2026/12/15</th><td><a href="playVideo.action?token=t1">观看</a></td></tr>
           <tr><th>2026/12/15</th><td><a href="playVideo.action?token=t2">观看</a></td></tr>
           <tr><th>未发布</th></tr></table>"#,
        )
        .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].name, "2026_12_15");
        assert_eq!(rows[1].name, "2026_12_15 (2)");
        assert_eq!(rows[1].play.path(), "/tool/playVideo.action");
        assert!(course_url(&base, "//other.example/playVideo.action").is_err());
    }

    #[test]
    fn validates_player_and_chooses_hls() {
        let frame=player_frame(r#"<iframe src="https://example.org"></iframe><iframe src="https://onlineroomse.pku.edu.cn/player?auth_data=a%2Bb&amp;sub_id=1&amp;course_id=2&amp;app_id=3&amp;other=test"></iframe>"#).unwrap();
        let api = info_url(&frame).unwrap();
        assert!(
            api.query_pairs()
                .any(|(k, v)| k == "auth_data" && v == "a+b")
        );
        assert!(!api.as_str().contains("other"));
        let url = "https://resourcese.pku.edu.cn/playlist.m3u8?token=x";
        for contents in [json!(url), json!([{"preview":"video.mp4"},{"preview":url}])] {
            let data = json!({"save_playback":{"contents":contents}}).to_string();
            let obj = json!({"code":0,"list":[{"sub_content":data}]});
            assert_eq!(preview(&obj).unwrap().as_str(), url);
        }
        assert!(preview(&json!({"code":403})).is_err());
    }

    #[test]
    fn localizes_vod_and_preserves_sequence_and_key_changes() {
        let base = Url::parse("https://resourcese.pku.edu.cn/video/index.m3u8").unwrap();
        let m = localize(
            &base,
            r#"#EXTM3U
#EXT-X-MEDIA-SEQUENCE:90
#EXT-X-KEY:METHOD=AES-128,URI="../key?token=private",IV=0x01020304
#EXTINF:5.1,private
a.ts?token=private
#EXT-X-DISCONTINUITY
#EXT-X-KEY:METHOD=NONE
#EXT-X-MAP:URI="init.mp4"
#EXTINF:4,
https://resourcese.pku.edu.cn/b.m4s
#EXT-X-ENDLIST"#,
        )
        .unwrap();
        assert!(!m.text.contains("private") && !m.text.contains("://"));
        assert!(m.text.contains("#EXT-X-MEDIA-SEQUENCE:90"));
        assert!(m.text.contains("IV=0x01020304"));
        assert!(m.text.contains("#EXT-X-KEY:METHOD=NONE"));
        assert_eq!(m.keys.len(), 1);
        assert_eq!(m.keys[0].1.path(), "/key");
        assert_eq!(m.files.len(), 3);
        assert_eq!(m.files[0].1.path(), "/video/a.ts");
        for (name, _) in m.files.iter().chain(&m.keys) {
            assert!(m.text.contains(name));
        }
    }

    #[test]
    fn rejects_live_unknown_or_external_resources() {
        let base = Url::parse("https://resourcese.pku.edu.cn/playlist.m3u8").unwrap();
        for s in [
            "https://example.com/a.ts",
            "file:///etc/a.ts",
            "//localhost/b.ts",
            "nested.m3u8",
            "#EXT-X-KEY:METHOD=AES-128,URI=\"http://localhost/foo\"\na.ts",
            "#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"k\"\na.ts",
            "#EXT-X-BYTERANGE:22\na.ts",
        ] {
            assert!(localize(&base, &format!("#EXTM3U\n#EXTINF:3,\n{s}\n#EXT-X-ENDLIST")).is_err());
        }
        assert!(localize(&base, "#EXTM3U\n#EXTINF:3,\na.ts").is_err());
    }
}
