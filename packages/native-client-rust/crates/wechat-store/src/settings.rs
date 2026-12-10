//! Registry settings are separate from the official operating profile.
use super::*;
/// Hub policy; this is never written into an official WeChat profile.
#[derive(Clone, Debug, Serialize, Deserialize, ts_rs::TS, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AccountSettings {
    /// Largest advertised size in bytes that the daemon downloads automatically for this account,
    /// from 0 to 536870912. Thumbnails and voice notes are always downloaded, and 0 limits
    /// automatic downloads to those; the default is 52428800.
    #[ts(type = "number")]
    pub auto_download_max_bytes: u64,
}
impl Default for AccountSettings {
    fn default() -> Self {
        Self {
            auto_download_max_bytes: 50 * 1024 * 1024,
        }
    }
}
/// Where one account sends conversations, and which peers may use them.
///
/// All of it lives on this account's own registry row, so two accounts on one
/// hub never share an endpoint, a key or an allowlist. The key itself is never
/// handed back out: readers get [`CowagentSettings::api_key_present`], and the
/// sealed bytes stay available to the daemon through
/// [`Store::cowagent_api_key_sealed`].
#[derive(Clone, Debug, Default, Serialize, Deserialize, ts_rs::TS, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CowagentSettings {
    /// Whether inbound messages may use the endpoint. Off by default, so an
    /// account that is only half configured never answers anybody.
    pub enabled: bool,
    /// Base URL of the CowAgent service, for example `http://127.0.0.1:9876`.
    /// A trailing `/v1` or `/v1/chat/completions` is accepted and stripped.
    pub endpoint: String,
    /// Whether a key is stored. The key itself is never read back out.
    pub api_key_present: bool,
    /// Peers allowed to talk to it: a contact username for a direct chat, or a
    /// `@chatroom` id for a group.
    pub allowlist: Vec<String>,
}
impl CowagentSettings {
    /// Nothing reaches the endpoint unless all four parts are present.
    pub fn is_usable(&self) -> bool {
        self.enabled
            && !self.endpoint.trim().is_empty()
            && self.api_key_present
            && !self.allowlist.is_empty()
    }
}
/// The allowlist as stored: one peer id per line, order kept, duplicates gone.
///
/// Peer ids never contain a newline, so a line feed is the one separator that
/// cannot be mistaken for part of an id.
fn parse_allowlist(text: &str) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    text.lines()
        .map(str::trim)
        .filter(|id| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control))
        .filter(|id| seen.insert(id.to_string()))
        .map(str::to_owned)
        .collect()
}
fn render_allowlist(ids: &[String]) -> String {
    ids.iter()
        .map(|id| id.trim())
        .filter(|id| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control))
        .collect::<Vec<_>>()
        .join("\n")
}
/// Reduce whatever the operator typed to the base URL the worker appends to.
///
/// People paste the full chat address from a curl example, or the `/v1` prefix
/// from a base-URL setting. Both are accepted and trimmed back to the base, so
/// only one shape ever reaches the database. Anything that is not http(s), or
/// that carries credentials or whitespace, is refused while the page is open.
pub fn normalize_cowagent_endpoint(value: &str) -> Result<String> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(String::new());
    }
    if value.len() > 512 || value.chars().any(char::is_control) || value.contains(' ') {
        bail!("invalid_cowagent_endpoint");
    }
    let scheme = if let Some(rest) = value.strip_prefix("https://") {
        ("https://", rest)
    } else if let Some(rest) = value.strip_prefix("http://") {
        ("http://", rest)
    } else {
        bail!("invalid_cowagent_endpoint");
    };
    let (authority, mut path) = match scheme.1.find('/') {
        Some(at) => (&scheme.1[..at], &scheme.1[at..]),
        None => (scheme.1, ""),
    };
    if authority.is_empty() || authority.contains('@') {
        bail!("invalid_cowagent_endpoint");
    }
    // Strip the suffixes an OpenAI-compatible address is often written with,
    // repeatedly: `/v1/chat/completions`, then `/chat/completions`, then `/v1`.
    for suffix in ["/v1/chat/completions", "/chat/completions", "/v1"] {
        if let Some(head) = path.strip_suffix(suffix) {
            path = head;
            break;
        }
    }
    let path = path.trim_end_matches('/');
    if !path.is_empty() && !path.starts_with('/') {
        bail!("invalid_cowagent_endpoint");
    }
    Ok(format!("{}{authority}{path}", scheme.0))
}
impl Store {
    pub fn account_settings(&self, account: &str) -> Result<AccountSettings> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        Self::require_registered(&db, account)?;
        use rusqlite::OptionalExtension;
        let limit = db
            .query_row(
                "SELECT auto_download_max_bytes FROM account_settings WHERE account_id=?1",
                [account],
                |r| r.get::<_, u64>(0),
            )
            .optional()?;
        Ok(AccountSettings {
            auto_download_max_bytes: limit
                .unwrap_or_else(|| AccountSettings::default().auto_download_max_bytes),
        })
    }
    pub fn set_account_settings(&self, account: &str, settings: &AccountSettings) -> Result<()> {
        if settings.auto_download_max_bytes > wechat_media::MAX_FILE_BYTES as u64 {
            bail!("invalid_auto_download_limit");
        }
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        Self::require_registered(&db, account)?;
        db.execute("INSERT INTO account_settings(account_id,auto_download_max_bytes) VALUES(?1,?2) ON CONFLICT(account_id) DO UPDATE SET auto_download_max_bytes=excluded.auto_download_max_bytes",params![account,settings.auto_download_max_bytes])?;
        Ok(())
    }

    /// Read one account's CowAgent policy. The key is reported as present or
    /// absent only; the sealed bytes never leave the registry by this path.
    pub fn cowagent_settings(&self, account: &str) -> Result<CowagentSettings> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        Self::require_registered(&db, account)?;
        use rusqlite::OptionalExtension;
        let row = db
            .query_row(
                "SELECT cowagent_enabled,cowagent_endpoint,cowagent_allowlist,cowagent_api_key IS NOT NULL FROM account_settings WHERE account_id=?1",
                [account],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, bool>(3)?,
                    ))
                },
            )
            .optional()?;
        let (enabled, endpoint, allowlist, api_key_present) = row
            .unwrap_or_else(|| (0, String::new(), String::new(), false));
        Ok(CowagentSettings {
            enabled: enabled != 0,
            endpoint,
            api_key_present,
            allowlist: parse_allowlist(&allowlist),
        })
    }
    /// Write the policy. `api_key` is `None` to keep the stored key, and
    /// `Some("")` to clear it; a non-empty key must already be sealed by the
    /// vault, because this store has no key of its own.
    ///
    /// The endpoint is validated here rather than at send time so a typo is
    /// rejected while the operator is still on the page.
    pub fn set_cowagent_settings(
        &self,
        account: &str,
        settings: &CowagentSettings,
        api_key: Option<&[u8]>,
    ) -> Result<()> {
        let endpoint = normalize_cowagent_endpoint(&settings.endpoint)?;
        let mut db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        Self::require_registered(&db, account)?;
        let tx = db.transaction()?;
        tx.execute(
            "INSERT INTO account_settings(account_id,cowagent_enabled,cowagent_endpoint,cowagent_allowlist) VALUES(?1,?2,?3,?4) ON CONFLICT(account_id) DO UPDATE SET cowagent_enabled=excluded.cowagent_enabled,cowagent_endpoint=excluded.cowagent_endpoint,cowagent_allowlist=excluded.cowagent_allowlist",
            params![account, i64::from(settings.enabled), endpoint, render_allowlist(&settings.allowlist)],
        )?;
        match api_key {
            // A sealed key is opaque bytes; an empty slice clears it.
            Some(sealed) if sealed.is_empty() => {
                tx.execute(
                    "UPDATE account_settings SET cowagent_api_key=NULL WHERE account_id=?1",
                    [account],
                )?;
            }
            Some(sealed) => {
                tx.execute(
                    "UPDATE account_settings SET cowagent_api_key=?2 WHERE account_id=?1",
                    params![account, sealed],
                )?;
            }
            None => {}
        }
        tx.commit()?;
        Ok(())
    }
    /// The sealed key, for the daemon to open with its own vault. `None` when
    /// this account has never stored one.
    pub fn cowagent_api_key_sealed(&self, account: &str) -> Result<Option<Vec<u8>>> {
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        Self::require_registered(&db, account)?;
        use rusqlite::OptionalExtension;
        Ok(db
            .query_row(
                "SELECT cowagent_api_key FROM account_settings WHERE account_id=?1",
                [account],
                |r| r.get::<_, Option<Vec<u8>>>(0),
            )
            .optional()?
            .flatten())
    }

    pub fn resolve_account(&self, value: &str) -> Result<String> {
        if self.accounts()?.iter().any(|a| a.id == value) {
            return Ok(value.into());
        }
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        db.query_row(
            "SELECT s.account_id FROM account_settings s JOIN accounts a ON a.id=s.account_id WHERE s.alias=?1 AND a.removed_at IS NULL",
            [value],
            |r| r.get(0),
        )
        .context("account not found")
    }
    pub fn account_alias(&self, account: &str) -> Result<Option<String>> {
        self.account(account)?;
        let db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        use rusqlite::OptionalExtension;
        Ok(db
            .query_row(
                "SELECT alias FROM account_settings WHERE account_id=?1",
                [account],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten())
    }
    pub fn set_account_alias(&self, account: &str, alias: &str) -> Result<()> {
        self.account(account)?;
        if alias.is_empty()
            || alias.len() > 64
            || !alias
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            bail!("invalid account alias");
        }
        if alias != account && self.accounts()?.iter().any(|a| a.id == alias) {
            bail!("account_alias_conflict");
        }
        let mut db = self
            .db
            .lock()
            .map_err(|_| anyhow::anyhow!("registry lock poisoned"))?;
        Self::require_registered(&db, account)?;
        let tx = db.transaction()?;
        use rusqlite::OptionalExtension;
        let existing: Option<String> = tx
            .query_row(
                "SELECT s.account_id FROM account_settings s JOIN accounts a ON a.id=s.account_id WHERE s.alias=?1 AND a.removed_at IS NULL",
                [alias],
                |r| r.get(0),
            )
            .optional()?;
        if existing.is_some_and(|id| id != account) {
            bail!("account_alias_conflict");
        }
        tx.execute("INSERT INTO account_settings(account_id,alias)VALUES(?1,?2) ON CONFLICT(account_id)DO UPDATE SET alias=excluded.alias",params![account,alias])?;
        tx.commit()?;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn media_settings_are_per_account_and_survive_reopening() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        let store = Store::open(&path).unwrap();
        store.create_account("a").unwrap();
        store.create_account("b").unwrap();
        assert_eq!(
            store.account_settings("a").unwrap().auto_download_max_bytes,
            52_428_800
        );
        store.set_account_alias("a", "personal").unwrap();
        store
            .set_account_settings(
                "a",
                &AccountSettings {
                    auto_download_max_bytes: 0,
                },
            )
            .unwrap();
        assert_eq!(
            store.account_settings("b").unwrap().auto_download_max_bytes,
            52_428_800
        );
        assert_eq!(
            store.account_alias("a").unwrap().as_deref(),
            Some("personal")
        );
        assert!(store
            .set_account_settings(
                "a",
                &AccountSettings {
                    auto_download_max_bytes: 536_870_913
                }
            )
            .is_err());
        assert!(store
            .set_account_settings("absent", &AccountSettings::default())
            .is_err());
        drop(store);
        let store = Store::open(&path).unwrap();
        assert_eq!(
            store.account_settings("a").unwrap().auto_download_max_bytes,
            0
        );
        assert_eq!(
            store.account_settings("b").unwrap().auto_download_max_bytes,
            52_428_800
        );
    }
    #[test]
    fn upgrading_registry_settings_keeps_existing_accounts_and_aliases() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        let store = Store::open(&path).unwrap();
        store.create_account("a").unwrap();
        store.set_account_alias("a", "personal").unwrap();
        // Simulate a registry written before the later columns existed. Dropping
        // only the column under test would leave user_version at 5 and the
        // migration would skip repairing the other one.
        store
            .db
            .lock()
            .unwrap()
            .execute_batch(
                "ALTER TABLE account_settings DROP COLUMN cowagent_api_key;\
                 ALTER TABLE account_settings DROP COLUMN cowagent_allowlist;\
                 ALTER TABLE account_settings DROP COLUMN cowagent_endpoint;\
                 ALTER TABLE account_settings DROP COLUMN cowagent_enabled;\
                 ALTER TABLE account_settings DROP COLUMN auto_download_max_bytes;\
                 PRAGMA user_version=3;",
            )
            .unwrap();
        drop(store);
        let store = Store::open(&path).unwrap();
        assert_eq!(store.resolve_account("personal").unwrap(), "a");
        assert_eq!(
            store.account_settings("a").unwrap().auto_download_max_bytes,
            52_428_800
        );
    }
    #[test]
    fn cowagent_settings_are_per_account_and_never_expose_the_key() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(&temp.path().join("data")).unwrap();
        store.create_account("a").unwrap();
        store.create_account("b").unwrap();
        // Nothing configured yet: inert, not an error.
        let blank = store.cowagent_settings("a").unwrap();
        assert!(!blank.enabled && !blank.api_key_present && !blank.is_usable());
        store
            .set_cowagent_settings(
                "a",
                &CowagentSettings {
                    enabled: true,
                    endpoint: "http://127.0.0.1:9876/v1/chat/completions".into(),
                    api_key_present: true,
                    allowlist: vec!["wxid_alice".into(), "123@chatroom".into()],
                },
                Some(b"sealed-a"),
            )
            .unwrap();
        let a = store.cowagent_settings("a").unwrap();
        assert!(a.enabled && a.api_key_present && a.is_usable());
        // The pasted chat address is reduced to the base the worker appends to.
        assert_eq!(a.endpoint, "http://127.0.0.1:9876");
        assert_eq!(a.allowlist, vec!["wxid_alice", "123@chatroom"]);
        // The other account is untouched.
        let b = store.cowagent_settings("b").unwrap();
        assert!(!b.enabled && !b.api_key_present && b.allowlist.is_empty());
        assert_eq!(store.cowagent_api_key_sealed("a").unwrap().as_deref(), Some(&b"sealed-a"[..]));
        assert_eq!(store.cowagent_api_key_sealed("b").unwrap(), None);
        // `None` keeps the stored key, an empty slice clears it.
        store
            .set_cowagent_settings("a", &store.cowagent_settings("a").unwrap(), None)
            .unwrap();
        assert!(store.cowagent_settings("a").unwrap().api_key_present);
        store
            .set_cowagent_settings(
                "a",
                &CowagentSettings::default(),
                Some(&[]),
            )
            .unwrap();
        assert!(!store.cowagent_settings("a").unwrap().api_key_present);
        // An account with a key but no allowlist stays inert.
        store
            .set_cowagent_settings(
                "a",
                &CowagentSettings {
                    enabled: true,
                    endpoint: "http://127.0.0.1:9876".into(),
                    api_key_present: true,
                    allowlist: vec![],
                },
                Some(b"sealed-a"),
            )
            .unwrap();
        assert!(!store.cowagent_settings("a").unwrap().is_usable());
        assert!(store
            .set_cowagent_settings("absent", &CowagentSettings::default(), None)
            .is_err());
    }
    #[test]
    fn cowagent_endpoints_are_normalised_or_refused() {
        assert_eq!(
            normalize_cowagent_endpoint("  http://127.0.0.1:9876/  ").unwrap(),
            "http://127.0.0.1:9876"
        );
        assert_eq!(
            normalize_cowagent_endpoint("https://api.example.com/v1").unwrap(),
            "https://api.example.com"
        );
        assert_eq!(
            normalize_cowagent_endpoint("https://api.example.com/openai/v1/chat/completions").unwrap(),
            "https://api.example.com/openai"
        );
        assert_eq!(normalize_cowagent_endpoint("").unwrap(), "");
        for bad in [
            "127.0.0.1:9876",
            "ftp://127.0.0.1:9876",
            "http://user:pass@host/",
            "http://127.0.0.1:9876/a b",
        ] {
            assert!(
                normalize_cowagent_endpoint(bad).is_err(),
                "should refuse {bad}"
            );
        }
    }
    #[test]
    fn aliases_are_unique_and_cannot_shadow_ids() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(&temp.path().join("data")).unwrap();
        store.create_account("a").unwrap();
        store.create_account("b").unwrap();
        store.set_account_alias("a", "personal").unwrap();
        assert_eq!(store.resolve_account("personal").unwrap(), "a");
        assert!(store.set_account_alias("b", "personal").is_err());
        assert!(store.set_account_alias("a", "b").is_err());
        store.set_account_alias("a", "a").unwrap();
        assert!(store.resolve_account("personal").is_err());
    }
}
