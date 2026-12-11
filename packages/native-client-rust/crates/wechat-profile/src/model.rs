use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Local IDs are scoped to a database *and* a table. Decimal strings avoid a
/// lossy JSON floating-point conversion and are not native server checkpoints.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SourceMessageId {
    pub database: String,
    pub table: String,
    pub local_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "storageType", content = "value", rename_all = "camelCase")]
pub enum SqlValue {
    Null,
    Integer(String),
    // Strings preserve non-finite SQLite doubles, which JSON numbers cannot
    // represent, as well as finite round-trip values and negative zero.
    Real(String),
    Text(String),
    TextBytes(String),
    Blob(String),
}
pub type RawFields = BTreeMap<String, SqlValue>;
/// Avatar rosters shared between `OwnedReaderCache` and every `ProfileReader` it
/// hands out. Outer key is the snapshot generation, inner key the room set, so a
/// rebuilt snapshot can never be answered from older bytes.
/// Avatar rosters cached per room, per snapshot generation.
///
/// Per room rather than per room set: a page asks for the rooms its rows name,
/// so consecutive pages share most rooms and a page-shaped key would miss every
/// time. The generation is the outer key so a rebuilt snapshot cannot be answered
/// from older bytes.
pub type SharedRosters = std::sync::Arc<
    std::sync::Mutex<BTreeMap<String, BTreeMap<String, Vec<GroupMember>>>>,
>;

/// Contact labels (`username` -> display label), cached per generation.
///
/// `thread_summaries` calls `labels()` once per catalog page and the scan covers
/// every contact, so it must outlive one request; `OwnedReaderCache` builds a new
/// `ProfileReader` for each. The generation key means a rebuilt snapshot rereads.
pub type SharedLabels = std::sync::Arc<std::sync::Mutex<Option<(String, BTreeMap<String, String>)>>>;

/// `Name2Id` per shard (database -> id -> username), cached per generation.
/// `messages_by_ids` walks one group per shard and would otherwise rescan the
/// same table for every group in a single request.
pub type SharedNames = std::sync::Arc<
    std::sync::Mutex<BTreeMap<String, (String, BTreeMap<i64, String>)>>,
>;


#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DecodedField {
    pub text: Option<String>,
    pub state: DecodeState,
    pub compression_flag: Option<i64>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DecodeState {
    Null,
    Utf8,
    Zstd,
    InvalidUtf8,
    UnsupportedCompression,
    InvalidCompressedData,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: SourceMessageId,
    pub server_message_id: Option<String>,
    pub server_id_signed: Option<String>,
    pub peer: Option<String>,
    pub sender: Option<String>,
    pub outgoing: Option<bool>,
    pub message_type: i64,
    pub local_type: String,
    pub create_time: i64,
    pub sort_seq: Option<String>,
    pub content: DecodedField,
    pub source: DecodedField,
    pub raw_fields: RawFields,
}

/// Membership for a history view, without reading or decoding message bodies.
#[derive(Clone, Debug)]
pub struct MessageReference {
    pub id: SourceMessageId,
    pub peer: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Contact {
    pub username: String,
    pub local_id: String,
    pub label: String,
    pub nickname: Option<String>,
    pub remark: Option<String>,
    pub alias: Option<String>,
    pub local_type: Option<i64>,
    pub is_group: bool,
    pub raw_fields: RawFields,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Thread {
    pub username: String,
    pub label: String,
    pub unread_count: Option<i64>,
    pub hidden: Option<bool>,
    pub sort_timestamp: Option<i64>,
    pub last_timestamp: Option<i64>,
    pub raw_fields: RawFields,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    pub username: String,
    pub local_id: String,
    pub label: String,
    pub owner: Option<String>,
    pub announcement: Option<String>,
    /// Official `contact.is_in_chat_room` for this group: 1 while the account is
    /// in it, 2 once it has left or been removed. `None` when the group has no
    /// contact row, and callers must read that as "unknown", never as "left":
    /// a profile whose contact table cannot answer would otherwise silently
    /// drop every target.
    pub in_chat_room: Option<i64>,
    pub raw_fields: RawFields,
}

impl Group {
    /// Whether the account is still in this group: `Some(false)` only when the
    /// profile stores the official "left" value, `None` when the row cannot say.
    /// A group whose state is unknown is never reported as left, so a caller
    /// that filters on this can only drop groups the profile positively names.
    pub fn is_in_group(&self) -> Option<bool> {
        self.in_chat_room.map(in_chat_room_allows_send)
    }
}

/// Whether a stored `contact.is_in_chat_room` still lets this account post:
/// only the official value `2` means it left or was removed. Every other value,
/// including a missing one, leaves the decision to the send itself.
///
/// One function for both the group list and the broadcast pre-check, so the two
/// can never disagree about what "left" means.
pub fn in_chat_room_allows_send(value: i64) -> bool {
    value != 2
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMember {
    pub username: String,
    pub local_id: String,
    pub label: String,
    pub room_display_name: Option<String>,
    pub contact: Contact,
}

/// Derived from the official room owner, administrator list and SQL membership.
/// Missing profile evidence stays unknown; no separate permission state is saved.
#[derive(Clone, Debug)]
pub struct GroupMentionPermissions {
    pub administrator_ids: Option<Vec<String>>,
    pub can_mention_all: Option<bool>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CachedBytes {
    pub media_type: String,
    pub sha256: String,
    pub bytes: Vec<u8>,
    pub source_database: String,
    pub source_table: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ImageQuality {
    Best,
    Original,
    Standard,
    Thumbnail,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CachedImage {
    pub media: CachedBytes,
    /// Original requires either an exact native resource join (type 65537) or
    /// advertised content MD5. Standard/Thumbnail require an exact native
    /// resource join; a filename suffix alone remains Unknown.
    pub quality: VerifiedImageQuality,
    pub width: u32,
    pub height: u32,
    pub cache_variant: String,
}
#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VerifiedImageQuality {
    Original,
    Standard,
    Thumbnail,
    Unknown,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseInventory {
    pub relative_path: String,
    pub bytes: u64,
    pub plaintext: bool,
    pub has_wal: bool,
    pub generation: String,
    pub state: DatabaseState,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseState {
    Readable,
    KeyUnavailable,
    KeyMismatch,
    UnsupportedSchema,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Coverage {
    pub partial: bool,
    pub databases: Vec<DatabaseInventory>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
    pub source_generation: String,
    pub coverage: Coverage,
}

#[derive(Clone, Debug, Default)]
pub struct ListQuery {
    pub limit: Option<usize>,
    pub cursor: Option<String>,
    pub search: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct MessageQuery {
    pub chat: Option<String>,
    pub own_username: Option<String>,
    pub limit: Option<usize>,
    pub cursor: Option<String>,
    pub message_type: Option<i64>,
}

/// Outcome of comparing the two orderings a conversation preview can use on one
/// message table. Reported by `ProfileReader::table_order_stats`.
#[derive(Clone, Debug)]
pub struct TableOrderStats {
    pub table: String,
    /// Rows in the table.
    pub rows: i64,
    /// Rows whose `sort_seq` is NULL: they cannot be ordered by it.
    pub rows_without_sort: i64,
    /// Rows the comparison covered.
    pub pairs: i64,
    /// Whether both orderings selected the same row.
    pub same_first: bool,
    pub first_by_time: i64,
    pub first_by_sort: i64,
    /// `sort_seq - create_time*1000` over the table.
    pub slot_min: i64,
    pub slot_max: i64,
    pub slot_zero: i64,
}
