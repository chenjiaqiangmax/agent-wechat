use base64::{engine::general_purpose::STANDARD, Engine};
use md5::{Digest, Md5};
use rusqlite::{params, Connection};
use std::{fs, path::Path};
/// Serializes the tests that assert on process-wide scan counters. Those
/// counters are globals: any other test that scans a roster in parallel moves
/// the number these tests read, which made them fail intermittently in a full
/// run while passing alone. Holding this lock for the duration of such a test
/// is what makes its delta mean anything.
static COUNTER_TESTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn counter_test_guard() -> std::sync::MutexGuard<'static, ()> {
    COUNTER_TESTS.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

use wechat_profile::*;

fn options() -> ReadOptions {
    ReadOptions {
        stopped_or_consistent_snapshot: true,
        allow_plaintext: true,
        ..Default::default()
    }
}
fn fixture() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    fs::create_dir_all(d.path().join("account/db_storage/message")).unwrap();
    fs::create_dir_all(d.path().join("account/db_storage/contact")).unwrap();
    fs::create_dir_all(d.path().join("account/db_storage/session")).unwrap();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute_batch("CREATE TABLE contact(id INTEGER PRIMARY KEY,username TEXT,nick_name TEXT,remark TEXT,alias TEXT,local_type INTEGER); CREATE TABLE chat_room(id INTEGER PRIMARY KEY,username TEXT,owner TEXT,ext_buffer BLOB); CREATE TABLE chatroom_member(room_id INTEGER,member_id INTEGER); CREATE TABLE chat_room_info_detail(room_id_ INTEGER PRIMARY KEY,username_ TEXT,announcement_ TEXT);
 INSERT INTO contact VALUES(1,'self','Me','','',1),(2,'peer','Peer','Work','',1),(3,'room@chatroom','Room','','',2); INSERT INTO chat_room VALUES(3,'room@chatroom','peer',X'0A0C0A04706565721204526F6F6D'); INSERT INTO chatroom_member VALUES(3,2); INSERT INTO chat_room_info_detail VALUES(3,'room@chatroom','Notice');").unwrap();
    let c = Connection::open(d.path().join("account/db_storage/session/session.db")).unwrap();
    c.execute_batch("CREATE TABLE SessionTable(username TEXT PRIMARY KEY,unread_count INTEGER,is_hidden INTEGER,sort_timestamp INTEGER,last_timestamp INTEGER); INSERT INTO SessionTable VALUES('peer',2,0,100,100),('room@chatroom',0,0,100,90);").unwrap();
    for index in 0..2 {
        let p = d
            .path()
            .join(format!("account/db_storage/message/message_{index}.db"));
        let c = Connection::open(p).unwrap();
        c.execute_batch("CREATE TABLE Name2Id(user_name TEXT PRIMARY KEY,is_session INTEGER);")
            .unwrap();
        if index == 0 {
            c.execute_batch("INSERT INTO Name2Id VALUES('self',1),('peer',1)")
                .unwrap();
        } else {
            c.execute_batch("INSERT INTO Name2Id VALUES('peer',1),('self',1)")
                .unwrap();
        }
        let t = format!("Msg_{:x}", Md5::digest(b"peer"));
        c.execute_batch(&format!("CREATE TABLE {t}(local_id INTEGER PRIMARY KEY AUTOINCREMENT,server_id INTEGER,local_type INTEGER,sort_seq INTEGER,real_sender_id INTEGER,create_time INTEGER,status INTEGER,upload_status INTEGER,download_status INTEGER,server_seq INTEGER,origin_source INTEGER,source TEXT,message_content TEXT,compress_content TEXT,packed_info_data BLOB,WCDB_CT_message_content INTEGER DEFAULT NULL,WCDB_CT_source INTEGER DEFAULT NULL);")).unwrap();
        for local in 1..=3 {
            c.execute(&format!("INSERT INTO {t}(server_id,local_type,sort_seq,real_sender_id,create_time,source,message_content,WCDB_CT_message_content,WCDB_CT_source)VALUES(?1,1,?2,?3,100,'metadata',?4,0,0)"),params![if local==1 {-1i64}else{index*100+local},1000+local,if index==0 {2}else{1},format!("source {index} row {local}")]).unwrap();
        }
    }
    d
}
fn reader(d: &Path) -> ProfileReader {
    ProfileReader::open(
        ProfileLocation::new(d.join("account")).unwrap(),
        KeyFile::empty("account"),
        options(),
    )
    .unwrap()
}
#[test]
fn latest_messages_matches_history_order_and_each_shards_sender_namespace() {
    let d = fixture();
    let r = reader(d.path());
    let latest = r
        .latest_messages(&["peer".into(), "empty".into()], Some("self"))
        .unwrap();
    let expected = r
        .messages(&MessageQuery {
            chat: Some("peer".into()),
            own_username: Some("self".into()),
            limit: Some(1),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(latest["peer"].id, expected.items[0].id);
    assert_eq!(latest["peer"].sender.as_deref(), Some("peer"));
    assert_eq!(latest["peer"].outgoing, Some(false));
    assert!(!latest.contains_key("empty"));
    drop(r);
    let table = format!("Msg_{:x}", Md5::digest(b"peer"));
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    c.execute(
        // `sort_seq` is `create_time * 1000 + slot` on real rows and the preview
        // orders by it, so a fixture that moves one clock must move both or it
        // models a state the writer never produces.
        &format!(
            "UPDATE {table} SET create_time=200,sort_seq=200000,real_sender_id=1 WHERE local_id=1"
        ),
        [],
    )
    .unwrap();
    drop(c);
    let latest = reader(d.path())
        .latest_messages(&["peer".into()], Some("self"))
        .unwrap();
    assert_eq!(latest["peer"].id.database, "message/message_0.db");
    assert_eq!(latest["peer"].sender.as_deref(), Some("self"));
    assert_eq!(latest["peer"].outgoing, Some(true));
}
/// `latest_messages` must reach for the indexed `sort_seq`, not the unindexed
/// `create_time`: on the real profile the two orderings pick the same row on all
/// 187 tables, so no result-based test can tell them apart, yet the difference is
/// 115ms against 23ms per 50 chats. This pins which one the query asks for.
#[test]
fn latest_messages_orders_by_the_indexed_column_not_the_unindexed_one() {
    let d = fixture();
    let r = reader(d.path());
    r.latest_messages(&["peer".into()], Some("self")).unwrap();
    let plan = r.last_latest_messages_sql();
    assert!(
        plan.contains("ORDER BY sort_seq DESC,local_id DESC"),
        "latest_messages must order by the indexed sort_seq, got: {plan}"
    );
    assert!(
        !plan.contains("ORDER BY create_time"),
        "ordering by create_time walks the whole table per chat, got: {plan}"
    );
}

#[test]
fn latest_messages_does_not_decode_older_rows_or_accept_unreadable_shards() {
    let d = fixture();
    let table = format!("Msg_{:x}", Md5::digest(b"peer"));
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    c.execute(
        &format!(
            "UPDATE {table} SET message_content=X'FF',WCDB_CT_message_content=99 WHERE local_id=1"
        ),
        [],
    )
    .unwrap();
    drop(c);
    assert!(reader(d.path())
        .latest_messages(&["peer".into()], Some("self"))
        .is_ok());
    fs::write(
        d.path().join("account/db_storage/message/message_2.db"),
        b"unreadable shard",
    )
    .unwrap();
    assert!(reader(d.path())
        .latest_messages(&["peer".into()], Some("self"))
        .is_err());
}
#[test]
fn empty_next_ordinal_does_not_hide_history_but_missing_message_namespace_is_explicit() {
    let d = fixture();
    let path = d.path().join("account/db_storage/message/message_2.db");
    let c = Connection::open(&path).unwrap();
    c.execute_batch("CREATE TABLE db_info(Key TEXT PRIMARY KEY,ValueInt64 INTEGER,ValueDouble REAL,ValueStdStr TEXT,ValueBlob BLOB)").unwrap();
    drop(c);
    let r = reader(d.path());
    let p = r
        .messages(&MessageQuery {
            chat: Some("peer".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(p.items.len(), 6);
    assert!(r
        .schemas()
        .iter()
        .any(|s| s.database == "message/message_2.db"));
    drop(r);
    let c = Connection::open(&path).unwrap();
    c.execute_batch("CREATE TABLE Msg_0123456789abcdef0123456789abcdef(local_id INTEGER)")
        .unwrap();
    drop(c);
    let r = reader(d.path());
    assert!(matches!(
        r.messages(&MessageQuery::default()),
        Err(ProfileError::UnsupportedSchema(_))
    ));
}
#[test]
fn discovers_all_shards_and_uses_each_name_map() {
    let d = fixture();
    let r = reader(d.path());
    let p = r
        .messages(&MessageQuery {
            chat: Some("peer".into()),
            own_username: Some("self".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(p.items.len(), 6);
    assert!(p
        .items
        .iter()
        .all(|v| v.sender.as_deref() == Some("peer") && v.outgoing == Some(false)));
    assert_eq!(
        p.items
            .iter()
            .filter(|v| v.server_message_id.as_deref() == Some("18446744073709551615"))
            .count(),
        2
    );
    assert_ne!(p.items[0].id, p.items[3].id);
    assert_eq!(p.items[0].server_id_signed.as_deref(), Some("103"));
}

#[test]
fn history_references_match_full_order_and_never_decode_bodies() {
    let d = fixture();
    let table = format!("Msg_{:x}", Md5::digest(b"peer"));
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    // More than a page, including equal timestamps in different shards.
    c.execute_batch(&format!("WITH RECURSIVE n(x) AS (SELECT 4 UNION ALL SELECT x+1 FROM n WHERE x<450) INSERT INTO {table}(local_id,server_id,local_type,real_sender_id,create_time,message_content) SELECT x,x,1,2,100+x,'body' FROM n")).unwrap();
    drop(c);
    let r = reader(d.path());
    for chat in [None, Some("peer")] {
        let mut cursor = None;
        let mut full = Vec::new();
        loop {
            let page = r
                .messages(&MessageQuery {
                    chat: chat.map(str::to_owned),
                    cursor,
                    limit: Some(200),
                    ..Default::default()
                })
                .unwrap();
            full.extend(page.items.into_iter().map(|m| (m.id, m.peer)));
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        let references = r.message_references(chat, 453).unwrap();
        assert_eq!(
            references
                .into_iter()
                .map(|m| (m.id, m.peer))
                .collect::<Vec<_>>(),
            full
        );
        assert!(matches!(
            r.message_references(chat, 452),
            Err(ProfileError::ResourceLimit)
        ));
    }
    assert!(r
        .message_references(Some("absent"), 453)
        .unwrap()
        .is_empty());
    drop(r);

    // A body larger than the reader's per-value limit must not be touched when
    // capturing membership. This fails if SELECT * / body decoding returns.
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    c.execute(
        &format!("UPDATE {table} SET message_content=zeroblob(8192) WHERE local_id=1"),
        [],
    )
    .unwrap();
    drop(c);
    let r = ProfileReader::open(
        ProfileLocation::new(d.path().join("account")).unwrap(),
        KeyFile::empty("account"),
        ReadOptions {
            max_blob_bytes: 4096,
            ..options()
        },
    )
    .unwrap();
    assert_eq!(r.message_references(None, 453).unwrap().len(), 453);
    assert!(r
        .messages_by_ids(
            &[SourceMessageId {
                database: "message/message_0.db".into(),
                table,
                local_id: "1".into()
            }],
            None
        )
        .is_err());
}
#[test]
fn server_id_lookup_is_chat_scoped_unsigned_and_reports_ambiguity() {
    let d = fixture();
    let r = reader(d.path());
    let found = r
        .messages_by_server_id("peer", "103", Some("self"))
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id.database, "message/message_1.db");
    assert_eq!(found[0].sender.as_deref(), Some("peer"));
    assert_eq!(found[0].peer.as_deref(), Some("peer"));
    assert!(r
        .messages_by_server_id("room@chatroom", "103", Some("self"))
        .unwrap()
        .is_empty());
    assert_eq!(
        r.messages_by_server_id("peer", &u64::MAX.to_string(), None)
            .unwrap()
            .len(),
        2
    );
    assert!(r
        .messages_by_server_id("peer", "999", None)
        .unwrap()
        .is_empty());
    for invalid in ["0", "-1", "0103", "18446744073709551616"] {
        assert!(r.messages_by_server_id("peer", invalid, None).is_err());
    }
}
#[test]
fn cursor_pages_equal_timestamps_without_skips_across_shards() {
    let d = fixture();
    let r = reader(d.path());
    let mut cursor = None;
    let mut ids = Vec::new();
    loop {
        let p = r
            .messages(&MessageQuery {
                chat: Some("peer".into()),
                limit: Some(2),
                cursor,
                ..Default::default()
            })
            .unwrap();
        ids.extend(p.items.into_iter().map(|m| m.id));
        cursor = p.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(ids.len(), 6);
    let unique: std::collections::BTreeSet<_> = ids.into_iter().collect();
    assert_eq!(unique.len(), 6);
}
#[test]
fn cursor_rejects_query_mix_and_changed_generation() {
    let d = fixture();
    let r = reader(d.path());
    let p = r
        .contacts(&ListQuery {
            limit: Some(1),
            ..Default::default()
        })
        .unwrap();
    let cursor = p.next_cursor.unwrap();
    assert!(matches!(
        r.threads(&ListQuery {
            cursor: Some(cursor.clone()),
            ..Default::default()
        }),
        Err(ProfileError::InvalidCursor)
    ));
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute("UPDATE contact SET remark='Changed' WHERE id=2", [])
        .unwrap();
    let next = reader(d.path());
    assert!(matches!(
        next.contacts(&ListQuery {
            cursor: Some(cursor),
            ..Default::default()
        }),
        Err(ProfileError::CursorExpired)
    ));
}
#[test]
fn group_avatar_batch_matches_member_labels_and_isolates_inconsistent_rooms() {
    let _counters = counter_test_guard();
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    let mut rooms = vec!["room@chatroom".to_string()];
    for room in 10..30 {
        let name = format!("room_{room}@chatroom");
        c.execute(
            "INSERT INTO chat_room VALUES(?1,?2,'peer',X'')",
            params![room, name],
        )
        .unwrap();
        rooms.push(name);
        for member in 0..6 {
            let id = room * 10 + member;
            c.execute(
                "INSERT INTO contact VALUES(?1,?2,'Nickname','Remark','',1)",
                params![id, format!("member_{id}")],
            )
            .unwrap();
            c.execute(
                "INSERT INTO chatroom_member VALUES(?1,?2)",
                params![room, id],
            )
            .unwrap();
        }
    }
    // The room's official list names one member while two are on its roster: a
    // genuine size disagreement, which the call must refuse to report.
    c.execute_batch("INSERT INTO chat_room VALUES(500,'inconsistent@chatroom','peer',X'0A0C0A04706565721204526F6F6D'); INSERT INTO chatroom_member VALUES(500,1); INSERT INTO chatroom_member VALUES(500,2)").unwrap();
    rooms.push("inconsistent@chatroom".into());
    drop(c);
    let r = reader(d.path());
    let previews = r.group_avatar_members(&rooms).unwrap();
    assert_eq!(previews.len(), rooms.len() - 1);
    assert!(!previews.contains_key("inconsistent@chatroom"));
    for room in rooms
        .iter()
        .filter(|room| !room.starts_with("inconsistent"))
    {
        let expected = r
            .group_members(
                room,
                &ListQuery {
                    limit: Some(4),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            serde_json::to_value(&previews[room]).unwrap(),
            serde_json::to_value(expected.items).unwrap()
        );
    }
}

#[test]
fn avatar_member_labels_prefer_the_contact_remark_over_the_nickname() {
    let _counters = counter_test_guard();
    // The avatar query projects only the columns its caller reads. `label` falls
    // back through `remark`, then the room display name, then `nick_name`, so all
    // three columns must be in that projection; dropping one silently changes the
    // name shown beside a group avatar.
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute(
        "INSERT INTO chat_room VALUES(700,'labelled@chatroom','peer',X'')",
        [],
    )
    .unwrap();
    // Two members: one carries a remark and a different nickname, one carries
    // only a nickname, so both fallback levels are exercised.
    c.execute(
        "INSERT INTO contact VALUES(7001,'with_remark','Nickname A','Remark A','',1)",
        [],
    )
    .unwrap();
    c.execute(
        "INSERT INTO contact VALUES(7002,'nick_only','Nickname B','','',1)",
        [],
    )
    .unwrap();
    for id in [7001, 7002] {
        c.execute("INSERT INTO chatroom_member VALUES(700,?1)", [id])
            .unwrap();
    }
    drop(c);
    let r = reader(d.path());
    let previews = r.group_avatar_members(&["labelled@chatroom".to_owned()]).unwrap();
    let members = previews
        .get("labelled@chatroom")
        .expect("the room has a roster and room metadata");
    let label_of = |username: &str| {
        members
            .iter()
            .find(|m| m.username == username)
            .map(|m| m.label.clone())
            .unwrap_or_default()
    };
    assert_eq!(label_of("with_remark"), "Remark A", "a remark outranks the nickname");
    assert_eq!(label_of("nick_only"), "Nickname B", "without a remark the nickname is used");
}

#[test]
fn avatar_roster_dedups_a_name_two_member_rows_share_even_when_not_adjacent() {
    let _counters = counter_test_guard();
    // The roster loop no longer sorts by username, so the same name can arrive
    // from two member ids with other names in between. Counting it twice makes
    // the room's roster longer than its display list, and the membership check
    // then throws the whole room away — a group loses its avatar because of a
    // duplicate row it cannot even see.
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute(
        "INSERT INTO chat_room VALUES(800,'dupes@chatroom','peer',X'')",
        [],
    )
    .unwrap();
    // Three member rows, two of which resolve to the same username, listed so
    // that the repeated pair is separated by the third name. The id order also
    // decides the avatar faces, so the repeat must not push a name out.
    c.execute(
        "INSERT INTO contact VALUES(8001,'alpha','Alpha','','',1)",
        [],
    )
    .unwrap();
    c.execute(
        "INSERT INTO contact VALUES(8003,'shared','Shared','','',1)",
        [],
    )
    .unwrap();
    c.execute(
        "INSERT INTO contact VALUES(8002,'shared','Shared','','',1)",
        [],
    )
    .unwrap();
    for id in [8001, 8002, 8003] {
        c.execute("INSERT INTO chatroom_member VALUES(800,?1)", [id])
            .unwrap();
    }
    drop(c);
    let r = reader(d.path());
    let previews = r.group_avatar_members(&["dupes@chatroom".to_owned()]).unwrap();
    let members = previews
        .get("dupes@chatroom")
        .expect("a duplicate member row must not drop the room");
    let names: Vec<&str> = members.iter().map(|m| m.username.as_str()).collect();
    assert_eq!(names, vec!["alpha", "shared"], "each name appears once, in member id order");
}

#[test]
fn avatar_roster_is_cached_per_generation_and_room_set() {
    let _counters = counter_test_guard();
    // `thread_summaries` calls this once per catalog page and every page re-asks
    // about the same rooms, so within one snapshot the answer is reused — and
    // the reused answer must be the same one a fresh read produces.
    let d = fixture();
    let r = reader(d.path());
    let rooms = vec!["room@chatroom".to_owned()];

    let before_scan = wechat_profile::AVATAR_ROSTER_SCAN.load(std::sync::atomic::Ordering::Relaxed);
    let before_hit = wechat_profile::AVATAR_ROSTER_HIT.load(std::sync::atomic::Ordering::Relaxed);
    let first = r.group_avatar_members(&rooms).unwrap();
    let second = r.group_avatar_members(&rooms).unwrap();
    let third = r.group_avatar_members(&rooms).unwrap();

    assert_eq!(
        serde_json::to_value(&first).unwrap(),
        serde_json::to_value(&second).unwrap(),
        "a cached roster must equal the one just read"
    );
    assert_eq!(
        serde_json::to_value(&second).unwrap(),
        serde_json::to_value(&third).unwrap()
    );
    let scans = wechat_profile::AVATAR_ROSTER_SCAN.load(std::sync::atomic::Ordering::Relaxed) - before_scan;
    let hits = wechat_profile::AVATAR_ROSTER_HIT.load(std::sync::atomic::Ordering::Relaxed) - before_hit;
    assert_eq!(scans, 1, "three reads must scan once, not {scans} times");
    assert_eq!(hits, 2, "the two later reads must come from the cache");

    // A different room set is a different answer, not a stale one.
    let other = r.group_avatar_members(&["self".to_owned()]).unwrap();
    assert!(other.is_empty(), "a non-group names nothing on the roster");
    let after_other = r.group_avatar_members(&rooms).unwrap();
    assert_eq!(
        serde_json::to_value(&first).unwrap(),
        serde_json::to_value(&after_other).unwrap(),
        "an interleaved room set must not disturb the first one"
    );
}

#[test]
fn avatar_roster_cache_reuses_rooms_across_different_pages() {
    let _counters = counter_test_guard();
    // Pages do not share one exact room set, so the cache must work room by room.
    // A page that overlaps an earlier one reuses the rooms it already has and
    // reads only the new ones — and must still return both halves.
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    // Each room names exactly the one member on its roster, so the size check
    // passes and the roster is reported.
    for (id, room, member) in [
        (910, "alpha@chatroom", "peer"),
        (920, "beta@chatroom", "self"),
    ] {
        let member_id: i64 = if member == "peer" { 2 } else { 1 };
        c.execute(
            "INSERT INTO chat_room VALUES(?1,?2,'peer',?3)",
            params![id, room, room_displays_bytes(&[member])],
        )
        .unwrap();
        c.execute(
            "INSERT INTO chatroom_member VALUES(?1,?2)",
            params![id, member_id],
        )
        .unwrap();
    }
    drop(c);
    let r = reader(d.path());

    let first = r
        .group_avatar_members(&["alpha@chatroom".to_owned()])
        .unwrap();
    assert_eq!(first.len(), 1);
    let scans_after_first = wechat_profile::AVATAR_ROSTER_SCAN
        .load(std::sync::atomic::Ordering::Relaxed);

    // Overlaps on alpha and adds beta: alpha must come from the cache, so exactly
    // one more scan happens and both rooms come back.
    let both = r
        .group_avatar_members(&["alpha@chatroom".to_owned(), "beta@chatroom".to_owned()])
        .unwrap();
    let scans_after_both = wechat_profile::AVATAR_ROSTER_SCAN
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        scans_after_both - scans_after_first,
        1,
        "an overlapping page must read only the room it lacks"
    );
    assert_eq!(both.len(), 2, "both halves belong in the answer");
    assert_eq!(
        serde_json::to_value(&first["alpha@chatroom"]).unwrap(),
        serde_json::to_value(&both["alpha@chatroom"]).unwrap(),
        "the reused half must equal the original read"
    );

    // A page with nothing new reads nothing and still returns both rooms.
    let again = r
        .group_avatar_members(&["alpha@chatroom".to_owned(), "beta@chatroom".to_owned()])
        .unwrap();
    let scans_after_again = wechat_profile::AVATAR_ROSTER_SCAN
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(scans_after_again, scans_after_both, "fully cached: no scan");
    assert_eq!(again.len(), 2);
}

#[test]
fn avatar_roster_cache_does_not_outlive_its_reader() {
    let _counters = counter_test_guard();
    // The cache is only correct because a reader holds one snapshot. A profile
    // that changed produces a new reader, and that reader must read its own
    // snapshot rather than inherit the previous one's faces.
    let d = fixture();
    let rooms = vec!["room@chatroom".to_owned()];
    let before = reader(d.path())
        .group_avatar_members(&rooms)
        .unwrap();
    let before_names: Vec<String> = before["room@chatroom"]
        .iter()
        .map(|m| m.username.clone())
        .collect();
    assert_eq!(before_names, vec!["peer".to_owned()]);

    // Replace the room's roster with a different person.
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute(
        "INSERT INTO contact VALUES(4,'newcomer','Newcomer','','',1)",
        [],
    )
    .unwrap();
    c.execute("DELETE FROM chatroom_member WHERE room_id=3", [])
        .unwrap();
    c.execute("INSERT INTO chatroom_member VALUES(3,4)", []).unwrap();
    c.execute(
        "UPDATE chat_room SET ext_buffer=?1 WHERE id=3",
        [room_displays_bytes(&["newcomer"])],
    )
    .unwrap();
    drop(c);

    let after = reader(d.path())
        .group_avatar_members(&rooms)
        .unwrap();
    let after_names: Vec<String> = after["room@chatroom"]
        .iter()
        .map(|m| m.username.clone())
        .collect();
    assert_eq!(
        after_names,
        vec!["newcomer".to_owned()],
        "a new reader must show the new snapshot's roster, not the old reader's"
    );
}

#[test]
fn avatar_roster_counts_the_room_from_distinct_names_not_rows() {
    let _counters = counter_test_guard();
    // A room whose display list agrees with its distinct member names must keep
    // its avatar when the roster holds an extra row for one of them. The
    // membership check compares `displays.len()` with the distinct-name count;
    // counting rows instead makes the room look inconsistent and it disappears.
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute(
        "INSERT INTO chat_room VALUES(900,'counted@chatroom','peer',?1)",
        [room_displays_bytes(&["alpha", "shared"])],
    )
    .unwrap();
    for (id, username) in [(9001, "alpha"), (9002, "shared"), (9003, "shared")] {
        c.execute(
            &format!("INSERT INTO contact VALUES({id},'{username}','{username}','','',1)"),
            [],
        )
        .unwrap();
        c.execute("INSERT INTO chatroom_member VALUES(900,?1)", [id])
            .unwrap();
    }
    drop(c);
    let r = reader(d.path());
    let previews = r.group_avatar_members(&["counted@chatroom".to_owned()]).unwrap();
    let members = previews
        .get("counted@chatroom")
        .expect("the room resolves through chat_room with a parsed display list");
    // The display list holds two names, so the roster check passes only when the
    // duplicate row is collapsed first. Both faces must come back.
    assert_eq!(members.len(), 2, "distinct names, not roster rows");
    let names: Vec<&str> = members.iter().map(|m| m.username.as_str()).collect();
    assert_eq!(names, vec!["alpha", "shared"]);
}

#[test]
fn avatar_roster_accepts_a_room_whose_members_changed_but_whose_count_did_not() {
    let _counters = counter_test_guard();
    // The display list and the roster hold the same number of people but not the
    // same people. The call reports the room's faces rather than hiding it: an
    // avatar that may be stale is preferred to a room with no avatar at all.
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute(
        "INSERT INTO chat_room VALUES(600,'renamed@chatroom','peer',?1)",
        [room_displays_bytes(&["gone"])],
    )
    .unwrap();
    for (id, username) in [(6001, "here")] {
        c.execute(
            &format!("INSERT INTO contact VALUES({id},'{username}','{username}','','',1)"),
            [],
        )
        .unwrap();
        c.execute("INSERT INTO chatroom_member VALUES(600,?1)", [id])
            .unwrap();
    }
    drop(c);
    let r = reader(d.path());
    let previews = r.group_avatar_members(&["renamed@chatroom".to_owned()]).unwrap();
    let members = previews
        .get("renamed@chatroom")
        .expect("a room whose roster size matches its display list keeps its avatar");
    let names: Vec<&str> = members.iter().map(|m| m.username.as_str()).collect();
    assert_eq!(names, vec!["here"], "the roster's members are reported as they are");
}

/// Build the `ext_buffer` protobuf a room carries: one field-1 entry per member,
/// and inside it field 1 is the username with field 2 the display name.
fn room_displays_bytes(names: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    for name in names {
        let mut entry = Vec::new();
        // field 1 (username), wire type 2
        entry.push(0x0A);
        entry.push(name.len() as u8);
        entry.extend_from_slice(name.as_bytes());
        // field 2 (display name), wire type 2
        entry.push(0x12);
        entry.push(name.len() as u8);
        entry.extend_from_slice(name.as_bytes());
        out.push(0x0A);
        out.push(entry.len() as u8);
        out.extend_from_slice(&entry);
    }
    out
}

#[test]
fn contacts_threads_groups_and_room_aliases() {
    let d = fixture();
    let r = reader(d.path());
    let p = r.contacts(&ListQuery::default()).unwrap();
    assert_eq!(p.items.len(), 3);
    assert_eq!(p.items[0].label, "Work");
    let t = r.threads(&ListQuery::default()).unwrap();
    assert_eq!(t.items.len(), 2);
    assert_eq!(t.items[0].label, "Work");
    assert_eq!(t.items[0].unread_count, Some(2));
    let g = r.groups(&ListQuery::default()).unwrap();
    assert_eq!(g.items.len(), 1);
    assert_eq!(g.items[0].announcement.as_deref(), Some("Notice"));
    let m = r
        .group_members("room@chatroom", &ListQuery::default())
        .unwrap();
    assert_eq!(m.items.len(), 1);
    assert_eq!(m.items[0].label, "Work");
    assert_eq!(m.items[0].room_display_name.as_deref(), Some("Room"));
}
#[test]
fn contact_catalog_filters_deleted_rows_before_search_pagination() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute_batch(
        "ALTER TABLE contact ADD COLUMN delete_flag INTEGER;
         UPDATE contact SET delete_flag=1 WHERE username='peer';
         INSERT INTO contact(username,nick_name,remark,alias,local_type,delete_flag) VALUES
         ('a_deleted','Catalog fixture','','',1,1),
         ('b_present','Catalog fixture','','',1,0),
         ('c_deleted','Catalog fixture','','',1,2),
         ('d_nullable','Catalog fixture','','',1,NULL),
         ('e_malformed','Catalog fixture','','',1,'unknown'),
         ('z_deleted','Catalog fixture','','',1,-1);",
    )
    .unwrap();
    c.execute_batch(
        "ALTER TABLE contact ADD COLUMN flag INTEGER;
        INSERT INTO contact(username,nick_name,local_type,delete_flag,flag) VALUES
        ('c_removed_person','Catalog fixture',3,0,0),
        ('c_removed_service','Catalog fixture',4,NULL,0);",
    )
    .unwrap();
    drop(c);
    let r = reader(d.path());
    let all = r.contacts(&ListQuery::default()).unwrap();
    assert_eq!(
        all.items
            .iter()
            .map(|item| item.username.as_str())
            .collect::<Vec<_>>(),
        ["b_present", "d_nullable", "room@chatroom", "self"]
    );
    assert_eq!(
        r.contact("c_removed_person").unwrap().raw_fields["local_type"],
        SqlValue::Integer("3".into())
    );
    assert_eq!(r.labels().unwrap()["c_removed_person"], "Catalog fixture");
    let query = ListQuery {
        search: Some("Catalog fixture".into()),
        limit: Some(1),
        ..Default::default()
    };
    let first = r.contacts(&query).unwrap();
    assert_eq!(first.items[0].username, "b_present");
    let next = r
        .contacts(&ListQuery {
            cursor: Some(first.next_cursor.unwrap()),
            ..query
        })
        .unwrap();
    assert_eq!(next.items[0].username, "d_nullable");
    assert!(next.next_cursor.is_none());
    assert!(r
        .contacts(&ListQuery {
            search: Some("a_deleted".into()),
            ..Default::default()
        })
        .unwrap()
        .items
        .is_empty());
    assert_eq!(
        r.contact("peer").unwrap().raw_fields["delete_flag"],
        SqlValue::Integer("1".into())
    );
    assert_eq!(r.labels().unwrap()["peer"], "Work");
    assert_eq!(
        r.group_members("room@chatroom", &ListQuery::default())
            .unwrap()
            .items[0]
            .username,
        "peer"
    );
    assert_eq!(
        r.threads(&ListQuery::default()).unwrap().items[0].label,
        "Work"
    );
}

#[test]
fn contact_lookup_uses_exact_retained_identity_and_rejects_duplicates() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute_batch(
        "DROP TABLE contact;
         CREATE TABLE contact(id INTEGER PRIMARY KEY,username TEXT COLLATE NOCASE,
           nick_name TEXT,remark TEXT,alias TEXT,local_type INTEGER,delete_flag INTEGER);
         INSERT INTO contact(username,nick_name,remark,alias,local_type,delete_flag) VALUES
         ('wxid_peer','Display name','Remark','alias-peer',1,1),
         ('wxid_peer_extra','Display name','Remark','alias-extra',1,0),
         ('duplicate','First','','',1,0),
         ('duplicate','Second','','',1,1);",
    )
    .unwrap();
    drop(c);
    let r = reader(d.path());
    let retained = r.contact("wxid_peer").unwrap();
    assert_eq!(retained.username, "wxid_peer");
    assert_eq!(retained.label, "Remark");
    assert_eq!(
        retained.raw_fields["delete_flag"],
        SqlValue::Integer("1".into())
    );
    for absent in [
        "WXID_PEER",
        "Display name",
        "Remark",
        "alias-peer",
        "wxid_peer%",
        "missing",
    ] {
        assert!(
            matches!(r.contact(absent), Err(ProfileError::NotCached)),
            "{absent}"
        );
    }
    assert!(matches!(
        r.contact("duplicate"),
        Err(ProfileError::InvalidMetadata)
    ));
    for invalid in ["", "invalid\0name"] {
        assert!(matches!(
            r.contact(invalid),
            Err(ProfileError::InvalidQuery)
        ));
    }
}

#[test]
fn read_requires_quiescence_and_plaintext_opt_in() {
    let d = fixture();
    let loc = ProfileLocation::new(d.path().join("account")).unwrap();
    assert!(matches!(
        ProfileReader::open(
            loc.clone(),
            KeyFile::empty("account"),
            ReadOptions::default()
        ),
        Err(ProfileError::SnapshotRequired)
    ));
    let r = ProfileReader::open(
        loc,
        KeyFile::empty("account"),
        ReadOptions {
            stopped_or_consistent_snapshot: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(r.coverage().partial);
    assert!(matches!(
        r.contacts(&ListQuery::default()),
        Err(ProfileError::KeyUnavailable(_))
    ));
}
#[test]
fn read_leaves_main_wal_shm_bytes_unchanged() {
    let d = fixture();
    let p = d.path().join("account/db_storage/contact/contact.db");
    let c = Connection::open(&p).unwrap();
    c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; UPDATE contact SET remark='Committed WAL' WHERE id=2;").unwrap();
    let files = [
        p.clone(),
        p.with_file_name("contact.db-wal"),
        p.with_file_name("contact.db-shm"),
    ];
    let before: Vec<_> = files
        .iter()
        .map(fs::read)
        .collect::<std::io::Result<_>>()
        .unwrap();
    let r = reader(d.path());
    let contacts = r.contacts(&ListQuery::default()).unwrap();
    assert_eq!(contacts.items[0].label, "Committed WAL");
    let after: Vec<_> = files
        .iter()
        .map(fs::read)
        .collect::<std::io::Result<_>>()
        .unwrap();
    assert_eq!(before, after);
}
#[test]
fn lossless_raw_fields_and_bounded_compression() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    let t = format!("Msg_{:x}", Md5::digest(b"peer"));
    let encoded = zstd::stream::encode_all("Hello 🙂".as_bytes(), 3).unwrap();
    c.execute(
        &format!("UPDATE {t} SET message_content=?1,WCDB_CT_message_content=4 WHERE local_id=3"),
        [encoded],
    )
    .unwrap();
    c.execute_batch(&format!(
        "UPDATE {t} SET source=CAST(X'FFFE' AS TEXT) WHERE local_id=2;"
    ))
    .unwrap();
    let r = reader(d.path());
    let p = r
        .messages(&MessageQuery {
            chat: Some("peer".into()),
            ..Default::default()
        })
        .unwrap();
    let compressed = p
        .items
        .iter()
        .find(|m| m.id.database.ends_with("message_0.db") && m.id.local_id == "3")
        .unwrap();
    assert_eq!(compressed.content.text.as_deref(), Some("Hello 🙂"));
    assert_eq!(compressed.content.state, DecodeState::Zstd);
    let invalid = p
        .items
        .iter()
        .find(|m| m.id.database.ends_with("message_0.db") && m.id.local_id == "2")
        .unwrap();
    assert_eq!(invalid.source.state, DecodeState::InvalidUtf8);
    assert!(matches!(
        invalid.raw_fields.get("source"),
        Some(SqlValue::TextBytes(_))
    ));
}
#[test]
fn expansion_bomb_is_reported_without_losing_original() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    let t = format!("Msg_{:x}", Md5::digest(b"peer"));
    let encoded = zstd::stream::encode_all(vec![b'x'; 128 * 1024].as_slice(), 3).unwrap();
    c.execute(
        &format!("UPDATE {t} SET message_content=?1,WCDB_CT_message_content=4 WHERE local_id=3"),
        [encoded],
    )
    .unwrap();
    let r = ProfileReader::open(
        ProfileLocation::new(d.path().join("account")).unwrap(),
        KeyFile::empty("account"),
        ReadOptions {
            max_blob_bytes: 8192,
            ..options()
        },
    )
    .unwrap();
    let p = r.messages(&MessageQuery::default()).unwrap();
    let m = p
        .items
        .iter()
        .find(|m| m.id.database.ends_with("message_0.db") && m.id.local_id == "3")
        .unwrap();
    assert_eq!(m.content.state, DecodeState::InvalidCompressedData);
    assert!(m.content.text.is_none());
    assert!(matches!(
        m.raw_fields.get("message_content"),
        Some(SqlValue::Blob(_))
    ));
}
#[test]
fn schema_fingerprints_detect_drift_and_never_authorize_generic_writes() {
    let d = fixture();
    let a = reader(d.path());
    let before = a
        .schemas()
        .iter()
        .find(|s| s.database.ends_with("contact.db"))
        .unwrap();
    assert_eq!(before.user_version, 0);
    assert!(matches!(
        before.require_writable(),
        Err(ProfileError::WritesUnsupported)
    ));
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute_batch("ALTER TABLE contact ADD COLUMN future_field TEXT;")
        .unwrap();
    let b = reader(d.path());
    let after = b
        .schemas()
        .iter()
        .find(|s| s.database.ends_with("contact.db"))
        .unwrap();
    assert_ne!(before.fingerprint, after.fingerprint);
    assert!(after.supports("contacts"));
    assert!(!after.writes_supported);
}
#[cfg(unix)]
#[test]
fn refuses_source_symlink_and_world_readable_keys() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let d = fixture();
    symlink(
        "contact.db",
        d.path().join("account/db_storage/contact/alias.db"),
    )
    .unwrap();
    assert!(matches!(
        ProfileReader::open(
            ProfileLocation::new(d.path().join("account")).unwrap(),
            KeyFile::empty("account"),
            options()
        ),
        Err(ProfileError::UnsupportedFile)
    ));
    let p = d.path().join("keys.json");
    fs::write(&p, b"{}").unwrap();
    fs::set_permissions(&p, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(
        KeyFile::load(p),
        Err(ProfileError::InsecureKeysFile)
    ));
}
#[test]
fn key_file_is_versioned_account_bound_private_and_redacted() {
    let d = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(d.path(), fs::Permissions::from_mode(0o700)).unwrap();
    }
    let mut key = KeyFile::empty("account");
    key.databases.insert(
        "message/message_0.db".into(),
        DatabaseKey::new("message/message_0.db".into(), [3u8; 16], [7u8; 32]).unwrap(),
    );
    key.image_dat = Some(ImageDatKey::new([9u8; 16], 0xab));
    let p = d.path().join("keys.json");
    key.write_new(&p).unwrap();
    assert!(key.write_new(&p).is_err());
    let parsed = KeyFile::load(&p).unwrap();
    assert_eq!(parsed.account_binding, "account");
    let debug = format!("{parsed:?}");
    assert!(debug.contains("REDACTED"));
    assert!(!debug.contains(&STANDARD.encode([7u8; 32])));
    let mut json: serde_json::Value = serde_json::from_slice(&fs::read(&p).unwrap()).unwrap();
    json["schemaVersion"] = 2.into();
    assert!(matches!(
        KeyFile::from_json(&serde_json::to_vec(&json).unwrap()),
        Err(ProfileError::InvalidKeysFile)
    ));
}
#[test]
fn sqlcipher_real_key_open_and_wrong_salt_fail_closed() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("account/db_storage/contact");
    fs::create_dir_all(&root).unwrap();
    let p = root.join("contact.db");
    let raw = [0x42u8; 32];
    let c = Connection::open(&p).unwrap();
    c.execute_batch(&format!("PRAGMA key=\"x'{}'\"; PRAGMA cipher_compatibility=4; CREATE TABLE contact(id INTEGER PRIMARY KEY,username TEXT,nick_name TEXT,remark TEXT,alias TEXT,local_type INTEGER); INSERT INTO contact VALUES(1,'peer','Name','','',1);",hex::encode(raw))).unwrap();
    drop(c);
    let file = fs::read(&p).unwrap();
    assert_ne!(&file[..16], b"SQLite format 3\0");
    let salt: [u8; 16] = file[..16].try_into().unwrap();
    let mut keys = KeyFile::empty("account");
    keys.databases.insert(
        "contact/contact.db".into(),
        DatabaseKey::new("contact/contact.db".into(), salt, raw).unwrap(),
    );
    let loc = ProfileLocation::new(d.path().join("account")).unwrap();
    let r = ProfileReader::open(
        loc.clone(),
        keys,
        ReadOptions {
            stopped_or_consistent_snapshot: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(r.contacts(&ListQuery::default()).unwrap().items.len(), 1);
    let mut keys = KeyFile::empty("account");
    keys.databases.insert(
        "contact/contact.db".into(),
        DatabaseKey::new("contact/contact.db".into(), [0u8; 16], raw).unwrap(),
    );
    let r = ProfileReader::open(
        loc,
        keys,
        ReadOptions {
            stopped_or_consistent_snapshot: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(r.inventory()[0].state, DatabaseState::KeyMismatch);
    assert!(matches!(
        r.contacts(&ListQuery::default()),
        Err(ProfileError::KeyMismatch(_))
    ));
}
#[test]
fn dat_round_trips_boundaries_and_preserves_layout() {
    let key = ImageDatKey::new([0x31; 16], 0x6d);
    for size in [1024, 1025, 1040, 65536, 1024 * 1024 + 2000] {
        let plain: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        let encoded = encode_dat_v2(&plain, &key, None).unwrap();
        assert_eq!(encoded.len(), size + 31);
        let (decoded, layout) = decode_dat_v2(&encoded, &key).unwrap();
        assert_eq!(decoded, plain);
        assert_eq!(
            encode_dat_v2(&decoded, &key, Some(layout)).unwrap(),
            encoded
        );
    }
}
#[test]
fn dat_rejects_unsupported_and_malformed_partitions() {
    let key = ImageDatKey::new([0x31; 16], 0x6d);
    assert!(encode_dat_v2(&[0; 32], &key, None).is_err());
    let encoded = encode_dat_v2(&[0; 1024], &key, None).unwrap();
    for i in [0, 14] {
        let mut bad = encoded.clone();
        bad[i] ^= 1;
        assert!(decode_dat_v2(&bad, &key).is_err());
    }
    let mut bad = encoded.clone();
    bad[10..14].copy_from_slice(&1024u32.to_le_bytes());
    assert!(decode_dat_v2(&bad, &key).is_err());
    let mut bad = encoded;
    *bad.last_mut().unwrap() ^= 1;
    assert!(decode_dat_v2(&bad, &key).is_err());
}

fn writable_fixture() -> tempfile::TempDir {
    let d = fixture();
    fs::remove_file(d.path().join("account/db_storage/message/message_1.db")).unwrap();
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    let t = format!("Msg_{:x}", Md5::digest(b"peer"));
    for (suffix, cols) in [
        ("SERVERID", "server_id"),
        ("SORTSEQ", "sort_seq"),
        ("TYPE_SEQ", "local_type,sort_seq"),
        ("SENDERID", "real_sender_id"),
    ] {
        c.execute_batch(&format!("CREATE INDEX {t}_{suffix} ON {t}({cols});"))
            .unwrap();
    }
    let c = Connection::open(d.path().join("account/db_storage/session/session.db")).unwrap();
    c.execute_batch("DROP TABLE SessionTable; CREATE TABLE SessionTable(username TEXT PRIMARY KEY,type INTEGER,unread_count INTEGER,unread_first_msg_srv_id INTEGER,unread_first_pat_msg_local_id INTEGER,unread_first_pat_msg_sort_seq INTEGER,is_hidden INTEGER,summary TEXT,draft TEXT,status INTEGER,last_timestamp INTEGER,sort_timestamp INTEGER,last_clear_unread_timestamp INTEGER,last_msg_locald_id INTEGER,last_msg_type INTEGER,last_msg_sub_type INTEGER,last_msg_sender TEXT,last_sender_display_name TEXT,last_msg_ext_type INTEGER);
 CREATE TABLE Name2Id(user_name TEXT PRIMARY KEY); INSERT INTO Name2Id VALUES('peer');
 CREATE TABLE SessionUnreadListTable_1(username_id INTEGER,server_id INTEGER,local_id INTEGER,create_time INTEGER, CONSTRAINT _NameId_ServerId PRIMARY KEY(username_id,server_id));
 INSERT INTO SessionTable VALUES('peer',1,0,0,0,0,0,'Before','Keep draft',7,100,100,99,3,1,0,'','',0);").unwrap();
    d
}
fn incoming() -> IncomingText {
    IncomingText {
        peer: "peer".into(),
        own_username: "self".into(),
        server_message_id: "18446744073709551500".into(),
        server_sequence: 12,
        create_time: 101,
        content: "New incoming 🙂".into(),
        source_xml: "<msgsource/>".into(),
        unread: true,
    }
}
fn write_options() -> WriteOptions {
    WriteOptions {
        exclusive_ownership_confirmed: true,
        allow_plaintext: true,
        durable_intent_id: "synthetic-durable-intent".into(),
    }
}
#[test]
fn narrow_text_writer_allocates_preserves_and_retries_without_duplicates() {
    let d = writable_fixture();
    let loc = ProfileLocation::new(d.path().join("account")).unwrap();
    let keys = KeyFile::empty("account");
    let a = apply_incoming_text(&loc, &keys, &incoming(), &write_options()).unwrap();
    assert!(a.message_inserted && a.session_projected);
    assert_eq!(a.source_id.local_id, "4");
    assert!(!a.cross_database_atomic);
    let b = apply_incoming_text(&loc, &keys, &incoming(), &write_options()).unwrap();
    assert!(!b.message_inserted);
    assert_eq!(a.source_id, b.source_id);
    let c = Connection::open(d.path().join("account/db_storage/session/session.db")).unwrap();
    let row=c.query_row("SELECT unread_count,draft,status,last_clear_unread_timestamp,unread_first_msg_srv_id FROM SessionTable WHERE username='peer'",[],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,i64>(2)?,r.get::<_,i64>(3)?,r.get::<_,i64>(4)?))).unwrap();
    assert_eq!(row, (1, "Keep draft".into(), 7, 99, -116));
    let count: i64 = c
        .query_row("SELECT count(*) FROM SessionUnreadListTable_1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 1);
    let r = reader(d.path());
    let messages = r.messages(&MessageQuery::default()).unwrap();
    let new = messages
        .items
        .iter()
        .find(|m| m.id.local_id == "4")
        .unwrap();
    assert_eq!(new.content.text.as_deref(), Some("New incoming 🙂"));
    assert_eq!(new.source.text.as_deref(), Some("<msgsource/>"));
    assert_eq!(new.source.state, DecodeState::Zstd);
}
#[test]
fn narrow_writer_recovers_message_commit_before_session_projection() {
    let d = writable_fixture();
    let loc = ProfileLocation::new(d.path().join("account")).unwrap();
    let keys = KeyFile::empty("account");
    apply_incoming_text(&loc, &keys, &incoming(), &write_options()).unwrap();
    // Recreate the exact state at the separate message/session transaction boundary.
    let c = Connection::open(d.path().join("account/db_storage/session/session.db")).unwrap();
    c.execute_batch("DELETE FROM SessionUnreadListTable_1; UPDATE SessionTable SET unread_count=0,unread_first_msg_srv_id=0,summary='Before',last_timestamp=100,sort_timestamp=100,last_msg_locald_id=3;").unwrap();
    let a = apply_incoming_text(&loc, &keys, &incoming(), &write_options()).unwrap();
    assert!(!a.message_inserted && a.session_projected);
    let count: i64 = c
        .query_row("SELECT unread_count FROM SessionTable", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
}
#[test]
fn narrow_writer_refuses_collision_schema_drift_groups_and_uncertain_ownership() {
    let d = writable_fixture();
    let loc = ProfileLocation::new(d.path().join("account")).unwrap();
    let keys = KeyFile::empty("account");
    let mut input = incoming();
    input.peer = "room@chatroom".into();
    assert!(matches!(
        apply_incoming_text(&loc, &keys, &input, &write_options()),
        Err(ProfileError::WritesUnsupported)
    ));
    let mut opts = write_options();
    opts.exclusive_ownership_confirmed = false;
    assert!(matches!(
        apply_incoming_text(&loc, &keys, &incoming(), &opts),
        Err(ProfileError::SnapshotRequired)
    ));
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    let t = format!("Msg_{:x}", Md5::digest(b"peer"));
    c.execute(
        &format!("UPDATE {t} SET sort_seq=101000 WHERE local_id=3"),
        [],
    )
    .unwrap();
    assert!(matches!(
        apply_incoming_text(&loc, &keys, &incoming(), &write_options()),
        Err(ProfileError::WritesUnsupported)
    ));
    c.execute(
        &format!("UPDATE {t} SET sort_seq=1003 WHERE local_id=3"),
        [],
    )
    .unwrap();
    c.execute_batch(&format!("ALTER TABLE {t} ADD COLUMN future_column TEXT;"))
        .unwrap();
    assert!(matches!(
        apply_incoming_text(&loc, &keys, &incoming(), &write_options()),
        Err(ProfileError::UnsupportedSchema(_))
    ));
}
#[test]
fn projection_retry_never_resurrects_an_officially_read_message() {
    let d = writable_fixture();
    let loc = ProfileLocation::new(d.path().join("account")).unwrap();
    let keys = KeyFile::empty("account");
    apply_incoming_text(&loc, &keys, &incoming(), &write_options()).unwrap();
    let c = Connection::open(d.path().join("account/db_storage/session/session.db")).unwrap();
    c.execute_batch("DELETE FROM SessionUnreadListTable_1; UPDATE SessionTable SET unread_count=0,unread_first_msg_srv_id=0,last_clear_unread_timestamp=102;").unwrap();
    let a = apply_incoming_text(&loc, &keys, &incoming(), &write_options()).unwrap();
    assert!(!a.message_inserted);
    let count: i64 = c
        .query_row("SELECT unread_count FROM SessionTable", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);
}
#[test]
fn exact_read_projection_preserves_other_arrivals_and_counter_discrepancies() {
    let d = writable_fixture();
    let loc = ProfileLocation::new(d.path().join("account")).unwrap();
    let keys = KeyFile::empty("account");
    let first = apply_incoming_text(&loc, &keys, &incoming(), &write_options()).unwrap();
    let mut second = incoming();
    second.server_message_id = "123456".into();
    second.create_time = 102;
    let second = apply_incoming_text(&loc, &keys, &second, &write_options()).unwrap();
    let result = mark_read_messages(
        &loc,
        &keys,
        "peer",
        std::slice::from_ref(&first.source_id),
        &write_options(),
    )
    .unwrap();
    assert_eq!(
        (
            result.removed_unread_rows,
            result.unread_count_before,
            result.unread_count_after
        ),
        (1, 2, 1)
    );
    let retry =
        mark_read_messages(&loc, &keys, "peer", &[first.source_id], &write_options()).unwrap();
    assert_eq!(retry.removed_unread_rows, 0);
    let c = Connection::open(d.path().join("account/db_storage/session/session.db")).unwrap();
    let remaining: i64 = c
        .query_row("SELECT server_id FROM SessionUnreadListTable_1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(remaining, 123456);
    // Preserve a pre-existing count/list exception instead of converting list size
    // into unread_count or treating every row as unprocessed model input.
    c.execute_batch("UPDATE SessionTable SET unread_count=0,unread_first_msg_srv_id=0;")
        .unwrap();
    let result =
        mark_read_messages(&loc, &keys, "peer", &[second.source_id], &write_options()).unwrap();
    assert_eq!(
        (result.unread_count_before, result.unread_count_after),
        (0, 0)
    );
}
#[test]
fn cached_image_requires_unique_binding_and_original_content_proof() {
    let d = fixture();
    let key = ImageDatKey::new([0x51; 16], 0x3b);
    let mut png = std::io::Cursor::new(Vec::new());
    let im = image::DynamicImage::new_rgb8(32, 32);
    im.write_to(&mut png, image::ImageFormat::Png).unwrap();
    let mut bytes = png.into_inner();
    while bytes.len() < 1024 {
        bytes.push(0);
    }
    let hash = format!("{:x}", Md5::digest(&bytes));
    let base = "0123456789abcdef0123456789abcdef";
    let c = Connection::open(d.path().join("account/db_storage/message/message_0.db")).unwrap();
    let table = format!("Msg_{:x}", Md5::digest(b"peer"));
    c.execute(
        &format!("UPDATE {table} SET local_type=3,message_content=?1 WHERE local_id=3"),
        [format!("<msg><img md5=\"{hash}\"/></msg>")],
    )
    .unwrap();
    fs::create_dir_all(d.path().join("account/db_storage/hardlink")).unwrap();
    let h = Connection::open(d.path().join("account/db_storage/hardlink/hardlink.db")).unwrap();
    h.execute_batch("CREATE TABLE dir2id(username TEXT PRIMARY KEY);CREATE TABLE image_hardlink_info_v4(md5 TEXT,file_name TEXT,dir1 INTEGER,dir2 INTEGER);INSERT INTO dir2id VALUES('dirone'),('dirtwo');").unwrap();
    h.execute(
        "INSERT INTO image_hardlink_info_v4 VALUES(?1,?2,1,2)",
        params![hash, format!("{base}_h.dat")],
    )
    .unwrap();
    let images = d.path().join("account/msg/attach/dirone/dirtwo/Img");
    fs::create_dir_all(&images).unwrap();
    fs::write(
        images.join(format!("{base}_h.dat")),
        encode_dat_v2(&bytes, &key, None).unwrap(),
    )
    .unwrap();
    let mut keys = KeyFile::empty("account");
    keys.image_dat = Some(key);
    let r = ProfileReader::open(
        ProfileLocation::new(d.path().join("account")).unwrap(),
        keys,
        options(),
    )
    .unwrap();
    let id = SourceMessageId {
        database: "message/message_0.db".into(),
        table,
        local_id: "3".into(),
    };
    let got = r.cached_image(&id, ImageQuality::Original).unwrap();
    assert_eq!(got.media.bytes, bytes);
    assert_eq!(got.quality, VerifiedImageQuality::Original);
    assert_eq!((got.width, got.height), (32, 32));
    assert!(matches!(
        r.cached_image(&id, ImageQuality::Standard),
        Err(ProfileError::ImageQualityUnavailable)
    ));
}
#[test]
fn cache_key_export_is_offline_account_scoped_and_never_initializes_agent_database() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("account/db_storage/contact");
    fs::create_dir_all(&root).unwrap();
    let path = root.join("contact.db");
    let raw = [0x45u8; 32];
    let c = Connection::open(&path).unwrap();
    c.execute_batch(&format!("PRAGMA key=\"x'{}'\"; PRAGMA cipher_compatibility=4; CREATE TABLE contact(id INTEGER PRIMARY KEY,username TEXT,nick_name TEXT,remark TEXT,alias TEXT,local_type INTEGER); INSERT INTO contact VALUES(1,'peer','Name','','',1);",hex::encode(raw))).unwrap();
    drop(c);
    let agent = d.path().join("agent.db");
    let c = Connection::open(&agent).unwrap();
    c.execute_batch("PRAGMA key='synthetic-agent-passphrase'; CREATE TABLE wechat_keys(session_id TEXT,account_dir TEXT,db_name TEXT,hex_key TEXT,verified_at TEXT);").unwrap();
    c.execute(
        "INSERT INTO wechat_keys VALUES('session','account','contact.db',?1,'synthetic')",
        [hex::encode(raw)],
    )
    .unwrap();
    drop(c);
    let before = fs::read(&agent).unwrap();
    let loc = ProfileLocation::new(d.path().join("account")).unwrap();
    let keys = keys_from_agent_cache(
        loc.clone(),
        &agent,
        b"synthetic-agent-passphrase",
        None,
        ReadOptions {
            stopped_or_consistent_snapshot: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(keys.databases.len(), 1);
    assert_eq!(before, fs::read(&agent).unwrap());
    assert!(keys_from_agent_cache(
        loc,
        &agent,
        b"wrong-passphrase",
        None,
        ReadOptions {
            stopped_or_consistent_snapshot: true,
            ..Default::default()
        }
    )
    .is_err());
    assert_eq!(before, fs::read(&agent).unwrap());
}
#[test]
fn malformed_room_protobuf_fails_without_false_membership() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute_batch("UPDATE chat_room SET ext_buffer=X'0AFF' WHERE id=3;")
        .unwrap();
    let r = reader(d.path());
    assert!(matches!(
        r.group_members("room@chatroom", &ListQuery::default()),
        Err(ProfileError::InvalidMetadata)
    ));
}
#[test]
fn without_rowid_schema_primary_key_index_is_supported_read_only() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute_batch(
        "CREATE TABLE unknown_without_rowid(key TEXT PRIMARY KEY,value BLOB) WITHOUT ROWID;",
    )
    .unwrap();
    let r = reader(d.path());
    assert!(r
        .schemas()
        .iter()
        .any(|s| s.tables.iter().any(|t| t.name == "unknown_without_rowid")));
    assert_eq!(r.contacts(&ListQuery::default()).unwrap().items.len(), 3);
}
#[test]
fn direct_message_lookup_retains_database_namespace_and_checks_ids() {
    let d = fixture();
    let r = reader(d.path());
    let id = SourceMessageId {
        database: "message/message_1.db".into(),
        table: format!("Msg_{:x}", Md5::digest(b"peer")),
        local_id: "1".into(),
    };
    let m = r.message(&id, Some("self")).unwrap();
    assert_eq!(m.id, id);
    assert_eq!(m.sender.as_deref(), Some("peer"));
    assert_eq!(m.peer.as_deref(), Some("peer"));
    assert_eq!(m.server_message_id.as_deref(), Some("18446744073709551615"));
    let bad = SourceMessageId {
        local_id: "01".into(),
        ..id
    };
    assert!(matches!(
        r.message(&bad, None),
        Err(ProfileError::InvalidQuery)
    ));
}
#[test]
fn supplied_account_password_derives_each_file_salt_and_exports_no_password() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("account/db_storage/contact");
    fs::create_dir_all(&root).unwrap();
    let password = [0x23u8; 32];
    let salt = [0x71u8; 16];
    let mut raw = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha512>(&password, &salt, 256000, &mut raw);
    let c = Connection::open(root.join("contact.db")).unwrap();
    c.execute_batch(&format!("PRAGMA key=\"x'{}'\"; PRAGMA cipher_compatibility=4; PRAGMA cipher_salt=\"x'{}'\"; CREATE TABLE contact(id INTEGER PRIMARY KEY,username TEXT,nick_name TEXT,remark TEXT,alias TEXT,local_type INTEGER); INSERT INTO contact VALUES(1,'peer','Name','','',1);",hex::encode(raw),hex::encode(salt))).unwrap();
    drop(c);
    assert_eq!(&fs::read(root.join("contact.db")).unwrap()[..16], salt);
    let location = ProfileLocation::new(d.path().join("account")).unwrap();
    let keys = keys_from_password(
        location.clone(),
        &password,
        ReadOptions {
            stopped_or_consistent_snapshot: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(keys.databases.len(), 1);
    let r = ProfileReader::open(
        location,
        keys,
        ReadOptions {
            stopped_or_consistent_snapshot: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(r.contacts(&ListQuery::default()).unwrap().items.len(), 1);
}
#[test]
fn non_finite_sqlite_real_is_retained_as_a_typed_string() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute_batch("ALTER TABLE contact ADD COLUMN extra_real REAL;UPDATE contact SET extra_real=1e999 WHERE id=2;").unwrap();
    let r = reader(d.path());
    let p = r.contacts(&ListQuery::default()).unwrap();
    let contact = p.items.iter().find(|v| v.username == "peer").unwrap();
    assert_eq!(
        contact.raw_fields.get("extra_real"),
        Some(&SqlValue::Real("inf".into()))
    );
    let encoded = serde_json::to_value(contact).unwrap();
    assert_eq!(encoded["rawFields"]["extra_real"]["value"], "inf");
}
#[test]
fn voice_payload_uses_media_shard_names_and_avatar_requires_no_dat_key() {
    let d = fixture();
    let m = Connection::open(d.path().join("account/db_storage/message/media_2.db")).unwrap();
    m.execute_batch("CREATE TABLE Name2Id(user_name TEXT PRIMARY KEY);INSERT INTO Name2Id VALUES('other'),('peer');CREATE TABLE VoiceInfo(chat_name_id INTEGER,create_time INTEGER,local_id INTEGER,svr_id INTEGER,voice_data BLOB,data_index TEXT DEFAULT '0');INSERT INTO VoiceInfo VALUES(2,100,3,-1,X'02232153494C4B', '0');").unwrap();
    fs::create_dir_all(d.path().join("account/db_storage/head_image")).unwrap();
    let h = Connection::open(d.path().join("account/db_storage/head_image/head_image.db")).unwrap();
    h.execute_batch("CREATE TABLE head_image(username TEXT PRIMARY KEY,md5 TEXT,image_buffer BLOB,update_time INTEGER);").unwrap();
    let mut image = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 2)
        .write_to(&mut image, image::ImageFormat::Png)
        .unwrap();
    let png = image.into_inner();
    h.execute(
        "INSERT INTO head_image VALUES('peer','url-cache-identity',?1,100)",
        [&png],
    )
    .unwrap();
    let r = reader(d.path());
    let voice = r
        .cached_voice(
            "message/media_2.db",
            "peer",
            "3",
            Some("18446744073709551615"),
        )
        .unwrap();
    assert_eq!(voice.bytes, b"\x02#!SILK");
    assert_eq!(voice.media_type, "application/octet-stream");
    assert!(matches!(
        r.cached_voice("message/media_2.db", "other", "3", None),
        Err(ProfileError::NotCached)
    ));
    let avatar = r.avatar("peer").unwrap();
    assert_eq!(avatar.bytes, png);
    assert_eq!(avatar.media_type, "image/png");
}

#[test]
fn selected_message_ids_keep_shard_namespaces_and_skip_only_missing_rows() {
    let d = fixture();
    let r = reader(d.path());
    let messages = r.messages(&MessageQuery::default()).unwrap().items;
    let selected: Vec<_> = messages
        .iter()
        .filter(|m| m.id.local_id == "2")
        .map(|m| m.id.clone())
        .collect();
    assert_eq!(selected.len(), 2);
    let mut missing = selected[0].clone();
    missing.local_id = "999".into();
    let mut ids = selected.clone();
    ids.push(missing);
    let got = r.messages_by_ids(&ids, Some("self")).unwrap();
    assert_eq!(got.len(), 2);
    for message in got {
        let expected = r.message(&message.id, Some("self")).unwrap();
        assert_eq!(
            serde_json::to_value(message).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }
    assert!(matches!(
        r.messages_by_ids(&vec![selected[0].clone(); 201], None),
        Err(ProfileError::InvalidQuery)
    ));
}

#[test]
fn contact_and_member_search_preserves_non_ascii_exact_case_and_cross_field_terms() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute(
        "UPDATE contact SET nick_name=?1,remark=?2,alias=?3 WHERE username='peer'",
        params!["ÉLODIE", "Team ONE", "synthetic_alias"],
    )
    .unwrap();
    drop(c);
    let r = reader(d.path());
    for search in ["TEAM peer", "peer one", "ÉLODIE", "élodie team peer"] {
        let q = ListQuery {
            search: Some(search.into()),
            ..Default::default()
        };
        assert_eq!(r.contacts(&q).unwrap().items.len(), 1, "contacts: {search}");
        assert_eq!(
            r.group_members("room@chatroom", &q).unwrap().items.len(),
            1,
            "members: {search}"
        );
    }
}

#[test]
fn multi_term_profile_search_keeps_pagination_and_literal_matching() {
    let d = fixture();
    let c = Connection::open(d.path().join("account/db_storage/contact/contact.db")).unwrap();
    c.execute_batch("UPDATE contact SET nick_name='ÉLODIE 星',remark='Team ONE 100%',alias='shared_alias' WHERE username='peer'; INSERT INTO contact VALUES(4,'peer_b','Élodie 星','Team ONE','shared_alias',1); INSERT INTO chatroom_member VALUES(3,4); UPDATE chat_room SET ext_buffer=NULL;").unwrap();
    drop(c);
    let r = reader(d.path());
    let query = ListQuery {
        limit: Some(1),
        search: Some("team ÉLODIE 星".into()),
        ..Default::default()
    };
    let first = r.contacts(&query).unwrap();
    assert_eq!(first.items[0].username, "peer");
    let next = ListQuery {
        cursor: first.next_cursor.clone(),
        ..query.clone()
    };
    let second = r.contacts(&next).unwrap();
    assert_eq!(second.items[0].username, "peer_b");
    assert!(second.next_cursor.is_none());
    let different = ListQuery {
        search: Some("other".into()),
        ..next
    };
    assert!(matches!(
        r.contacts(&different),
        Err(ProfileError::InvalidCursor)
    ));
    let first = r.group_members("room@chatroom", &query).unwrap();
    assert_eq!(first.items[0].username, "peer");
    let second = r
        .group_members(
            "room@chatroom",
            &ListQuery {
                cursor: first.next_cursor,
                ..query
            },
        )
        .unwrap();
    assert_eq!(second.items[0].username, "peer_b");
    assert!(second.next_cursor.is_none());
    for search in ["peer shared_alias", "100%", "  Élodie   ONE  "] {
        let found = r
            .contacts(&ListQuery {
                search: Some(search.into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(found.items.len(), if search == "100%" { 1 } else { 2 });
    }
    assert!(r
        .contacts(&ListQuery {
            search: Some("' OR 1=1 --".into()),
            ..Default::default()
        })
        .unwrap()
        .items
        .is_empty());
}

/// `label_of` must answer one name the way the whole map would, and must see a
/// scan performed by `ensure_labels` rather than reading a stale or empty cache.
#[test]
fn label_of_matches_the_map_and_sees_an_earlier_ensure() {
    let d = fixture();
    let r = reader(d.path());
    r.ensure_labels().unwrap();
    for (name, expected) in [("peer", "Work"), ("self", "Me"), ("room@chatroom", "Room")] {
        assert_eq!(
            r.label_of(name).as_deref(),
            Some(expected),
            "{name} must resolve like the full map does"
        );
    }
    assert_eq!(r.label_of("nobody"), None);
    // Agrees with the map for every key it holds.
    let all = r.labels().unwrap();
    for (name, label) in all.iter() {
        assert_eq!(r.label_of(name).as_deref(), Some(label.as_str()));
    }
}

/// Reading the same contact labels twice must scan the table once. Without the
/// generation-keyed cache this asserts scan == 2, so it fails if the cache is
/// removed rather than only if it is wrong.
#[test]
fn repeated_label_reads_scan_contact_once_per_generation() {
    let _counters = counter_test_guard();
    use std::sync::atomic::Ordering;
    let d = fixture();
    let r = reader(d.path());
    let before_scan = wechat_profile::LABELS_SCAN.load(Ordering::Relaxed);
    let before_hit = wechat_profile::LABELS_HIT.load(Ordering::Relaxed);

    let first = r.labels().unwrap();
    let second = r.labels().unwrap();
    let third = r.labels().unwrap();

    assert_eq!(first, second);
    assert_eq!(second, third);
    let scans = wechat_profile::LABELS_SCAN.load(Ordering::Relaxed) - before_scan;
    let hits = wechat_profile::LABELS_HIT.load(Ordering::Relaxed) - before_hit;
    assert_eq!(scans, 1, "three reads must scan once, not {scans} times");
    assert_eq!(hits, 2, "the two later reads must come from the cache");
}

/// The batched lookup must agree row-for-row with the single-row form, and a
/// name the snapshot does not hold must be absent rather than an error — the
/// caller treats that exactly like the single-row `NotCached`.
#[test]
fn batched_contact_lookup_matches_single_row_reads() {
    let d = fixture();
    let r = reader(d.path());
    let wanted: Vec<String> = vec!["peer".into(), "room@chatroom".into(), "self".into()];

    let batch = r.contacts_by_usernames(&wanted).unwrap();
    assert_eq!(batch.len(), 3);
    for name in &wanted {
        let single = r.contact(name).unwrap();
        let from_batch = batch.get(name).expect("batch must carry every present name");
        assert_eq!(single.username, from_batch.username);
        assert_eq!(single.nickname, from_batch.nickname);
        assert_eq!(single.remark, from_batch.remark);
        assert_eq!(single.alias, from_batch.alias);
        assert_eq!(single.local_type, from_batch.local_type);
        assert_eq!(single.local_id, from_batch.local_id);
        // Raw fields carry flags and buffers that callers read directly.
        assert_eq!(single.raw_fields, from_batch.raw_fields);
    }

    // A missing name is omitted, and the empty request stays empty.
    let with_missing = r
        .contacts_by_usernames(&["peer".into(), "absent-user".into()])
        .unwrap();
    assert_eq!(with_missing.len(), 1);
    assert!(with_missing.contains_key("peer"));
    assert!(r.contacts_by_usernames(&[]).unwrap().is_empty());
}
