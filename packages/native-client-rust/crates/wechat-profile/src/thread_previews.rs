use super::*;

/// How many member ids a room's short seek reads. More than the four faces are
/// wanted because two member ids can resolve to the same name; the caller
/// collapses duplicates and falls back to the precise pass when the short seek
/// could not produce four distinct names.
const ROSTER_HEAD_LIMIT: usize = 8;

/// The most names a room ever shows as avatar faces.
const ROSTER_FACES: usize = 4;

/// How many rooms one generation keeps cached. A user who has opened a few
/// hundred chats should still hit; past the bound the table starts over rather
/// than evicting one entry at a time, and a fresh read is merely slower.
const ROSTER_CACHE_LIMIT: usize = 4096;

struct PreviewRoom {
    name: String,
    displays: BTreeMap<String, Option<String>>,
    /// The members that become the avatar faces, in the order the roster query
    /// returns them. A name that two member rows resolve to appears once.
    first: Vec<String>,
    /// Distinct member names, filled only for rooms the precise pass re-reads.
    /// Hashed rather than sorted: only `len` and `insert` are ever asked.
    seen: HashSet<String>,
    valid: bool,
}

impl ProfileReader {
    /// Read the saved pin bit for ordinary contacts and active groups in one
    /// query. Incomplete identities and unsupported built-in peers stay unknown.
    pub fn thread_pinned(&self, threads: &[String]) -> Result<BTreeMap<String, Option<bool>>> {
        if threads.len() > 200 {
            return Err(ProfileError::InvalidQuery);
        }
        if threads.is_empty() {
            return Ok(BTreeMap::new());
        }
        for thread in threads {
            validate_name(thread)?;
        }
        let c = self.snapshot.open(self.role("contact.db", "contacts")?)?;
        #[cfg(test)]
        super::batch_lookup_tests::record_batch_query();
        let placeholders = vec!["?"; threads.len()].join(",");
        let mut statement = c.prepare(&format!(
            "SELECT username,flag,local_type,delete_flag,is_in_chat_room FROM contact WHERE username IN ({placeholders})"
        ))?;
        let rows = statement.query_map(rusqlite::params_from_iter(threads), raw)?;
        let mut pinned = BTreeMap::new();
        for row in rows {
            let fields = row?;
            let name = text(&fields, "username").ok_or(ProfileError::InvalidMetadata)?;
            let flag = num(&fields, "flag").and_then(|flag| u32::try_from(flag).ok());
            let ordinary = if name.ends_with("@chatroom") {
                num(&fields, "local_type") == Some(2)
                    && num(&fields, "is_in_chat_room") == Some(1)
                    && flag.is_some_and(|flag| flag & 2 != 0)
            } else {
                !name.contains('@')
                    && name != "filehelper"
                    && !name.starts_with("weixin")
                    && !name.starts_with("gh_")
                    && ![
                        "brandsessionholder",
                        "brandservicesessionholder",
                        "qmessage",
                        "medianote",
                        "qqsync",
                        "lbsapp",
                        "shakeapp",
                        "floatbottle",
                        "masssendapp",
                        "appbrandcustomerservicemsg",
                        "service_officialaccounts",
                        "notifymessage",
                        "notification_messages",
                    ]
                    .contains(&name.as_str())
                    && num(&fields, "local_type") == Some(1)
                    && flag.is_some_and(|flag| flag & 1 != 0)
            };
            let value = (ordinary && contact_not_deleted(&fields))
                .then(|| flag.map(|flag| flag & 0x800 != 0))
                .flatten();
            pinned.insert(name, value);
        }
        Ok(pinned)
    }

    /// Derive notification preferences for a page without refreshing contacts.
    /// Direct contacts and groups use different official fields; incomplete
    /// identities and unexpected values remain unknown.
    pub fn thread_muted(&self, threads: &[String]) -> Result<BTreeMap<String, Option<bool>>> {
        if threads.len() > 200 {
            return Err(ProfileError::InvalidQuery);
        }
        if threads.is_empty() {
            return Ok(BTreeMap::new());
        }
        for thread in threads {
            validate_name(thread)?;
        }
        let c = self.snapshot.open(self.role("contact.db", "contacts")?)?;
        #[cfg(test)]
        super::batch_lookup_tests::record_batch_query();
        let placeholders = vec!["?"; threads.len()].join(",");
        let mut statement = c.prepare(&format!(
            "SELECT username,flag,chat_room_notify,local_type,delete_flag FROM contact WHERE username IN ({placeholders})"
        ))?;
        let rows = statement.query_map(rusqlite::params_from_iter(threads), raw)?;
        let mut muted = BTreeMap::new();
        for row in rows {
            let fields = row?;
            let name = text(&fields, "username").ok_or(ProfileError::InvalidMetadata)?;
            let value = if name.ends_with("@chatroom") {
                match num(&fields, "chat_room_notify") {
                    Some(0) => Some(true),
                    Some(1) => Some(false),
                    _ => None,
                }
            } else if num(&fields, "local_type") == Some(1) && contact_not_deleted(&fields) {
                num(&fields, "flag")
                    .and_then(|flag| u32::try_from(flag).ok())
                    .filter(|flag| flag & 1 != 0)
                    .map(|flag| flag & 0x200 != 0)
            } else {
                None
            };
            muted.insert(name, value);
        }
        Ok(muted)
    }

    /// Read avatar members for a page of groups with three batched queries.
    ///
    /// Only the first four names of each room become the avatar faces, so the
    /// roster reads a few member ids per room through the `(room_id, member_id)`
    /// index instead of joining every row. A page of 136 rooms holds ~20k member
    /// rows but needs only ~530 names, and joining `contact` for all 20k rows was
    /// 21–23ms of the stage's 30ms; the short seek plus one batched contact
    /// lookup measured 6.1–6.6ms.
    ///
    /// The membership check normally counts distinct `member_id`s against the
    /// room's official display list. That is not the same as counting distinct
    /// usernames — two member ids can resolve to one username — so a room whose
    /// count disagrees with its list is re-read by the precise query below, which
    /// collapses duplicate names and applies the per-name validation. A room
    /// whose member table and display list agree in size but hold different
    /// people is accepted: its avatar is shown rather than hidden.
    pub fn group_avatar_members(
        &self,
        rooms: &[String],
    ) -> Result<BTreeMap<String, Vec<GroupMember>>> {
        if rooms.len() > 200 {
            return Err(ProfileError::InvalidQuery);
        }
        if rooms.is_empty() {
            return Ok(BTreeMap::new());
        }
        for room in rooms {
            validate_name(room)?;
        }
        // The roster depends only on the snapshot, so a page that asks about the
        // same rooms within one generation reuses the answer. `thread_summaries`
        // calls this once per catalog page and every page re-asks about the same
        // ~200 rooms; on the real profile each of those calls cost 32ms.
        // `OwnedReaderCache` builds a fresh reader per request, so the cache lives
        // in the handle it shares rather than in this struct. Both keys matter:
        // the generation because a rebuilt snapshot must never be answered from
        // older bytes, and the room because consecutive pages share most rooms
        // while asking about a slightly different set.
        let generation = self.snapshot.generation.clone();
        let mut out: BTreeMap<String, Vec<GroupMember>> = BTreeMap::new();
        let mut missing: Vec<String> = Vec::new();
        if let Ok(cached) = self.shared_rosters.lock() {
            let table = cached.get(&generation);
            for room in rooms {
                match table.and_then(|t| t.get(room)) {
                    Some(members) => {
                        out.insert(room.clone(), members.clone());
                    }
                    None => missing.push(room.clone()),
                }
            }
        } else {
            missing.extend(rooms.iter().cloned());
        }
        if missing.is_empty() {
            AVATAR_ROSTER_HIT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(out);
        }
        AVATAR_ROSTER_SCAN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let fresh = self.read_group_avatar_members(&missing)?;
        if let Ok(mut cached) = self.shared_rosters.lock() {
            // A rebuilt snapshot invalidates everything at once; keeping other
            // generations would grow for the process' lifetime.
            if cached.len() > 1 || !cached.contains_key(&generation) {
                cached.retain(|g, _| *g == generation);
            }
            let table = cached.entry(generation).or_default();
            // Every room a user has opened would otherwise stay for the life of
            // the process. Past the bound the table starts over; a fresh read is
            // correct, only slower.
            if table.len() >= ROSTER_CACHE_LIMIT {
                table.clear();
            }
            // Only rooms the read actually returned are cached. A room the query
            // skipped is either absent from `chat_room` or failed its consistency
            // check; caching that as an empty roster would freeze a decision the
            // next read may no longer make — including for a room whose rows
            // changed, which must be re-judged on the new data.
            for (room, members) in fresh.iter() {
                table.insert(room.clone(), members.clone());
            }
        }
        // Merge the fresher half into the cached half. A room with no roster is
        // simply absent, which is exactly what an uncached read returns for it, so
        // the merged answer has the same shape either way.
        out.extend(fresh);
        Ok(out)
    }

    /// One uncached avatar roster read; `group_avatar_members` wraps this.
    fn read_group_avatar_members(
        &self,
        rooms: &[String],
    ) -> Result<BTreeMap<String, Vec<GroupMember>>> {
        let c = self.snapshot.open(self.role("contact.db", "groups")?)?;
        let placeholders = vec!["?"; rooms.len()].join(",");
        let mut statement = c.prepare(&format!(
            "SELECT id,username,ext_buffer FROM chat_room WHERE username IN ({placeholders})"
        ))?;
        let rows = statement.query_map(rusqlite::params_from_iter(rooms), |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<Vec<u8>>>(2)?,
            ))
        })?;
        let mut selected = BTreeMap::new();
        for row in rows {
            let (id, name, bytes) = row?;
            let Ok(displays) = room_displays(bytes.as_deref().unwrap_or_default()) else {
                continue;
            };
            selected.insert(
                id,
                PreviewRoom {
                    name,
                    displays,
                    first: Vec::new(),
                    seen: HashSet::new(),
                    valid: true,
                },
            );
        }
        if selected.is_empty() {
            return Ok(BTreeMap::new());
        }

        let ids: Vec<i64> = selected.keys().copied().collect();
        let members = self.roster_member_counts(&c, &ids)?;
        let heads = self.roster_heads(&c, &ids)?;

        // A room is counted by its distinct member ids. It falls back to the
        // precise pass when that number cannot equal the number of distinct
        // names, which is what the display list holds.
        let precise: BTreeSet<i64> = selected
            .iter()
            .filter(|(id, room)| {
                let count = members.get(id).copied().unwrap_or(0);
                !room.displays.is_empty() && room.displays.len() != count
            })
            .map(|(id, _)| *id)
            .collect();

        // One batched lookup resolves the names the short seeks found.
        let mut member_ids: Vec<i64> = Vec::new();
        for (id, _) in selected.iter() {
            if precise.contains(id) {
                continue;
            }
            if let Some(room_heads) = heads.get(id) {
                member_ids.extend(room_heads.iter().copied());
            }
        }
        // Every column the caller needs is read here, by member id. Reading it
        // again by username below measured 19–21ms of a 55ms call — the same
        // rows fetched twice — so the second lookup is gone. It stays equivalent
        // because a username names exactly one `contact` row (measured: zero
        // duplicates across the whole table), which makes the id lookup and the
        // name lookup return the same records.
        let mut contacts: BTreeMap<String, Contact> = BTreeMap::new();
        let mut by_member: BTreeMap<i64, String> = BTreeMap::new();
        if !member_ids.is_empty() {
            let placeholders = vec!["?"; member_ids.len()].join(",");
            let mut statement = c.prepare(&format!(
                "SELECT id,username,local_type,alias,remark,nick_name FROM contact WHERE id IN ({placeholders})"
            ))?;
            let rows = statement.query_map(rusqlite::params_from_iter(member_ids.iter()), raw)?;
            for row in rows {
                let value = contact(row?)?;
                if let Ok(id) = value.local_id.parse::<i64>() {
                    by_member.insert(id, value.username.clone());
                }
                contacts.insert(value.username.clone(), value);
            }
        }

        // Collect the faces from the short seek, collapsing duplicate names. A
        // room that could not yield four distinct names while holding more rows
        // than the seek read is handed to the precise pass.
        for (id, room) in selected.iter_mut() {
            if precise.contains(id) {
                continue;
            }
            let Some(room_heads) = heads.get(id) else {
                continue;
            };
            let mut seen = HashSet::new();
            let mut faces = Vec::new();
            for member in room_heads {
                let Some(name) = by_member.get(member) else {
                    continue;
                };
                if seen.insert(name.clone()) {
                    faces.push(name.clone());
                    if faces.len() == ROSTER_FACES {
                        break;
                    }
                }
            }
            // Four distinct names out of at most `ROSTER_HEAD_LIMIT` ids: only
            // five or more names shared across those ids could fall short, which
            // the whole-table probe found nowhere. A room that *is* short simply
            // reports the members it has.
            room.first = faces;
        }

        // The precise pass: every roster row of the rooms the short seek could
        // not vouch for, collapsing a name that two member rows share.
        if !precise.is_empty() {
            let picked: Vec<i64> = precise.iter().copied().collect();
            let placeholders = vec!["?"; picked.len()].join(",");
            let mut statement = c.prepare(&format!(
                "SELECT m.room_id,c.username FROM chatroom_member m JOIN contact c ON c.id=m.member_id WHERE m.room_id IN ({placeholders}) ORDER BY m.room_id"
            ))?;
            let rows = statement.query_map(rusqlite::params_from_iter(picked.iter()), |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (id, username) = row?;
                let room = selected.get_mut(&id).ok_or(ProfileError::InvalidMetadata)?;
                // A set, not "same as the previous row": without the username
                // sort a name that two member ids resolve to can arrive
                // non-adjacent, and counting it twice would fail the
                // display-list check below and drop the whole room.
                if !room.seen.insert(username.clone()) {
                    continue;
                }
                if room.seen.len() > 100_000 {
                    return Err(ProfileError::ResourceLimit);
                }
                if !room.displays.is_empty() && !room.displays.contains_key(&username) {
                    room.valid = false
                }
                if room.first.len() < ROSTER_FACES {
                    room.first.push(username)
                }
            }
        }

        selected.retain(|id, room| {
            if precise.contains(id) {
                return room.valid
                    && (room.displays.is_empty() || room.displays.len() == room.seen.len());
            }
            // Its distinct member count already matched the display list; a room
            // that agrees in size but not in membership is shown, not hidden.
            true
        });

        // Rooms re-read by the precise pass got their names from the join, so any
        // name the fast lookup did not already cover needs one more batched read.
        let missing: BTreeSet<String> = selected
            .values()
            .filter(|room| room.first.iter().any(|name| !contacts.contains_key(name)))
            .flat_map(|room| room.first.iter())
            .filter(|name| !contacts.contains_key(*name))
            .cloned()
            .collect();
        if !missing.is_empty() {
            let placeholders = vec!["?"; missing.len()].join(",");
            let mut statement = c.prepare(&format!(
                "SELECT id,username,local_type,alias,remark,nick_name FROM contact WHERE username IN ({placeholders})"
            ))?;
            let rows = statement.query_map(rusqlite::params_from_iter(missing.iter()), raw)?;
            for row in rows {
                let value = contact(row?)?;
                contacts.insert(value.username.clone(), value);
            }
        }
        Ok(selected
            .into_values()
            .map(|room| {
                let members = room
                    .first
                    .into_iter()
                    .filter_map(|name| {
                        contacts.get(&name).cloned().map(|contact| {
                            group_member(contact, room.displays.get(&name).cloned().flatten())
                        })
                    })
                    .collect();
                (room.name, members)
            })
            .collect())
    }

    /// Distinct member ids per room, read from the covering index alone. This is
    /// the number the display list is checked against.
    fn roster_member_counts(
        &self,
        c: &rusqlite::Connection,
        ids: &[i64],
    ) -> Result<BTreeMap<i64, usize>> {
        let placeholders = vec!["?"; ids.len()].join(",");
        let mut statement = c.prepare(&format!(
            "SELECT room_id,COUNT(DISTINCT member_id) FROM chatroom_member WHERE room_id IN ({placeholders}) GROUP BY room_id"
        ))?;
        let rows = statement.query_map(rusqlite::params_from_iter(ids.iter()), |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)? as usize))
        })?;
        let mut out = BTreeMap::new();
        for row in rows {
            let (id, count) = row?;
            out.insert(id, count);
        }
        Ok(out)
    }

    /// A room's first member ids in `member_id` order, read through the index.
    /// `ROSTER_HEAD_LIMIT` is more than the four faces so duplicate names can be
    /// collapsed without a second probe.
    fn roster_heads(
        &self,
        c: &rusqlite::Connection,
        ids: &[i64],
    ) -> Result<BTreeMap<i64, Vec<i64>>> {
        let mut statement = c.prepare(&format!(
            "SELECT member_id FROM chatroom_member WHERE room_id=?1 ORDER BY member_id LIMIT {ROSTER_HEAD_LIMIT}"
        ))?;
        let mut out = BTreeMap::new();
        for id in ids {
            let mut heads = Vec::new();
            let rows = statement.query_map([id], |row| row.get::<_, i64>(0))?;
            for row in rows {
                heads.push(row?);
            }
            out.insert(*id, heads);
        }
        Ok(out)
    }
}
