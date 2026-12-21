// persistent contact display-name cache populated from WhatsApp app-state
// `ContactUpdate` / `ContactRemoved` events (`CriticalUnblockLow`).
//
// `whatsapp-rust` dispatches contact mutations onto its event bus without
// storing a display-name table in SQLite. Capturing them through a raw inline
// `EventHandler` (never behind a bounded lossy mailbox) guarantees every
// address-book entry is preserved across CLI runs.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use whatsapp_rust::prelude::*;
use whatsapp_rust::wacore::types::events::{ContactRemoved, ContactUpdate};

const CONTACTS_FILE_NAME: &str = "contacts.json";

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct ContactCache {
    /// normalized phone digits (e.g. `"919381882252"`) -> display name.
    #[serde(default)]
    by_phone: HashMap<String, String>,
    /// LID user part (e.g. `"123456789012345"`) -> display name.
    #[serde(default)]
    by_lid: HashMap<String, String>,
    /// LID user part -> normalized phone digits learned from ContactAction.
    #[serde(default)]
    lid_to_phone: HashMap<String, String>,
    #[serde(skip)]
    dirty: bool,
}

impl ContactCache {
    pub fn load(path: &Path) -> Self {
        let Ok(raw) = fs::read_to_string(path) else {
            return Self::default();
        };
        serde_json::from_str(&raw).unwrap_or_default()
    }

    pub fn save_if_dirty(&mut self, path: &Path) -> Result<()> {
        if !self.dirty {
            return Ok(());
        }
        self.save(path)
    }

    pub fn save(&mut self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create WhatsApp contacts directory at {}",
                    parent.display()
                )
            })?;
        }

        let payload = serde_json::to_string_pretty(self)
            .context("failed to serialize WhatsApp contacts cache")?;
        fs::write(path, payload).with_context(|| {
            format!(
                "failed to write WhatsApp contacts cache at {}",
                path.display()
            )
        })?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        }

        self.dirty = false;
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.by_phone.is_empty() && self.by_lid.is_empty()
    }

    pub fn apply_contact_update(&mut self, update: &ContactUpdate) {
        let name = pick_contact_name(
            update.action.full_name.as_deref(),
            update.action.first_name.as_deref(),
        );

        let mut phone = extract_phone_from_jid(&update.jid);
        let mut lid = extract_lid_from_jid(&update.jid);

        if let Some(pn_raw) = update.action.pn_jid.as_deref()
            && let Some(digits) = extract_phone_from_str(pn_raw)
        {
            phone = Some(digits);
        }
        if let Some(lid_raw) = update.action.lid_jid.as_deref()
            && let Some(user) = extract_lid_from_str(lid_raw)
        {
            lid = Some(user);
        }

        if let (Some(lid_user), Some(phone_digits)) = (lid.as_deref(), phone.as_deref())
            && self.lid_to_phone.get(lid_user).map(String::as_str) != Some(phone_digits)
        {
            self.lid_to_phone
                .insert(lid_user.to_string(), phone_digits.to_string());
            self.dirty = true;
        }

        let Some(name) = name else {
            return;
        };

        if let Some(phone_digits) = phone
            && self.by_phone.get(&phone_digits).map(String::as_str) != Some(name)
        {
            self.by_phone.insert(phone_digits, name.to_string());
            self.dirty = true;
        }
        if let Some(lid_user) = lid
            && self.by_lid.get(&lid_user).map(String::as_str) != Some(name)
        {
            self.by_lid.insert(lid_user, name.to_string());
            self.dirty = true;
        }
    }

    pub fn apply_contact_removed(&mut self, removed: &ContactRemoved) {
        if let Some(phone_digits) = extract_phone_from_jid(&removed.jid)
            && self.by_phone.remove(&phone_digits).is_some()
        {
            self.dirty = true;
        }
        if let Some(lid_user) = extract_lid_from_jid(&removed.jid)
            && self.by_lid.remove(&lid_user).is_some()
        {
            self.dirty = true;
        }
    }

    pub fn apply_pushname(&mut self, jid_str: &str, pushname: &str) {
        let name = pushname.trim();
        if name.is_empty() {
            return;
        }
        // Only fill in names not already known from the user's phone contacts
        // so address-book entries always take precedence over WhatsApp push names.
        if let Some(phone_digits) = extract_phone_from_str(jid_str)
            && !self.by_phone.contains_key(&phone_digits)
        {
            self.by_phone.insert(phone_digits, name.to_string());
            self.dirty = true;
        }
        if let Some(lid_user) = extract_lid_from_str(jid_str)
            && !self.by_lid.contains_key(&lid_user)
        {
            self.by_lid.insert(lid_user, name.to_string());
            self.dirty = true;
        }
    }

    pub fn phone_for_lid(&self, lid_user: &str) -> Option<&str> {
        self.lid_to_phone.get(lid_user).map(String::as_str)
    }

    pub fn name_for(&self, phone_digits: Option<&str>, lid_user: Option<&str>) -> Option<&str> {
        if let Some(phone) = phone_digits {
            if let Some(name) = self.by_phone.get(phone) {
                return Some(name.as_str());
            }
            // also match 10-digit suffix in case a contact was saved without or
            // with a different country-code prefix.
            if phone.len() >= 10 {
                let tail = &phone[phone.len() - 10..];
                if let Some((_, name)) = self
                    .by_phone
                    .iter()
                    .find(|(stored, _)| stored.ends_with(tail) || tail.ends_with(stored.as_str()))
                {
                    return Some(name.as_str());
                }
            }
        }
        if let Some(lid) = lid_user
            && let Some(name) = self.by_lid.get(lid)
        {
            return Some(name.as_str());
        }
        None
    }
}

pub fn contacts_path_for(db_path: &Path) -> PathBuf {
    db_path.with_file_name(CONTACTS_FILE_NAME)
}

pub fn remove_contacts_file(db_path: &Path) {
    let _ = fs::remove_file(contacts_path_for(db_path));
}

/// inline `EventHandler` that captures every `ContactUpdate` and `ContactRemoved`
/// synchronously on the event bus so large contact books never drop entries.
pub struct ContactCacheHandler {
    cache: Arc<Mutex<ContactCache>>,
}

impl ContactCacheHandler {
    pub fn new(cache: Arc<Mutex<ContactCache>>) -> Self {
        Self { cache }
    }
}

impl EventHandler for ContactCacheHandler {
    fn handle_event(&self, event: Arc<Event>) {
        let mut cache = self
            .cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match &*event {
            Event::ContactUpdate(update) => cache.apply_contact_update(update),
            Event::ContactRemoved(removed) => cache.apply_contact_removed(removed),
            _ => {}
        }
    }

    fn interest(&self) -> EventInterest {
        EventInterest::of(&[EventKind::ContactUpdate, EventKind::ContactRemoved])
    }
}

fn pick_contact_name<'a>(full: Option<&'a str>, first: Option<&'a str>) -> Option<&'a str> {
    full.map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| first.map(str::trim).filter(|s| !s.is_empty()))
}

pub fn normalize_digits(raw: &str) -> Option<String> {
    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    (!digits.is_empty()).then_some(digits)
}

fn extract_phone_from_jid(jid: &Jid) -> Option<String> {
    if jid.server.is_pn_family() {
        normalize_digits(&jid.user)
    } else {
        None
    }
}

fn extract_lid_from_jid(jid: &Jid) -> Option<String> {
    if jid.server.is_lid_family() && !jid.user.is_empty() {
        Some(jid.user.to_string())
    } else {
        None
    }
}

fn extract_phone_from_str(raw: &str) -> Option<String> {
    if let Ok(jid) = raw.parse::<Jid>() {
        return extract_phone_from_jid(&jid);
    }
    let local = raw.split('@').next()?.split(':').next()?;
    normalize_digits(local)
}

fn extract_lid_from_str(raw: &str) -> Option<String> {
    if let Ok(jid) = raw.parse::<Jid>() {
        return extract_lid_from_jid(&jid);
    }
    let (local, domain) = raw.split_once('@')?;
    if domain.eq_ignore_ascii_case("lid") || domain.eq_ignore_ascii_case("hosted.lid") {
        let user = local.split(':').next()?.trim();
        (!user.is_empty()).then(|| user.to_string())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stores_and_resolves_contact_names_by_phone_suffix_and_lid() {
        let mut cache = ContactCache::default();
        let mut action = wa::sync_action_value::ContactAction::default();
        action.full_name = Some("Vasanth Srivatsa".to_string());
        action.pn_jid = Some("919381882252@s.whatsapp.net".to_string());
        action.lid_jid = Some("183082158141655@lid".to_string());

        let update = ContactUpdate::builder()
            .jid("919381882252@s.whatsapp.net".parse().unwrap())
            .timestamp(whatsapp_rust::Timestamp::UNIX_EPOCH)
            .action(Box::new(action))
            .from_full_sync(true)
            .build();

        cache.apply_contact_update(&update);

        assert_eq!(
            cache.name_for(Some("919381882252"), None),
            Some("Vasanth Srivatsa")
        );
        assert_eq!(
            cache.name_for(Some("9381882252"), None),
            Some("Vasanth Srivatsa")
        );
        assert_eq!(
            cache.name_for(None, Some("183082158141655")),
            Some("Vasanth Srivatsa")
        );
        assert_eq!(cache.phone_for_lid("183082158141655"), Some("919381882252"));
    }

    #[test]
    fn contact_cache_round_trips_to_disk() {
        let dir =
            std::env::temp_dir().join(format!("vosh-contacts-test-{}", rand::random::<u64>()));
        let path = dir.join("contacts.json");

        let mut cache = ContactCache::default();
        cache
            .by_phone
            .insert("919921318237".to_string(), "Mayur".to_string());
        cache.dirty = true;
        cache.save_if_dirty(&path).unwrap();

        let reloaded = ContactCache::load(&path);
        assert_eq!(reloaded.name_for(Some("919921318237"), None), Some("Mayur"));

        let _ = fs::remove_dir_all(&dir);
    }
}
