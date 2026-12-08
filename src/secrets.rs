use keyring_core::{CredentialStore, Entry, Error};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

#[derive(Clone, Serialize, Deserialize)]
pub struct Credentials {
    pub key_id: String,
    pub key: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Link {
    pub url: String,
    pub issued_at: i64,
    pub expires_at: i64,
}
impl Link {
    pub fn valid_at(&self, now: i64) -> bool {
        now >= self.issued_at - 5 && now < self.expires_at
    }
}

/// Distinguishes a confirmed absent credential from a temporarily locked or unreachable store.
#[derive(Debug, PartialEq, Eq)]
pub enum Lookup<T> {
    Found(T),
    Missing,
    Unavailable,
}

static STORE: Mutex<Option<Arc<CredentialStore>>> = Mutex::new(None);

fn store() -> Result<Arc<CredentialStore>, ()> {
    let mut guard = STORE.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(existing) = guard.as_ref() {
        return Ok(existing.clone());
    }
    #[cfg(test)]
    let created: Arc<CredentialStore> = keyring_core::mock::Store::new().map_err(|_| ())?;
    #[cfg(not(test))]
    let created: Arc<CredentialStore> = {
        #[cfg(target_os = "linux")]
        {
            zbus_secret_service_keyring_store::Store::new().map_err(|_| ())?
        }
        #[cfg(target_os = "windows")]
        {
            windows_native_keyring_store::Store::new().map_err(|_| ())?
        }
    };
    *guard = Some(created.clone());
    Ok(created)
}

fn reset_store() {
    STORE.lock().unwrap_or_else(|p| p.into_inner()).take();
}

fn entry(name: &str) -> Result<Entry, ()> {
    let store = store()?;
    store.build("TempShare", name, None).map_err(|_| ())
}

pub fn put<T: Serialize>(name: &str, secret: &T) -> Result<(), ()> {
    let text = serde_json::to_string(secret).map_err(|_| ())?;
    let entry = entry(name)?;
    if entry.set_password(&text).is_err() {
        reset_store();
        return Err(());
    }
    match entry.get_password() {
        Ok(read) if read == text => Ok(()),
        Ok(_) => Err(()),
        Err(_) => {
            reset_store();
            Err(())
        }
    }
}

pub fn lookup<T: for<'de> Deserialize<'de>>(name: &str) -> Lookup<T> {
    let Ok(entry) = entry(name) else {
        return Lookup::Unavailable;
    };
    match entry.get_password() {
        Ok(text) => match serde_json::from_str(&text) {
            Ok(val) => Lookup::Found(val),
            Err(_) => Lookup::Missing,
        },
        Err(Error::NoEntry) => Lookup::Missing,
        Err(_) => {
            reset_store();
            Lookup::Unavailable
        }
    }
}

pub fn remove(name: &str) -> Result<(), ()> {
    let entry = entry(name)?;
    match entry.delete_credential() {
        Ok(()) | Err(Error::NoEntry) => Ok(()),
        Err(_) => {
            reset_store();
            Err(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn expiry_and_backward_clock_are_conservative() {
        let link = Link {
            url: "secret".into(),
            issued_at: 100,
            expires_at: 160,
        };
        assert!(link.valid_at(100));
        assert!(!link.valid_at(160));
        assert!(!link.valid_at(80));
    }
}
