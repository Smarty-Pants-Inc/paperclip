//! Atomic replacement when a restoring filesystem temporarily rejects rename.

use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use crate::durable::{private_regular_file, DurableRunnerError};

static EXDEV_RETRY_COUNT: AtomicU64 = AtomicU64::new(0);

/// Number of EXDEV-triggered rename retries attempted by this process.
pub fn exdev_retry_count() -> u64 {
    EXDEV_RETRY_COUNT.load(Ordering::Relaxed)
}

const EXDEV_RETRY_BUDGET: Duration = Duration::from_secs(20);
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Rename an already-written temporary file over its same-directory target.
///
/// On Unix EXDEV only, retain the bytes and permissions, unlink the temporary
/// file, then recreate and fsync it after each wait. Reusing the pathname keeps
/// caller cleanup unchanged; `create_new` ensures a fresh file, not the inode
/// created while the directory was restoring. Publication is always rename,
/// never a copy into the target. Callers still own any parent-directory fsync.
pub fn rename_replace_retrying_exdev(temporary: &Path, target: &Path) -> io::Result<()> {
    rename_replace_retrying_exdev_within(temporary, target, EXDEV_RETRY_BUDGET)
}

/// Like [`rename_replace_retrying_exdev`], with a caller-supplied retry budget.
/// The budget bounds EXDEV retry waits, not filesystem operation durations.
pub fn rename_replace_retrying_exdev_within(
    temporary: &Path,
    target: &Path,
    budget: Duration,
) -> io::Result<()> {
    let started = Instant::now();
    rename_replace_retrying_exdev_with(
        temporary,
        target,
        budget,
        |source, destination| fs::rename(source, destination),
        std::thread::sleep,
        || started.elapsed(),
    )
}

fn is_exdev(error: &io::Error) -> bool {
    // Windows error 18 is not EXDEV.
    cfg!(unix) && error.raw_os_error() == Some(18)
}

fn rename_replace_retrying_exdev_with(
    temporary: &Path,
    target: &Path,
    budget: Duration,
    mut rename: impl FnMut(&Path, &Path) -> io::Result<()>,
    mut sleep: impl FnMut(Duration),
    mut elapsed: impl FnMut() -> Duration,
) -> io::Result<()> {
    let original_error = match rename(temporary, target) {
        Err(error) if is_exdev(&error) => error,
        result => return result,
    };
    let saved = (|| -> io::Result<_> {
        Ok((fs::read(temporary)?, fs::metadata(temporary)?.permissions()))
    })();
    fs::remove_file(temporary)?;
    let (bytes, permissions) = saved?;
    let target_name = target.file_name().unwrap_or_default().to_string_lossy();
    let mut retries = 0_u64;
    let mut backoff = INITIAL_BACKOFF;
    loop {
        let elapsed_before_wait = elapsed();
        let remaining = budget.saturating_sub(elapsed_before_wait);
        if remaining.is_zero() {
            eprintln!(
                "paperclip-runnerd: rename EXDEV retries exhausted attempts={} elapsed_ms={} target={target_name}",
                retries + 1,
                elapsed_before_wait.as_millis(),
            );
            return Err(original_error);
        }
        sleep(backoff.min(remaining));
        backoff = (backoff * 2).min(MAX_BACKOFF);
        let elapsed_after_wait = elapsed();
        if elapsed_after_wait >= budget {
            eprintln!(
                "paperclip-runnerd: rename EXDEV retries exhausted attempts={} elapsed_ms={} target={target_name}",
                retries + 1,
                elapsed_after_wait.as_millis(),
            );
            return Err(original_error);
        }

        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            options.mode(permissions.mode());
        }
        // Do not clean up a pathname we failed to create (e.g. a collision).
        let mut file = options.open(temporary)?;
        let result = (|| {
            file.set_permissions(permissions.clone())?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            // Match runnerd's existing warning facility: stderr, without a
            // subscriber or filter that could hide an individual retry.
            retries += 1;
            EXDEV_RETRY_COUNT.fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "paperclip-runnerd: rename EXDEV retry attempt={retries} elapsed_ms={} target={target_name}",
                elapsed().as_millis(),
            );
            rename(temporary, target)
        })();
        match result {
            Ok(()) => {
                eprintln!(
                    "paperclip-runnerd: rename succeeded after exdev_retries={retries} elapsed_ms={} target={target_name}",
                    elapsed().as_millis(),
                );
                return Ok(());
            }
            Err(error) => {
                let cleanup = fs::remove_file(temporary);
                if !is_exdev(&error) {
                    return Err(error);
                }
                cleanup?;
            }
        }
    }
}

/// Fork: where the last save of each state directory went.
static SAVED_ON: std::sync::Mutex<std::collections::BTreeMap<std::path::PathBuf, u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());
/// Fork: longest wait for a disk that went away, as long as for a rejected rename.
const DISK_RETURN_BUDGET: Duration = EXDEV_RETRY_BUDGET;
/// Fork: a disk counts as back once its path has shown the same device for this long.
const DISK_STEADY: Duration = Duration::from_millis(500);

/// Fork: a digest of a saved file's whole content.
pub(crate) type StateDigest = [u8; 32];

pub(crate) fn state_digest(bytes: &[u8]) -> StateDigest {
    Sha256::digest(bytes).into()
}

/// Fork: the contents this Runner read or wrote last, newest last. More than one, because a disk can come back with an older one.
#[derive(Clone, Debug, Default)]
pub(crate) struct LastContents {
    contents: std::collections::VecDeque<StateDigest>,
    /// A save has found another writer's state. From then on every save asks, not only one that is made again: the save after a
    /// refused one, such as the end of a turn, would go over that state otherwise.
    met_another: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// The last one on each disk. While a path shows the disk below, any number of saves can go there; the home then comes back
    /// with what this Runner had saved on it before. It may come back under another number, so what is found is compared with
    /// all of them.
    on_disk: std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<u64, StateDigest>>>,
}

#[cfg(unix)]
fn disk_of(metadata: &fs::Metadata) -> Option<u64> {
    Some(std::os::unix::fs::MetadataExt::dev(metadata))
}

#[cfg(not(unix))]
fn disk_of(_metadata: &fs::Metadata) -> Option<u64> {
    None
}

impl LastContents {
    fn disks(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<u64, StateDigest>> {
        self.on_disk
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Like `add`, for a content just read from `file`.
    pub(crate) fn add_read(&mut self, content: StateDigest, file: &fs::File) {
        if let Some(disk) = file.metadata().ok().as_ref().and_then(disk_of) {
            self.disks().insert(disk, content);
        }
        self.add(content);
    }

    pub(crate) fn add(&mut self, content: StateDigest) {
        if self.contents.len() == 64 {
            self.contents.pop_front();
        }
        self.contents.push_back(content);
    }
}

/// Fork: a state folder in which no other Runner is saving. Without it a second Runner could save between a look at the file and
/// the rename over it, and its work would be gone. The lock is on the folder itself: there is no file for it that the server or
/// a copy of the folder would find. The look and the rename go through this same folder, whatever its path shows by then; when the
/// path leads to another one after the rename, the save is an error, as if the path itself had been used, and
/// [`save_on_a_returning_disk`] saves again if the disk was exchanged. The lock goes with its process. A disk that has no such lock,
/// and an earlier Runner, are as before.
struct Folder(#[cfg(unix)] fs::File, #[cfg(not(unix))] std::path::PathBuf);

#[cfg(unix)]
impl Folder {
    fn alone(directory: &Path) -> io::Result<Self> {
        use rustix::{fs::FlockOperation, io::Errno};
        let started = Instant::now();
        loop {
            let folder = Self(fs::File::open(directory)?);
            let lock = rustix::fs::flock(&folder.0, FlockOperation::NonBlockingLockExclusive);
            if !matches!(lock, Err(Errno::WOULDBLOCK | Errno::INTR)) {
                return Ok(folder);
            }
            if started.elapsed() >= EXDEV_RETRY_BUDGET {
                return Err(io::Error::other(
                    "another Runner is saving in this folder and does not end",
                ));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn open(&self, name: &std::ffi::OsStr) -> io::Result<fs::File> {
        use rustix::fs::{Mode, OFlags};
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = rustix::fs::openat(&self.0, name, flags, Mode::empty())?;
        private_regular_file(file.into())
    }

    fn rename(&self, from: &std::ffi::OsStr, to: &std::ffi::OsStr) -> io::Result<()> {
        Ok(rustix::fs::renameat(&self.0, from, &self.0, to)?)
    }

    fn disk(&self) -> Option<u64> {
        self.0.metadata().ok().as_ref().and_then(disk_of)
    }

    /// Whether this path leads to the folder now.
    fn is_at(&self, directory: &Path) -> io::Result<bool> {
        use std::os::unix::fs::MetadataExt;
        let (own, there) = (self.0.metadata()?, fs::metadata(directory)?);
        Ok((own.dev(), own.ino()) == (there.dev(), there.ino()))
    }
}

#[cfg(unix)]
impl Drop for Folder {
    fn drop(&mut self) {
        // Not left to the close: a process that is just being started can hold a copy for a moment.
        let _ = rustix::fs::flock(&self.0, rustix::fs::FlockOperation::Unlock);
    }
}

#[cfg(not(unix))]
impl Folder {
    fn alone(directory: &Path) -> io::Result<Self> {
        Ok(Self(directory.to_path_buf()))
    }

    fn open(&self, name: &std::ffi::OsStr) -> io::Result<fs::File> {
        crate::durable::open_private_regular_file(&self.0.join(name))
    }

    fn rename(&self, from: &std::ffi::OsStr, to: &std::ffi::OsStr) -> io::Result<()> {
        fs::rename(self.0.join(from), self.0.join(to))
    }

    fn disk(&self) -> Option<u64> {
        None
    }

    fn is_at(&self, _directory: &Path) -> io::Result<bool> {
        Ok(true)
    }
}

/// Fork: like [`rename_replace_retrying_exdev`], for a file that another Runner can replace too. Before every try `may` can ask for
/// what is there, and nobody else saves between its answer and the rename. The folder is free while a rejected rename waits.
/// `renamed` hears on which disk the file is now, also when this ends as an error because the path leads elsewhere.
pub(crate) fn look_and_replace(
    temporary: &Path,
    target: &Path,
    mut may: impl FnMut(&dyn Fn() -> io::Result<Option<StateDigest>>) -> io::Result<()>,
    mut renamed: impl FnMut(Option<u64>),
) -> io::Result<()> {
    let started = Instant::now();
    rename_replace_retrying_exdev_with(
        temporary,
        target,
        EXDEV_RETRY_BUDGET,
        |source, destination| {
            let directory = destination.parent().unwrap_or(destination);
            let folder = Folder::alone(directory)?;
            let name = destination.file_name().unwrap_or_default();
            may(&|| found(folder.open(name)))?;
            folder.rename(source.file_name().unwrap_or_default(), name)?;
            renamed(folder.disk());
            if folder.is_at(directory)? {
                Ok(())
            } else {
                Err(io::Error::other(
                    "the folder of the saved state was replaced meanwhile",
                ))
            }
        },
        std::thread::sleep,
        || started.elapsed(),
    )
}

fn found(file: io::Result<fs::File>) -> io::Result<Option<StateDigest>> {
    let mut bytes = Vec::new();
    match file {
        Ok(mut file) => file.read_to_end(&mut bytes)?,
        // A disk that took the place of the other one for good has no file yet; that is nobody's.
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(Some(state_digest(&bytes)))
}

/// Fork: the only contents that a repeated save may replace: what this Runner read or wrote last, and what it is saving now, which
/// its first try can have left there. No lock keeps another Runner out of the directory, and while a save waits for its disk
/// another one can take the session over and save what it has done.
pub(crate) struct OwnContents {
    pub(crate) before: LastContents,
    pub(crate) saving: StateDigest,
}

impl OwnContents {
    fn may_replace(&self, found: Option<StateDigest>) -> io::Result<()> {
        match found {
            Some(found)
                if found != self.saving
                    && !self.before.contents.contains(&found)
                    && !self.before.disks().values().any(|own| *own == found) =>
            {
                self.before.met_another.store(true, Ordering::Relaxed);
                Err(io::Error::other(
                    "the saved state belongs to another writer now and was left as it is",
                ))
            }
            _ => Ok(()),
        }
    }

    fn is_saved(&self, file: &Path) -> bool {
        found(crate::durable::open_private_regular_file(file))
            .is_ok_and(|found| found == Some(self.saving))
    }

    /// Like [`rename_replace_retrying_exdev`]. With `ask`, and before every further try, the file must still be this Runner's own.
    pub(crate) fn rename_replace(
        &self,
        temporary: &Path,
        target: &Path,
        ask: bool,
    ) -> io::Result<()> {
        self.rename_replace_with(temporary, target, ask, || ())
    }

    fn rename_replace_with(
        &self,
        temporary: &Path,
        target: &Path,
        ask: bool,
        mut before_the_rename: impl FnMut(),
    ) -> io::Result<()> {
        let mut ask = ask || self.before.met_another.load(Ordering::Relaxed);
        let may = |found: &dyn Fn() -> io::Result<Option<StateDigest>>| {
            if std::mem::replace(&mut ask, true) {
                self.may_replace(found()?)?;
            }
            before_the_rename();
            Ok(())
        };
        look_and_replace(temporary, target, may, |disk| {
            if let Some(disk) = disk {
                self.before.disks().insert(disk, self.saving);
            }
        })
    }
}

#[cfg(unix)]
fn device(directory: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(directory).ok().map(|metadata| metadata.dev())
}

#[cfg(unix)]
fn saved_on() -> std::sync::MutexGuard<'static, std::collections::BTreeMap<std::path::PathBuf, u64>>
{
    SAVED_ON
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Fork: reads a saved state and remembers the disk it was on, so that the first save of a Runner that started again is held to
/// it like every later one.
#[cfg(unix)]
pub(crate) fn read_on_its_disk<T, E>(
    file: &Path,
    read: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    let directory = file.parent().unwrap_or(file);
    let before = device(directory);
    let state = read()?;
    if let (Some(before), Some(after)) = (before, device(directory)) {
        if before == after {
            saved_on().insert(directory.to_path_buf(), after);
        }
    }
    Ok(state)
}

#[cfg(not(unix))]
pub(crate) fn read_on_its_disk<T, E>(
    _file: &Path,
    read: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    read()
}

/// Fork: on a restoring machine the program behind the disk can end and be started again. For about a second every path
/// fails, and just before it is back the path shows the disk below for a moment: a save succeeds there and is then covered
/// for good. So a save counts only when its directory showed the same device before and after it, the one of the last save.
/// Otherwise this waits until the device stands still and saves again, unless the file is there. Nothing goes on before the
/// save is good. A disk that does not come back is an error, also when the save had ended well just before it went: then
/// nobody can say where the file is. The disk that is whole at last is another device too: that costs one such wait and no
/// second save.
///
/// A save that is made again, or on another disk than the last one, goes only over this Runner's own contents: `save` is told
/// to ask right before it replaces the file. A save that finds another writer's state there leaves it and is an error, never a
/// success. The first try on the disk of the last save goes over what is there, as before: a second start that was refused
/// leaves its note in the file of the Runner that lives, and must not end it.
#[cfg(unix)]
pub(crate) fn save_on_a_returning_disk(
    file: &Path,
    own: &OwnContents,
    mut save: impl FnMut(bool) -> Result<(), DurableRunnerError>,
) -> Result<(), DurableRunnerError> {
    let directory = file.parent().unwrap_or(file);
    let device = || device(directory);
    let is_there = || own.is_saved(file);
    let mut expected = saved_on().get(directory).copied();
    let mut again = false;
    let started = Instant::now();
    loop {
        let before = device();
        let result = save(again || (expected.is_some() && before != expected));
        again = true;
        let after = device();
        let steady = expected.is_none() || (before == expected && after == expected);
        let mut good = steady;
        if !steady {
            // Wait until the path shows one device for a while.
            let mut seen = after;
            let mut since = Instant::now();
            while seen.is_none() || since.elapsed() < DISK_STEADY {
                if started.elapsed() >= DISK_RETURN_BUDGET {
                    result?;
                    return if is_there() {
                        Ok(())
                    } else {
                        Err(DurableRunnerError::invalid(
                            "the disk of the saved state went away and did not come back",
                        ))
                    };
                }
                std::thread::sleep(Duration::from_millis(20));
                let now = device();
                if now != seen {
                    (seen, since) = (now, Instant::now());
                }
            }
            eprintln!(
                "paperclip-runnerd: the disk of {} was replaced; waited {} ms",
                file.file_name().unwrap_or_default().to_string_lossy(),
                started.elapsed().as_millis(),
            );
            expected = seen;
            good = result.is_ok() && is_there();
        }
        if good {
            if let (true, Some(device)) = (result.is_ok(), device()) {
                saved_on().insert(directory.to_path_buf(), device);
            }
            return result;
        }
    }
}

#[cfg(not(unix))]
pub(crate) fn save_on_a_returning_disk(
    _file: &Path,
    _own: &OwnContents,
    mut save: impl FnMut(bool) -> Result<(), DurableRunnerError>,
) -> Result<(), DurableRunnerError> {
    save(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    // Keep process-wide counter deltas independent of parallel EXDEV tests.
    static EXDEV_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct Fixture {
        directory: std::path::PathBuf,
        temporary: std::path::PathBuf,
        target: std::path::PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let directory = std::env::temp_dir().join(format!(
                "runner-atomic-replace-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            fs::create_dir(&directory).unwrap();
            let temporary = directory.join("state.tmp");
            let target = directory.join("state.json");
            fs::write(&temporary, b"replacement bytes").unwrap();
            fs::write(&target, b"old bytes").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&temporary, fs::Permissions::from_mode(0o600)).unwrap();
            }
            Self {
                directory,
                temporary,
                target,
            }
        }

        fn assert_no_temporary(&self) {
            assert!(!self.temporary.exists());
            assert_eq!(fs::read_dir(&self.directory).unwrap().count(), 1);
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.directory).unwrap();
        }
    }

    /// Fork: the save itself succeeds, and then its disk goes away for good. Nobody has seen the file on a disk that is there.
    #[cfg(unix)]
    #[test]
    fn a_save_whose_disk_does_not_come_back_is_an_error() {
        use std::os::unix::fs::symlink;
        let fixture = Fixture::new();
        let (home, disk) = (
            fixture.directory.join("home"),
            fixture.directory.join("disk"),
        );
        fs::create_dir(&disk).unwrap();
        symlink(&disk, &home).unwrap();
        let file = home.join("state.json");
        let save = |bytes: &[u8], and_then: &dyn Fn()| {
            save_on_a_returning_disk(
                &file,
                &OwnContents {
                    before: LastContents::default(),
                    saving: state_digest(bytes),
                },
                |_| {
                    fs::write(&file, bytes).unwrap();
                    and_then();
                    Ok(())
                },
            )
        };
        save(b"first", &|| ()).unwrap();
        let outcome = save(b"second", &|| fs::remove_file(&home).unwrap());
        assert!(!file.exists());
        assert!(
            outcome.is_err(),
            "the Runner goes on as if this state were saved"
        );
    }

    /// Fork: a disk that is mounted anew can have another number. What this Runner saved last on it is its own all the same.
    #[cfg(unix)]
    #[test]
    fn a_disk_that_comes_back_under_another_number_still_holds_this_runners_own_save() {
        let fixture = Fixture::new();
        let mut before = LastContents::default();
        before.disks().insert(u64::MAX, state_digest(b"old bytes"));
        // More saves on the disk below than the list of the last ones holds.
        for save in 0..100_u32 {
            before.add(state_digest(&save.to_le_bytes()));
        }
        let own = OwnContents {
            before,
            saving: state_digest(b"replacement bytes"),
        };
        let private = |file: &Path| {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(file, fs::Permissions::from_mode(0o600)).unwrap();
        };
        let other = fixture.directory.join("other");
        fs::write(&other, b"another writer's").unwrap();
        private(&other);
        let refused = own
            .may_replace(Some(state_digest(&fs::read(&other).unwrap())))
            .unwrap_err();
        assert!(refused.to_string().contains("another writer"), "{refused}");
        fs::remove_file(&other).unwrap();
        private(&fixture.target);
        own.rename_replace(&fixture.temporary, &fixture.target, true)
            .unwrap();
        assert_eq!(fs::read(&fixture.target).unwrap(), b"replacement bytes");
        fixture.assert_no_temporary();
    }

    /// Fork: a home that leads to a folder, on one of two disks. The folder can be exchanged between its opening and the rename.
    #[cfg(unix)]
    struct Home {
        fixture: Fixture,
        other_disk: std::path::PathBuf,
    }

    #[cfg(unix)]
    impl Home {
        fn new() -> Self {
            let fixture = Fixture::new();
            let disk = device(&fixture.directory);
            let other_disk = ["/dev/shm", "/tmp", "/var/tmp", env!("CARGO_MANIFEST_DIR")]
                .map(Path::new)
                .into_iter()
                .find(|path| device(path).is_some_and(|other| Some(other) != disk))
                .expect("this test needs two disks")
                .join(format!(
                    ".{}",
                    fixture.directory.file_name().unwrap().to_str().unwrap()
                ));
            let home = Self {
                fixture,
                other_disk,
            };
            for place in [home.disk(), home.second_folder(), home.other_disk.clone()] {
                fs::create_dir(place).unwrap();
            }
            home.show(&home.disk());
            home
        }

        fn disk(&self) -> std::path::PathBuf {
            self.fixture.directory.join("disk")
        }

        fn second_folder(&self) -> std::path::PathBuf {
            self.fixture.directory.join("second")
        }

        fn state(&self) -> std::path::PathBuf {
            self.fixture.directory.join("home/state.json")
        }

        fn show(&self, place: &Path) {
            let next = self.fixture.directory.join("next");
            std::os::unix::fs::symlink(place, &next).unwrap();
            fs::rename(next, self.fixture.directory.join("home")).unwrap();
        }

        /// One save of a Runner that has `before`. The home leads to `then` right before the rename.
        fn save(
            &self,
            before: &LastContents,
            bytes: &[u8],
            ask: bool,
            then: &Path,
        ) -> io::Result<()> {
            let temporary = self.state().with_extension("tmp");
            fs::write(&temporary, bytes).unwrap();
            let own = OwnContents {
                before: before.clone(),
                saving: state_digest(bytes),
            };
            own.rename_replace_with(&temporary, &self.state(), ask, || self.show(then))
        }
    }

    #[cfg(unix)]
    impl Drop for Home {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.other_disk).unwrap();
        }
    }

    /// Fork: nothing is called saved that the path does not have, whether the other folder is on the same disk or on another one.
    #[cfg(unix)]
    #[test]
    fn a_save_whose_folder_is_replaced_before_the_rename_is_an_error() {
        let home = Home::new();
        for then in [home.second_folder(), home.other_disk.clone()] {
            home.show(&home.disk());
            let outcome = home.save(&LastContents::default(), b"new", false, &then);
            assert!(!home.state().exists());
            assert!(outcome.is_err(), "called saved, and {then:?} has no state");
        }
    }

    /// Fork: a disk below shows while the new state is written, and the disk itself is back before the rename.
    #[cfg(unix)]
    #[test]
    fn a_save_that_is_covered_by_the_returning_disk_is_an_error() {
        let home = Home::new();
        fs::write(home.state(), b"old").unwrap();
        home.show(&home.other_disk);
        let outcome = home.save(&LastContents::default(), b"new", false, &home.disk());
        assert_eq!(fs::read(home.state()).unwrap(), b"old");
        assert!(
            outcome.is_err(),
            "called saved, and the path has the old state"
        );
    }

    /// Fork: another disk shows just before the rename, which still reaches the first one. That one comes back after more saves on
    /// the other than the list of the last contents holds.
    #[cfg(unix)]
    #[test]
    fn a_disk_that_goes_just_before_the_rename_still_holds_this_runners_own_save() {
        use std::os::unix::fs::PermissionsExt;
        let home = Home::new();
        let mut before = LastContents::default();
        let _ = home.save(&before, b"first", false, &home.other_disk);
        before.add(state_digest(b"first"));
        for save in 0..65_u32 {
            home.save(&before, &save.to_le_bytes(), false, &home.other_disk)
                .unwrap();
            before.add(state_digest(&save.to_le_bytes()));
        }
        home.show(&home.disk());
        assert_eq!(fs::read(home.state()).unwrap(), b"first");
        fs::set_permissions(home.state(), fs::Permissions::from_mode(0o600)).unwrap();
        home.save(&before, b"next", true, &home.disk()).unwrap();
        assert_eq!(fs::read(home.state()).unwrap(), b"next");
    }

    // Injected EXDEV and a fake clock exercise real temporary files and rename
    // without needing a filesystem that is still being restored.
    #[cfg(unix)]
    #[test]
    fn exdev_twice_then_succeeds_with_original_bytes_and_no_temporary() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = EXDEV_TEST_LOCK.lock().unwrap();
        let fixture = Fixture::new();
        let elapsed = Cell::new(Duration::ZERO);
        let mut attempts = 0;
        let mut waits = Vec::new();
        rename_replace_retrying_exdev_with(
            &fixture.temporary,
            &fixture.target,
            EXDEV_RETRY_BUDGET,
            |temporary, target| {
                attempts += 1;
                assert_eq!(fs::read(temporary).unwrap(), b"replacement bytes");
                assert_eq!(fs::read(target).unwrap(), b"old bytes");
                assert_eq!(
                    fs::metadata(temporary).unwrap().permissions().mode() & 0o777,
                    0o600
                );
                if attempts <= 2 {
                    Err(io::Error::from_raw_os_error(18))
                } else {
                    fs::rename(temporary, target)
                }
            },
            |wait| {
                assert!(!fixture.temporary.exists());
                waits.push(wait);
                elapsed.set(elapsed.get() + wait);
            },
            || elapsed.get(),
        )
        .unwrap();
        assert_eq!(attempts, 3);
        assert_eq!(
            waits,
            [Duration::from_millis(100), Duration::from_millis(200)]
        );
        assert_eq!(fs::read(&fixture.target).unwrap(), b"replacement bytes");
        fixture.assert_no_temporary();
    }

    #[cfg(unix)]
    #[test]
    fn persistent_exdev_returns_original_error_at_budget_with_no_temporary() {
        let _guard = EXDEV_TEST_LOCK.lock().unwrap();
        let fixture = Fixture::new();
        let elapsed = Cell::new(Duration::ZERO);
        let original = io::Error::from_raw_os_error(18);
        let expected = (
            original.raw_os_error(),
            original.kind(),
            original.to_string(),
        );
        let mut first = Some(original);
        let mut attempts = 0;
        let mut last_wait = Duration::ZERO;
        let error = rename_replace_retrying_exdev_with(
            &fixture.temporary,
            &fixture.target,
            EXDEV_RETRY_BUDGET,
            |temporary, _| {
                attempts += 1;
                assert_eq!(fs::read(temporary).unwrap(), b"replacement bytes");
                Err(first
                    .take()
                    .unwrap_or_else(|| io::Error::from_raw_os_error(18)))
            },
            |wait| {
                assert!(!fixture.temporary.exists());
                assert!(wait <= MAX_BACKOFF);
                last_wait = wait;
                elapsed.set(elapsed.get() + wait);
            },
            || elapsed.get(),
        )
        .unwrap_err();
        assert_eq!(
            (error.raw_os_error(), error.kind(), error.to_string()),
            expected
        );
        assert_eq!(elapsed.get(), EXDEV_RETRY_BUDGET);
        assert_eq!(attempts, 14);
        assert_eq!(last_wait, Duration::from_millis(900));
        assert_eq!(fs::read(&fixture.target).unwrap(), b"old bytes");
        fixture.assert_no_temporary();
    }

    // Unit test agreed: an injected persistent EXDEV and fake clock prove the
    // journal's shorter budget without a real filesystem restore or sleep.
    #[cfg(unix)]
    #[test]
    fn persistent_exdev_with_one_second_budget_returns_original_error_within_one_second() {
        let _guard = EXDEV_TEST_LOCK.lock().unwrap();
        let fixture = Fixture::new();
        let budget = Duration::from_secs(1);
        let elapsed = Cell::new(Duration::ZERO);
        let original = io::Error::from_raw_os_error(18);
        let expected = (
            original.raw_os_error(),
            original.kind(),
            original.to_string(),
        );
        let mut first = Some(original);
        let mut waits = Vec::new();
        let error = rename_replace_retrying_exdev_with(
            &fixture.temporary,
            &fixture.target,
            budget,
            |_, _| {
                Err(first
                    .take()
                    .unwrap_or_else(|| io::Error::from_raw_os_error(18)))
            },
            |wait| {
                waits.push(wait);
                elapsed.set(elapsed.get() + wait);
                assert!(elapsed.get() <= budget);
            },
            || elapsed.get(),
        )
        .unwrap_err();
        assert_eq!(
            (error.raw_os_error(), error.kind(), error.to_string()),
            expected
        );
        assert_eq!(elapsed.get(), budget);
        assert_eq!(waits, [100, 200, 400, 300].map(Duration::from_millis));
        assert_eq!(fs::read(&fixture.target).unwrap(), b"old bytes");
        fixture.assert_no_temporary();
    }

    // Unit test agreed: injected EXDEV and a fake clock measure the exact
    // process-wide retry delta without a live filesystem restore.
    #[cfg(unix)]
    #[test]
    fn counter_rises_by_the_number_of_exdev_retries() {
        let _guard = EXDEV_TEST_LOCK.lock().unwrap();
        let fixture = Fixture::new();
        let before = exdev_retry_count();
        let elapsed = Cell::new(Duration::ZERO);
        let mut attempts = 0;
        rename_replace_retrying_exdev_with(
            &fixture.temporary,
            &fixture.target,
            EXDEV_RETRY_BUDGET,
            |temporary, target| {
                attempts += 1;
                if attempts <= 2 {
                    Err(io::Error::from_raw_os_error(18))
                } else {
                    fs::rename(temporary, target)
                }
            },
            |wait| elapsed.set(elapsed.get() + wait),
            || elapsed.get(),
        )
        .unwrap();
        assert_eq!(attempts, 3);
        assert_eq!(exdev_retry_count() - before, 2);
        fixture.assert_no_temporary();
    }

    #[test]
    fn non_exdev_is_not_retried_or_changed() {
        let fixture = Fixture::new();
        let error = rename_replace_retrying_exdev_with(
            &fixture.temporary,
            &fixture.target,
            EXDEV_RETRY_BUDGET,
            |_, _| {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "original denial",
                ))
            },
            |_| panic!("non-EXDEV must not wait"),
            || panic!("non-EXDEV must not consult the retry clock"),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(error.to_string(), "original denial");
        // The fast path preserves the caller's existing cleanup ownership.
        assert_eq!(fs::read(&fixture.temporary).unwrap(), b"replacement bytes");
        assert_eq!(fs::read(&fixture.target).unwrap(), b"old bytes");
    }
}
