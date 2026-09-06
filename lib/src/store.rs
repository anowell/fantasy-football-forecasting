use crate::*;
use fs2::FileExt;
use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug)]
pub struct Store {
    path: PathBuf,
}
impl Store {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    fn lock(&self) -> Result<File> {
        let parent = self
            .path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let mut name = self.path.as_os_str().to_owned();
        name.push(".lock");
        Ok(OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(PathBuf::from(name))?)
    }
    fn read_unlocked(&self) -> Result<Database> {
        match fs::read(&self.path) {
            Ok(bytes) => {
                let database = serde_json::from_slice(&bytes)?;
                engine::validate_database(&database)?;
                Ok(database)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Database::default()),
            Err(error) => Err(error.into()),
        }
    }
    pub fn read(&self) -> Result<Database> {
        let lock = self.lock()?;
        FileExt::lock_shared(&lock)?;
        self.read_unlocked()
    }
    pub fn execute(&self, request: CommandRequest) -> Result<LeagueState> {
        let lock = self.lock()?;
        lock.lock_exclusive()?;
        let mut database = self.read_unlocked()?;
        let revision = database.state.revision;
        let state = engine::apply(&mut database, request, now())?;
        if state.revision != revision {
            self.write_unlocked(&database)?;
        }
        Ok(state)
    }
    pub fn initialize(&self, database: Database) -> Result<()> {
        engine::validate_database(&database)?;
        let lock = self.lock()?;
        lock.lock_exclusive()?;
        if self.path.exists() {
            return Err(Error::Invalid(
                "Store already exists; choose a new path to initialize".into(),
            ));
        }
        self.write_unlocked(&database)
    }
    fn write_unlocked(&self, database: &Database) -> Result<()> {
        let mut temporary = self.path.as_os_str().to_owned();
        temporary.push(format!(".{}.tmp", std::process::id()));
        let temporary = PathBuf::from(temporary);
        let result = (|| -> Result<()> {
            let file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&temporary)?;
            let mut writer = BufWriter::with_capacity(65536, file);
            serde_json::to_writer(&mut writer, database)?;
            writer.write_all(b"\n")?;
            writer.flush()?;
            writer.get_ref().sync_all()?;
            fs::rename(&temporary, &self.path)?;
            let parent = self
                .path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result
    }
}
