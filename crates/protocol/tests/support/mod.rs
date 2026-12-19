use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use iceoryx2::{
    node::Node,
    prelude::{CallbackProgression, ipc},
};
use pg_spd_protocol::shm;
use tempfile::TempDir;

pub struct TestDirectory {
    directory: Option<TempDir>,
    ipc: PathBuf,
}

pub fn private_tempdir() -> io::Result<TempDir> {
    let directory = tempfile::tempdir()?;
    // iceoryx2's event setup can temporarily mask directory execute bits process-wide.
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))?;
    Ok(directory)
}

pub fn private_dir(parent: &Path, name: &str) -> io::Result<PathBuf> {
    let path = parent.join(name);
    fs::create_dir(&path)?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
    Ok(path)
}

impl TestDirectory {
    pub fn new() -> io::Result<Self> {
        let directory = private_tempdir()?;
        let ipc = private_dir(directory.path(), "ipc")?;
        Ok(Self {
            directory: Some(directory),
            ipc,
        })
    }

    pub fn path(&self) -> &Path {
        self.directory
            .as_ref()
            .expect("owned test directory")
            .path()
    }

    pub fn ipc(&self) -> &Path {
        &self.ipc
    }

    fn cleanup(&self) -> io::Result<()> {
        shm::cleanup_endpoint(&self.ipc)?;
        let config = shm::endpoint_config(&self.ipc)?;
        let mut occupied = false;
        Node::<ipc::Service>::list(&config, |_| {
            occupied = true;
            CallbackProgression::Stop
        })
        .map_err(io::Error::other)?;
        if occupied {
            return Err(io::Error::other(format!(
                "test namespace {} still has live IPC users",
                self.path().display(),
            )));
        }
        // This fixture owns the private namespace; all ports and child processes are gone.
        unsafe { iceoryx2::testing::remove_global_mgmt_segment::<ipc::Service>(&config) }
            .map_err(io::Error::other)?;
        Ok(())
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        if let Err(error) = self.cleanup() {
            let kept = self.directory.take().expect("owned test directory").keep();
            eprintln!("IPC cleanup failed: {error}; keeping {}", kept.display());
            if !std::thread::panicking() {
                panic!("private IPC test namespace was not cleaned up");
            }
        }
    }
}
