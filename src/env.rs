use std::sync::Arc;

use libc::{self, c_int};

use crate::{ffi, Error};

/// An Env is an interface used by the rocksdb implementation to access
/// operating system functionality like the filesystem etc. Callers
/// may wish to provide a custom Env object when opening a database to
/// get fine gain control; e.g., to rate limit file system operations.
///
/// All Env implementations are safe for concurrent access from
/// multiple threads without any external synchronization.
///
/// Note: currently, C API behinds C++ API for various settings.
/// See also: `rocksdb/include/env.h`
#[derive(Clone)]
pub struct Env(pub(crate) Arc<EnvWrapper>);

pub(crate) struct EnvWrapper {
    pub(crate) inner: *mut ffi::rocksdb_env_t,
    pub(crate) encrypted: bool,
}

impl Drop for EnvWrapper {
    fn drop(&mut self) {
        unsafe {
            ffi::rocksdb_env_destroy(self.inner);
        }
    }
}

impl Env {
    /// Creates an AES-256-CTR encrypted environment with authenticated file headers.
    /// SST files use `.sst.enc` physical names. Pass logical `.sst` paths to RocksDB.
    /// The 32-byte key is copied by the native provider. File contents are not authenticated.
    /// Buffered IO is required; mmap, direct IO and WAL recycling are unsupported.
    #[cfg(feature = "encryption")]
    pub fn encrypted(key: &[u8; 32]) -> Result<Self, Error> {
        let env = unsafe {
            ffi_try!(ffi::rocksdb_create_aes256_encrypted_env(
                key.as_ptr().cast(),
                key.len(),
            ))
        };
        if env.is_null() {
            return Err(Error::new("Could not create encrypted Env".to_owned()));
        }
        Ok(Self(Arc::new(EnvWrapper {
            inner: env,
            encrypted: true,
        })))
    }

    /// Reads a deployment key: exactly 64 hexadecimal digits, optionally followed
    /// by LF or CRLF. The key is never included in errors or serialized options.
    #[cfg(feature = "encryption")]
    pub fn encrypted_from_file(path: impl AsRef<std::path::Path>) -> Result<Self, Error> {
        use std::io::Read;
        use zeroize::Zeroizing;
        let file = std::fs::File::open(path)
            .map_err(|e| Error::new(format!("Cannot open encryption key file: {e}")))?;
        let mut text = Zeroizing::new(Vec::new());
        file.take(67)
            .read_to_end(&mut text)
            .map_err(|e| Error::new(format!("Cannot read encryption key file: {e}")))?;
        let digits = text
            .strip_suffix(b"\r\n")
            .or_else(|| text.strip_suffix(b"\n"))
            .unwrap_or(&text);
        if digits.len() != 64 {
            return Err(Error::new(
                "Encryption key file must contain 64 hex digits".to_owned(),
            ));
        }
        let mut key = Zeroizing::new([0u8; 32]);
        for (i, pair) in digits.chunks_exact(2).enumerate() {
            let decode = |b: u8| match b {
                b'0'..=b'9' => Some(b - b'0'),
                b'a'..=b'f' => Some(b - b'a' + 10),
                b'A'..=b'F' => Some(b - b'A' + 10),
                _ => None,
            };
            key[i] = match (decode(pair[0]), decode(pair[1])) {
                (Some(a), Some(b)) => (a << 4) | b,
                _ => {
                    return Err(Error::new(
                        "Encryption key file contains non-hex digits".to_owned(),
                    ))
                }
            };
        }
        Self::encrypted(&key)
    }

    /// Returns default env
    pub fn new() -> Result<Self, Error> {
        let env = unsafe { ffi::rocksdb_create_default_env() };
        if env.is_null() {
            Err(Error::new("Could not create mem env".to_owned()))
        } else {
            Ok(Self(Arc::new(EnvWrapper {
                inner: env,
                encrypted: false,
            })))
        }
    }

    /// Returns a new environment that stores its data in memory and delegates
    /// all non-file-storage tasks to base_env.
    pub fn mem_env() -> Result<Self, Error> {
        let env = unsafe { ffi::rocksdb_create_mem_env() };
        if env.is_null() {
            Err(Error::new("Could not create mem env".to_owned()))
        } else {
            Ok(Self(Arc::new(EnvWrapper {
                inner: env,
                encrypted: false,
            })))
        }
    }

    /// Sets the number of background worker threads of a specific thread pool for this environment.
    /// `LOW` is the default pool.
    ///
    /// Default: 1
    pub fn set_background_threads(&mut self, num_threads: c_int) {
        unsafe {
            ffi::rocksdb_env_set_background_threads(self.0.inner, num_threads);
        }
    }

    /// Sets the size of the high priority thread pool that can be used to
    /// prevent compactions from stalling memtable flushes.
    pub fn set_high_priority_background_threads(&mut self, n: c_int) {
        unsafe {
            ffi::rocksdb_env_set_high_priority_background_threads(self.0.inner, n);
        }
    }

    /// Sets the size of the low priority thread pool that can be used to
    /// prevent compactions from stalling memtable flushes.
    pub fn set_low_priority_background_threads(&mut self, n: c_int) {
        unsafe {
            ffi::rocksdb_env_set_low_priority_background_threads(self.0.inner, n);
        }
    }

    /// Sets the size of the bottom priority thread pool that can be used to
    /// prevent compactions from stalling memtable flushes.
    pub fn set_bottom_priority_background_threads(&mut self, n: c_int) {
        unsafe {
            ffi::rocksdb_env_set_bottom_priority_background_threads(self.0.inner, n);
        }
    }

    /// Wait for all threads started by StartThread to terminate.
    pub fn join_all_threads(&mut self) {
        unsafe {
            ffi::rocksdb_env_join_all_threads(self.0.inner);
        }
    }

    /// Lowering IO priority for threads from the specified pool.
    pub fn lower_thread_pool_io_priority(&mut self) {
        unsafe {
            ffi::rocksdb_env_lower_thread_pool_io_priority(self.0.inner);
        }
    }

    /// Lowering IO priority for high priority thread pool.
    pub fn lower_high_priority_thread_pool_io_priority(&mut self) {
        unsafe {
            ffi::rocksdb_env_lower_high_priority_thread_pool_io_priority(self.0.inner);
        }
    }

    /// Lowering CPU priority for threads from the specified pool.
    pub fn lower_thread_pool_cpu_priority(&mut self) {
        unsafe {
            ffi::rocksdb_env_lower_thread_pool_cpu_priority(self.0.inner);
        }
    }

    /// Lowering CPU priority for high priority thread pool.
    pub fn lower_high_priority_thread_pool_cpu_priority(&mut self) {
        unsafe {
            ffi::rocksdb_env_lower_high_priority_thread_pool_cpu_priority(self.0.inner);
        }
    }
}

unsafe impl Send for EnvWrapper {}
unsafe impl Sync for EnvWrapper {}
