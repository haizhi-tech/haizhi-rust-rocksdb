#![cfg(feature = "encryption")]

use haizhi_rocksdb::{checkpoint::Checkpoint, DBCompressionType, Env, Options, SstFileWriter, DB};
use std::{fs, path::PathBuf};

fn root(label: &str) -> PathBuf {
    // Preserve evidence rather than deleting test databases on drop.
    let p = std::env::temp_dir().join(format!(
        "rocksdb-encryption-{}-{}-{}",
        label,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&p).unwrap();
    p
}

fn options(key: u8) -> Options {
    let env = Env::encrypted(&[key; 32]).unwrap();
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.set_compression_type(DBCompressionType::None);
    opts.set_env(&env);
    opts
}

#[test]
fn encrypted_flush_compact_reopen_and_wrong_key() {
    let path = root("reopen");
    let opts = options(37);
    let value = b"distinctive plaintext payload must never appear on disk";
    {
        let db = DB::open(&opts, &path).unwrap();
        for n in 0u32..1000 {
            db.put(n.to_be_bytes(), value).unwrap();
        }
        db.flush().unwrap();
        db.compact_range::<&[u8], &[u8]>(None, None);
        assert_eq!(db.get(500u32.to_be_bytes()).unwrap().unwrap(), value);
    }
    let files: Vec<_> = fs::read_dir(&path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(files
        .iter()
        .any(|p| p.to_string_lossy().ends_with(".sst.enc")));
    assert!(!files
        .iter()
        .any(|p| p.extension().is_some_and(|e| e == "sst")));
    for p in files.iter().filter(|p| p.is_file()) {
        let bytes = fs::read(p).unwrap();
        assert!(!bytes.windows(value.len()).any(|w| w == value));
    }
    assert!(DB::open(&options(38), &path).is_err());
    assert!(DB::open(&Options::default(), &path).is_err());
    let db = DB::open(&opts, &path).unwrap();
    assert_eq!(db.get(500u32.to_be_bytes()).unwrap().unwrap(), value);
    assert_eq!(DB::list_cf(&opts, &path).unwrap(), vec!["default"]);
}

#[test]
fn encrypted_wal_recovery() {
    let path = root("wal");
    let opts = options(41);
    {
        let db = DB::open(&opts, &path).unwrap();
        db.put(b"wal-key", b"wal-secret-value").unwrap();
        db.flush_wal(true).unwrap();
    }
    let db = DB::open(&opts, &path).unwrap();
    assert_eq!(db.get(b"wal-key").unwrap().unwrap(), b"wal-secret-value");
}

#[test]
fn encrypted_external_sst_and_checkpoint() {
    let path = root("ingest");
    let opts = options(43);
    let input = path.join("bulk_test.sst");
    {
        let mut writer = SstFileWriter::create(&opts);
        writer.open(&input).unwrap();
        writer.put(b"bulk-key", b"bulk-value").unwrap();
        writer.finish().unwrap();
    }
    assert!(path.join("bulk_test.sst.enc").exists());
    let db_path = path.join("db");
    let db = DB::open(&opts, &db_path).unwrap();
    db.ingest_external_file(vec![input]).unwrap();
    assert_eq!(db.get(b"bulk-key").unwrap().unwrap(), b"bulk-value");
    let snapshot = path.join("snapshot");
    Checkpoint::new(&db)
        .unwrap()
        .create_checkpoint(&snapshot)
        .unwrap();
    let restored = DB::open(&opts, &snapshot).unwrap();
    assert_eq!(restored.get(b"bulk-key").unwrap().unwrap(), b"bulk-value");
}

#[test]
fn corrupted_header_and_name_collision_fail() {
    let path = root("corrupt");
    let opts = options(47);
    {
        let db = DB::open(&opts, &path).unwrap();
        db.put(b"key", b"value").unwrap();
        db.flush().unwrap();
    }
    let sst = fs::read_dir(&path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.to_string_lossy().ends_with(".sst.enc"))
        .unwrap();
    let original = fs::read(&sst).unwrap();
    let mut damaged = original.clone();
    damaged[20] ^= 1;
    fs::write(&sst, &damaged).unwrap();
    assert!(DB::open(&opts, &path)
        .and_then(|db| db.get(b"key"))
        .is_err());
    fs::write(&sst, &original).unwrap();
    let logical = PathBuf::from(sst.to_string_lossy().trim_end_matches(".enc"));
    fs::write(logical, b"conflict").unwrap();
    assert!(DB::open(&opts, &path).is_err());
}

#[test]
fn encrypted_cf_export_import_with_raw_transfer() {
    use haizhi_rocksdb::checkpoint::ExportImportFilesMetaData;
    let path = root("cf-export");
    let opts = options(53);
    let mut source = DB::open(&opts, path.join("source")).unwrap();
    source.create_cf("records", &opts).unwrap();
    let cf = source.cf_handle("records").unwrap();
    source.put_cf(&cf, b"export-key", b"export-value").unwrap();
    source.flush_cf(&cf).unwrap();
    let export = path.join("export");
    let metadata = Checkpoint::new(&source)
        .unwrap()
        .export_column_family(&cf, &export)
        .unwrap();
    metadata.save(path.join("metadata.json")).unwrap();
    let received = path.join("received");
    fs::create_dir(&received).unwrap();
    for entry in fs::read_dir(&export).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), received.join(entry.file_name())).unwrap();
    }
    let imported = ExportImportFilesMetaData::load(
        path.join("metadata.json"),
        received.to_string_lossy().into_owned(),
    )
    .unwrap();
    let mut target = DB::open(&opts, path.join("target")).unwrap();
    target
        .create_cf_with_import("records", &opts, &imported)
        .unwrap();
    assert_eq!(
        target
            .get_cf(&target.cf_handle("records").unwrap(), b"export-key")
            .unwrap()
            .unwrap(),
        b"export-value"
    );
}

#[test]
fn encrypted_transaction_commit_rollback_and_reopen() {
    use haizhi_rocksdb::{TransactionDB, TransactionDBOptions};
    let path = root("transaction");
    let opts = options(59);
    {
        let db: TransactionDB =
            TransactionDB::open(&opts, &TransactionDBOptions::default(), &path).unwrap();
        let tx = db.transaction();
        tx.put(b"committed", b"value").unwrap();
        tx.commit().unwrap();
        let tx = db.transaction();
        tx.put(b"rolled-back", b"value").unwrap();
        tx.rollback().unwrap();
        assert!(db.get(b"rolled-back").unwrap().is_none());
    }
    let db: TransactionDB =
        TransactionDB::open(&opts, &TransactionDBOptions::default(), &path).unwrap();
    assert_eq!(db.get(b"committed").unwrap().unwrap(), b"value");
    assert!(db.get(b"rolled-back").unwrap().is_none());
}

#[test]
fn encrypted_overlapping_ingest_with_move() {
    use haizhi_rocksdb::IngestExternalFileOptions;
    let path = root("global-seqno");
    let opts = options(61);
    let input = path.join("input.sst");
    let mut writer = SstFileWriter::create(&opts);
    writer.open(&input).unwrap();
    writer.put(b"key", b"imported").unwrap();
    writer.finish().unwrap();
    let db = DB::open(&opts, path.join("db")).unwrap();
    db.put(b"key", b"original").unwrap();
    db.flush().unwrap();
    let mut ingest = IngestExternalFileOptions::default();
    ingest.set_allow_global_seqno(true);
    ingest.set_move_files(true);
    db.ingest_external_file_opts(&ingest, vec![input]).unwrap();
    assert_eq!(db.get(b"key").unwrap().unwrap(), b"imported");
    drop(db);
    let db = DB::open(&opts, path.join("db")).unwrap();
    assert_eq!(db.get(b"key").unwrap().unwrap(), b"imported");
}

#[test]
fn deployment_key_file_validation() {
    let path = root("key-file").join("key");
    assert!(Env::encrypted_from_file(&path).is_err());
    for invalid in ["", "012345", &"g".repeat(64), &"0".repeat(67)] {
        fs::write(&path, invalid).unwrap();
        assert!(Env::encrypted_from_file(&path).is_err());
    }
    fs::write(&path, format!("{}\n", "3b".repeat(32))).unwrap();
    let env = Env::encrypted_from_file(&path).unwrap();
    let mut opts = Options::default();
    opts.set_env(&env);
    assert!(opts.is_encrypted());
}
