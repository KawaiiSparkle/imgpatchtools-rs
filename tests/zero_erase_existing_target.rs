//! Regression test: `zero` / `erase` must run even without a separate `--source`.
//!
//! `--source` is optional for in-place incremental updates: the target image is
//! the old data. The previous code treated "no source" as a full OTA and skipped
//! `zero`/`erase`, leaving stale data in the target.

use std::fs;
use std::path::Path;

use imgpatchtools_rs::core::blockimg::update::block_image_update;
use tempfile::tempdir;

const BS: usize = 4096;

fn write_ota(dir: &Path, cmd: &str) {
    fs::write(dir.join("system.transfer.list"), format!("4\n4\n0\n0\n{cmd}\n")).unwrap();
    fs::write(dir.join("system.new.dat"), b"").unwrap();
    fs::write(dir.join("system.patch.dat"), b"").unwrap();
}

#[test]
fn zero_clears_existing_target_without_source() {
    let td = tempdir().unwrap();
    let target = td.path().join("system.img");
    fs::write(&target, vec![0x58u8; 4 * BS]).unwrap();
    write_ota(td.path(), "zero 2,0,2");

    block_image_update(
        &target,
        &td.path().join("system.transfer.list"),
        &td.path().join("system.new.dat"),
        &td.path().join("system.patch.dat"),
        None,
        &td.path().join("stash"),
        false,
        None,
    )
    .unwrap();

    let data = fs::read(&target).unwrap();
    assert_eq!(data.len(), 4 * BS);
    assert!(
        data[..2 * BS].iter().all(|&b| b == 0),
        "blocks 0..2 should be zeroed by `zero`, found {:02x}",
        data[0]
    );
    assert!(data[2 * BS..].iter().all(|&b| b == 0x58));
}

#[test]
fn erase_clears_existing_target_without_source() {
    let td = tempdir().unwrap();
    let target = td.path().join("system.img");
    fs::write(&target, vec![0x58u8; 4 * BS]).unwrap();
    write_ota(td.path(), "erase 2,0,2");

    block_image_update(
        &target,
        &td.path().join("system.transfer.list"),
        &td.path().join("system.new.dat"),
        &td.path().join("system.patch.dat"),
        None,
        &td.path().join("stash"),
        false,
        None,
    )
    .unwrap();

    let data = fs::read(&target).unwrap();
    assert!(data[..2 * BS].iter().all(|&b| b == 0));
    assert!(data[2 * BS..].iter().all(|&b| b == 0x58));
}
