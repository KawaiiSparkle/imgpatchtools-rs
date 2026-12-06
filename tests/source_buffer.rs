use imgpatchtools_rs::core::blockimg::{
    commands::{builtin_registry, execute_command},
    context::{CommandContext, ParallelNewDataReader, PatchDataReader},
    stash::StashManager,
    transfer_list::parse_transfer_list,
};
use imgpatchtools_rs::util::{hash, io::BlockFile, progress::SilentProgress, rangeset::RangeSet};
use std::io::Write;
use tempfile::TempDir;

const BLOCK: usize = 4;

fn context(source: Option<&[u8]>, target: &[u8], patch: &[u8]) -> (TempDir, CommandContext) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    std::fs::write(path.join("target"), target).unwrap();
    std::fs::write(path.join("new"), []).unwrap();
    std::fs::write(path.join("patch"), patch).unwrap();
    let source = source.map(|data| {
        std::fs::write(path.join("source"), data).unwrap();
        BlockFile::open(&path.join("source"), BLOCK).unwrap()
    });
    let ctx = CommandContext::new(
        4, BLOCK, BlockFile::open(&path.join("target"), BLOCK).unwrap(), source,
        StashManager::new(&path.join("stash"), BLOCK, 0, 0).unwrap(),
        ParallelNewDataReader::open(&path.join("new")).unwrap(),
        PatchDataReader::open(&path.join("patch")).unwrap(),
        Box::new(SilentProgress::new()),
    );
    (dir, ctx)
}

fn ranges(text: &str) -> RangeSet { RangeSet::parse(text).unwrap() }

fn stash(ctx: &mut CommandContext, data: &[u8]) -> String {
    let id = hash::sha1_hex(data);
    ctx.stash.save(&id, data).unwrap();
    id
}

fn run(ctx: &mut CommandContext, line: &str) {
    let list = parse_transfer_list(&format!("4\n8\n0\n0\n{line}\n")).unwrap();
    execute_command(&builtin_registry(), ctx, &list.commands[0]).unwrap();
}

#[test]
fn mixed_source_scattered_before_stashes_without_truncation() {
    let (_dir, mut ctx) = context(Some(b"AAAAxxxxBBBB"), &[0; 24], &[]);
    let first = stash(&mut ctx, b"11112222");
    let second = stash(&mut ctx, b"33334444");
    let refs = vec![(first, ranges("4,0,1,3,4")), (second, ranges("4,2,3,5,6"))];
    let result = ctx.load_src_blocks(&ranges("4,0,1,2,3"), &refs,
        Some(&ranges("4,1,2,4,5")), Some(6)).unwrap();
    assert_eq!(result, b"1111AAAA33332222BBBB4444");
}

#[test]
fn source_map_uses_destination_offsets_and_infers_legacy_size() {
    let (_dir, mut ctx) = context(Some(b"AAAABBBB"), &[0; 16], &[]);
    let result = ctx.load_src_blocks(&ranges("2,0,2"), &[],
        Some(&ranges("4,1,2,3,4")), None).unwrap();
    assert_eq!(result, b"\0\0\0\0AAAA\0\0\0\0BBBB");
}

#[test]
fn no_source_image_reads_in_place_target() {
    let (_dir, mut ctx) = context(None, b"AAAABBBB", &[]);
    let result = ctx.load_src_blocks(&ranges("2,0,2"), &[], None, Some(2)).unwrap();
    assert_eq!(result, b"AAAABBBB");
}

#[test]
fn declared_buffer_size_rejects_bad_maps_and_direct_counts() {
    let (_dir, mut ctx) = context(Some(b"AAAABBBB"), &[0; 8], &[]);
    assert!(ctx.load_src_blocks(&ranges("2,0,2"), &[], None, Some(1)).is_err());
    assert!(ctx.load_src_blocks(&ranges("2,0,1"), &[], Some(&ranges("2,1,3")), Some(3)).is_err());
    assert!(ctx.load_src_blocks(&ranges("2,0,1"), &[], Some(&ranges("2,2,3")), Some(2)).is_err());
    let refs = vec![("missing".to_string(), ranges("2,1,2"))];
    assert!(ctx.load_src_blocks(&RangeSet::new(), &refs, None, Some(1)).is_err());
    assert!(ctx.load_src_blocks(&RangeSet::new(), &[], None, Some(u64::MAX)).is_err());
}

#[test]
fn missing_stash_keeps_declared_size_for_final_hash_verification() {
    let (_dir, mut ctx) = context(Some(b"AAAA"), &[0; 8], &[]);
    let refs = vec![("missing".to_string(), ranges("2,1,2"))];
    let result = ctx.load_src_blocks(&ranges("2,0,1"), &refs,
        Some(&ranges("2,0,1")), Some(2)).unwrap();
    assert_eq!(result, b"AAAA\0\0\0\0");
}

#[test]
fn stash_only_move_accepts_dash_source() {
    let (_dir, mut ctx) = context(None, &[0; 8], &[]);
    let id = stash(&mut ctx, b"AAAABBBB");
    run(&mut ctx, &format!("move {id} 2,0,2 2 - {id}:2,0,2"));
    assert_eq!(ctx.target.read_ranges(&ranges("2,0,2")).unwrap(), b"AAAABBBB");
}

#[test]
fn v2_move_without_hash_reads_source_not_target_indices() {
    let (_dir, mut ctx) = context(Some(b"AAAABBBBCCCC"), &[0; 12], &[]);
    let list = parse_transfer_list("2\n3\n0\n0\nmove 2,2,3 1 2,0,1\n").unwrap();
    execute_command(&builtin_registry(), &mut ctx, &list.commands[0]).unwrap();
    assert_eq!(ctx.target.read_ranges(&ranges("2,2,3")).unwrap(), b"AAAA");
}

fn compress(data: &[u8]) -> Vec<u8> {
    let mut enc = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::best());
    enc.write_all(data).unwrap();
    enc.finish().unwrap()
}

// One BSDIFF40 tuple adds source bytes to a zero diff, preserving the source.
fn identity_patch(size: usize) -> Vec<u8> {
    let ctrl = compress(&[(size as i64).to_le_bytes(), 0i64.to_le_bytes(), 0i64.to_le_bytes()].concat());
    let diff = compress(&vec![0; size]);
    let mut patch = b"BSDIFF40".to_vec();
    for value in [ctrl.len(), diff.len(), size] { patch.extend_from_slice(&(value as i64).to_le_bytes()); }
    patch.extend(ctrl); patch.extend(diff); patch.extend(compress(&[]));
    patch
}

#[test]
fn stash_only_bsdiff_and_imgdiff_accept_dash_source() {
    let patch = identity_patch(8);
    for op in ["bsdiff", "imgdiff"] {
        let (_dir, mut ctx) = context(None, &[0; 8], &patch);
        let id = stash(&mut ctx, b"AAAABBBB");
        run(&mut ctx, &format!("{op} 0 {} {id} {id} 2,0,2 2 - {id}:2,0,2", patch.len()));
        assert_eq!(ctx.target.read_ranges(&ranges("2,0,2")).unwrap(), b"AAAABBBB");
    }
}
