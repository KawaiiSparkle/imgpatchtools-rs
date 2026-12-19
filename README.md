# imgpatchtools-rs

[![Release](https://github.com/KawaiiSparkle/imgpatchtools-rs/actions/workflows/release.yml/badge.svg)](https://github.com/KawaiiSparkle/imgpatchtools-rs/actions/workflows/release.yml)
[![License: GPL-3.0](https://img.shields.io/badge/License-GPL--3.0-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)

A Rust implementation of the AOSP block-based OTA tools. Applies full and incremental
OTAs, applies `bsdiff` / `imgdiff` patches, and converts `.new.dat` payloads to raw
images. Output is byte-identical to the AOSP reference implementation.

English | [简体中文](README.zh-CN.md)

## Commands

| Command | Function |
| --- | --- |
| `blockimg update` | Apply a full or incremental block OTA to an image |
| `blockimg verify` | Verify an image against the hashes in a transfer list |
| `blockimg range-sha1` | Print the SHA-1 of block ranges |
| `sdat` | Convert `.new.dat(.br/.lzma)` + `transfer.list` to a raw image |
| `applypatch` | Apply one `bsdiff` or `imgdiff` patch to a file |
| `batch` | Apply a full OTA followed by incremental OTAs |

## Install

Prebuilt binaries for Linux (x86_64, aarch64), macOS (x86_64, aarch64) and Windows
(x86_64) are attached to [Releases](https://github.com/KawaiiSparkle/imgpatchtools-rs/releases),
together with `SHA256SUMS.txt`.

To build from source you need a recent stable Rust toolchain:

    cargo build --release

The binary is at `target/release/imgpatchtools-rs`.

## Usage

`imgpatchtools-rs --help` and `imgpatchtools-rs <command> --help` list every option.

Apply a full OTA. Put `system.transfer.list`, `system.new.dat(.br|.lzma)` and
`system.patch.dat` in the current directory:

    imgpatchtools-rs blockimg update system

Apply an incremental OTA against a previously extracted image:

    imgpatchtools-rs blockimg update system.img \
      system.transfer.list system.new.dat.br system.patch.dat \
      --source old-system.img

Convert `.new.dat(.br)` to a raw image (`sdat2img`):

    imgpatchtools-rs sdat system.transfer.list system.new.dat.br --out system.img

Apply a patch using the parameters in `update-script`:

    imgpatchtools-rs applypatch boot - --from-script

Apply a patch directly from an OTA zip:

    imgpatchtools-rs applypatch boot - --ota full_ota.zip

Apply a full OTA and a chain of incrementals:

    imgpatchtools-rs batch full_ota.zip inc_1.zip inc_2.zip --workdir ./work --output ./out

`blockimg update` deletes its input files after a successful run. Pass `--keep-inputs`
to keep them.

## Scope

Block-based OTAs only. `super.img` tooling and the Edify interpreter are out of
scope; see [lptools_builder](https://github.com/KawaiiSparkle/lptools_builder) for the
AOSP `lpmake` / `lpdump` / `lpunpack` binaries.

## Related projects

- [erfanoabdi/imgpatchtools](https://github.com/erfanoabdi/imgpatchtools) - C++ ports of
  `BlockImageUpdate` / `ApplyPatch` for Linux and macOS. Needs an already decompressed
  `.new.dat`; no Windows build, no `sdat` or `batch`.
- [xpirt/sdat2img](https://github.com/xpirt/sdat2img) - Python `.dat` to `.img` conversion.
- [Mrakorez/sdat-tools](https://github.com/Mrakorez/sdat-tools) - Rust `sdat2img` / `img2sdat`.

## License

GPL-3.0. See [LICENSE](LICENSE).
