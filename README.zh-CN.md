# imgpatchtools-rs

[![Release](https://github.com/KawaiiSparkle/imgpatchtools-rs/actions/workflows/release.yml/badge.svg)](https://github.com/KawaiiSparkle/imgpatchtools-rs/actions/workflows/release.yml)
[![License: GPL-3.0](https://img.shields.io/badge/License-GPL--3.0-blue.svg)](https://www.gnu.org/licenses/gpl-3.0)

AOSP 传统块式 OTA 工具的 Rust 实现。支持全量和增量 OTA、`bsdiff` / `imgdiff` 补丁，
以及把 `.new.dat` 转成原始镜像，输出与 AOSP 参考实现逐字节一致。

[English](README.md) | 简体中文

## 命令

| 命令 | 功能 |
| --- | --- |
| `blockimg update` | 对镜像应用全量或增量块式 OTA |
| `blockimg verify` | 按 transfer list 里的哈希校验镜像 |
| `blockimg range-sha1` | 计算指定块范围的 SHA-1 |
| `sdat` | 把 `.new.dat(.br/.lzma)` + `transfer.list` 转成原始镜像 |
| `applypatch` | 对单个文件应用 `bsdiff` 或 `imgdiff` 补丁 |
| `batch` | 依次应用全量 OTA 和多个增量 OTA |

## 安装

Linux（x86_64、aarch64）、macOS（x86_64、aarch64）、Windows（x86_64）的预编译二进制
见 [Releases](https://github.com/KawaiiSparkle/imgpatchtools-rs/releases)，附 `SHA256SUMS.txt`。

从源码构建需要较新的稳定版 Rust 工具链：

    cargo build --release

产物在 `target/release/imgpatchtools-rs`。

## 用法

`imgpatchtools-rs --help` 和 `imgpatchtools-rs <command> --help` 会列出全部参数。

应用全量 OTA。把 `system.transfer.list`、`system.new.dat(.br|.lzma)`、`system.patch.dat`
放在当前目录：

    imgpatchtools-rs blockimg update system

基于已提取的旧镜像应用增量 OTA：

    imgpatchtools-rs blockimg update system.img \
      system.transfer.list system.new.dat.br system.patch.dat \
      --source old-system.img

把 `.new.dat(.br)` 转成原始镜像（sdat2img）：

    imgpatchtools-rs sdat system.transfer.list system.new.dat.br --out system.img

按 `update-script` 里的参数应用补丁：

    imgpatchtools-rs applypatch boot - --from-script

直接从 OTA zip 里读参数和补丁：

    imgpatchtools-rs applypatch boot - --ota full_ota.zip

应用一个全量 OTA 加一串增量 OTA：

    imgpatchtools-rs batch full_ota.zip inc_1.zip inc_2.zip --workdir ./work --output ./out

`blockimg update` 成功后默认删除输入文件，加 `--keep-inputs` 可保留。

## 范围

只处理块式 OTA。`super.img` 工具和完整 Edify 解释器不在范围内；AOSP 的 `lpmake` /
`lpdump` / `lpunpack` 见 [lptools_builder](https://github.com/KawaiiSparkle/lptools_builder)。

## 相关项目

- [erfanoabdi/imgpatchtools](https://github.com/erfanoabdi/imgpatchtools)：`BlockImageUpdate` /
  `ApplyPatch` 的 C++ 移植，支持 Linux 和 macOS。需要事先解压好的 `.new.dat`，
  没有 Windows 构建，也没有 `sdat` 和 `batch`。
- [xpirt/sdat2img](https://github.com/xpirt/sdat2img)：Python 版 `.dat` 转 `.img`。
- [Mrakorez/sdat-tools](https://github.com/Mrakorez/sdat-tools)：Rust 版 `sdat2img` / `img2sdat`。

## 许可证

GPL-3.0，详见 [LICENSE](LICENSE)。
