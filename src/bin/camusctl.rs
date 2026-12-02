//! Command-line operational tool for inspecting, verifying, repairing, dumping,
//! and purging Camus storage roots.

use camus::ops::{
    self, CompactMode, PendingRepairs, PurgeReport, PurgeTarget, RepairOptions, RepairReport,
    RootInspection, VerifyLevel, VerifyReport,
};
use camus::{Capacity, Config, Error, ErrorKind, FullPolicy, ReadLimits, RecordId, StreamId};
use std::env;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

const EXIT_OK: u8 = 0;
const EXIT_ERROR: u8 = 1;
const EXIT_USAGE: u8 = 2;
const EXIT_IN_USE: u8 = 3;
const EXIT_CORRUPTION: u8 = 4;

const DEFAULT_DUMP_LIMIT: usize = 64;
const DEFAULT_DUMP_MAX_BYTES: u64 = 16 * 1024 * 1024;
const PREVIEW_BYTES: usize = 64;

fn main() -> ExitCode {
    match run(env::args_os().skip(1).collect()) {
        Ok(output) => {
            let _ = io::stdout().write_all(output.as_bytes());
            ExitCode::from(EXIT_OK)
        }
        Err(CliFailure::Help(text)) => {
            let _ = io::stdout().write_all(text.as_bytes());
            ExitCode::from(EXIT_OK)
        }
        Err(CliFailure::Usage(message)) => {
            let _ = writeln!(io::stderr(), "error: {message}\n\n{}", usage_text());
            ExitCode::from(EXIT_USAGE)
        }
        Err(CliFailure::Camus { error, json }) => {
            if json {
                let _ = writeln!(
                    io::stderr(),
                    "{{\"ok\":false,\"error_kind\":\"{}\",\"message\":\"{}\"}}",
                    error.kind().as_str(),
                    json_escape(&error.to_string())
                );
            } else {
                let _ = writeln!(io::stderr(), "error ({}): {error}", error.kind().as_str());
            }
            ExitCode::from(exit_code_for(&error))
        }
    }
}

enum CliFailure {
    Help(String),
    Usage(String),
    Camus { error: Error, json: bool },
}

enum Command {
    Inspect {
        root: PathBuf,
        json: bool,
    },
    Verify {
        root: PathBuf,
        level: VerifyLevel,
        json: bool,
    },
    Repair {
        config: Config,
        options: RepairOptions,
        json: bool,
    },
    Dump {
        root: PathBuf,
        stream_id: StreamId,
        after: Option<RecordId>,
        limits: ReadLimits,
        include_bytes: bool,
        json: bool,
    },
    Purge {
        config: Config,
        stream_id: StreamId,
        target: PurgeTarget,
        json: bool,
    },
}

fn exit_code_for(error: &Error) -> u8 {
    match error.kind() {
        ErrorKind::RootInUse => EXIT_IN_USE,
        ErrorKind::Corruption => EXIT_CORRUPTION,
        _ => EXIT_ERROR,
    }
}

fn run(args: Vec<OsString>) -> Result<String, CliFailure> {
    let command = parse_args(args)?;
    match command {
        Command::Inspect { root, json } => {
            let report = ops::inspect(root).map_err(|error| CliFailure::Camus { error, json })?;
            Ok(if json {
                format_inspect_json(&report)
            } else {
                format_inspect_human(&report)
            })
        }
        Command::Verify { root, level, json } => {
            let report =
                ops::verify(root, level).map_err(|error| CliFailure::Camus { error, json })?;
            Ok(if json {
                format_verify_json(&report)
            } else {
                format_verify_human(&report)
            })
        }
        Command::Repair {
            config,
            options,
            json,
        } => {
            let report = ops::repair_with_config(config, options)
                .map_err(|error| CliFailure::Camus { error, json })?;
            Ok(if json {
                format_repair_json(&report)
            } else {
                format_repair_human(&report)
            })
        }
        Command::Dump {
            root,
            stream_id,
            after,
            limits,
            include_bytes,
            json,
        } => {
            let records = ops::dump_stream(root, stream_id, after, limits)
                .map_err(|error| CliFailure::Camus { error, json })?;
            Ok(if json {
                format_dump_json(stream_id, &records, include_bytes)
            } else {
                format_dump_human(stream_id, &records, include_bytes)
            })
        }
        Command::Purge {
            config,
            stream_id,
            target,
            json,
        } => {
            let report = ops::purge_stream_with_config(config, stream_id, target)
                .map_err(|error| CliFailure::Camus { error, json })?;
            Ok(if json {
                format_purge_json(&report)
            } else {
                format_purge_human(&report)
            })
        }
    }
}

fn parse_args(args: Vec<OsString>) -> Result<Command, CliFailure> {
    let Some(first) = args.first() else {
        return Err(CliFailure::Usage("missing subcommand".to_string()));
    };
    let subcommand = first
        .to_str()
        .ok_or_else(|| CliFailure::Usage("subcommand must be valid UTF-8".to_string()))?;
    match subcommand {
        "-h" | "--help" | "help" => Err(CliFailure::Help(usage_text())),
        "-V" | "--version" | "version" => Err(CliFailure::Help(format!(
            "camusctl {}\n",
            env!("CARGO_PKG_VERSION")
        ))),
        "inspect" => parse_inspect(&args[1..]),
        "verify" => parse_verify(&args[1..]),
        "repair" => parse_repair(&args[1..]),
        "dump" => parse_dump(&args[1..]),
        "purge" => parse_purge(&args[1..]),
        other => Err(CliFailure::Usage(format!("unknown subcommand `{other}`"))),
    }
}

fn parse_inspect(args: &[OsString]) -> Result<Command, CliFailure> {
    let mut root = None;
    let mut json = false;
    for arg in args {
        match arg.to_str() {
            Some("-h" | "--help") => return Err(CliFailure::Help(usage_text())),
            Some("--json") => json = true,
            Some(flag) if flag.starts_with('-') => {
                return Err(CliFailure::Usage(format!(
                    "unknown flag `{flag}` for `inspect`"
                )));
            }
            _ => set_root(&mut root, arg)?,
        }
    }
    Ok(Command::Inspect {
        root: require_root(root)?,
        json,
    })
}

fn parse_verify(args: &[OsString]) -> Result<Command, CliFailure> {
    let mut root = None;
    let mut level = None;
    let mut json = false;
    for arg in args {
        match arg.to_str() {
            Some("-h" | "--help") => return Err(CliFailure::Help(usage_text())),
            Some("--json") => json = true,
            Some("--metadata-only") => set_verify_level(&mut level, VerifyLevel::Structure)?,
            Some("--pending-only") => set_verify_level(&mut level, VerifyLevel::PendingPayloads)?,
            Some("--full") => set_verify_level(&mut level, VerifyLevel::Full)?,
            Some(flag) if flag.starts_with('-') => {
                return Err(CliFailure::Usage(format!(
                    "unknown flag `{flag}` for `verify`"
                )));
            }
            _ => set_root(&mut root, arg)?,
        }
    }
    Ok(Command::Verify {
        root: require_root(root)?,
        level: level.unwrap_or(VerifyLevel::Full),
        json,
    })
}

fn set_verify_level(slot: &mut Option<VerifyLevel>, next: VerifyLevel) -> Result<(), CliFailure> {
    if slot.replace(next).is_some() {
        return Err(CliFailure::Usage(
            "at most one of `--metadata-only`, `--pending-only`, or `--full` may be specified"
                .to_string(),
        ));
    }
    Ok(())
}

#[derive(Default)]
struct CapacityCliFlags {
    capacity_bytes: Option<u64>,
    spool: bool,
    max_release_records: Option<usize>,
}

impl CapacityCliFlags {
    fn build_config(self, root: PathBuf) -> Result<Config, CliFailure> {
        if self.spool && self.capacity_bytes.is_none() {
            return Err(CliFailure::Usage(
                "`--spool` requires `--capacity-bytes <n>`".to_string(),
            ));
        }
        let mut cfg = match (self.capacity_bytes, self.spool) {
            (Some(total_bytes), true) => Config::spool(root, total_bytes, FullPolicy::RejectNew),
            (Some(total_bytes), false) => Config::new(
                root,
                Capacity::Bounded {
                    total_bytes,
                    when_full: FullPolicy::RejectNew,
                },
            ),
            (None, _) => Config::new(root, Capacity::Unbounded),
        };
        if let Some(max_release_records) = self.max_release_records {
            cfg = cfg.with_max_release_records(max_release_records);
        }
        Ok(cfg)
    }
}

fn parse_repair(args: &[OsString]) -> Result<Command, CliFailure> {
    let mut root = None;
    let mut reclaim = true;
    let mut compact = None;
    let mut cap = CapacityCliFlags::default();
    let mut json = false;
    let mut index = 0;
    while index < args.len() {
        match args[index].to_str() {
            Some("-h" | "--help") => return Err(CliFailure::Help(usage_text())),
            Some("--json") => json = true,
            Some("--no-reclaim") => reclaim = false,
            Some("--no-compact") => set_compact_mode(&mut compact, CompactMode::None)?,
            Some("--force-compact") => set_compact_mode(&mut compact, CompactMode::Force)?,
            Some("--spool") => cap.spool = true,
            Some("--capacity-bytes") => {
                index += 1;
                cap.capacity_bytes = Some(parse_u64_arg(args, index, "--capacity-bytes")?);
            }
            Some("--max-release-records") => {
                index += 1;
                let parsed = parse_u64_arg(args, index, "--max-release-records")?;
                cap.max_release_records = Some(usize::try_from(parsed).map_err(|_| {
                    CliFailure::Usage("`--max-release-records` does not fit usize".to_string())
                })?);
            }
            Some(flag) if flag.starts_with('-') => {
                return Err(CliFailure::Usage(format!(
                    "unknown flag `{flag}` for `repair`"
                )));
            }
            _ => set_root(&mut root, &args[index])?,
        }
        index += 1;
    }
    let options = RepairOptions::new()
        .with_reclaim(reclaim)
        .with_compact_manifest(compact.unwrap_or(CompactMode::ShrinkOnly));
    let config = cap.build_config(require_root(root)?)?;
    Ok(Command::Repair {
        config,
        options,
        json,
    })
}

fn set_compact_mode(slot: &mut Option<CompactMode>, next: CompactMode) -> Result<(), CliFailure> {
    if slot.replace(next).is_some() {
        return Err(CliFailure::Usage(
            "`--no-compact` and `--force-compact` cannot be combined".to_string(),
        ));
    }
    Ok(())
}

fn parse_dump(args: &[OsString]) -> Result<Command, CliFailure> {
    let mut root = None;
    let mut stream_id = None;
    let mut after = None;
    let mut max_records = DEFAULT_DUMP_LIMIT;
    let mut max_bytes = DEFAULT_DUMP_MAX_BYTES;
    let mut include_bytes = false;
    let mut json = false;

    let mut index = 0;
    while index < args.len() {
        match args[index].to_str() {
            Some("-h" | "--help") => return Err(CliFailure::Help(usage_text())),
            Some("--json") => json = true,
            Some("--include-bytes") => include_bytes = true,
            Some("--stream") => {
                index += 1;
                stream_id = Some(StreamId::new(parse_u64_arg(args, index, "--stream")?));
            }
            Some("--after") => {
                index += 1;
                let value = require_str_arg(args, index, "--after")?;
                let parsed = ops::parse_record_id(value)
                    .map_err(|error| CliFailure::Usage(error.to_string()))?;
                after = Some(parsed);
            }
            Some("--limit") => {
                index += 1;
                let parsed = parse_u64_arg(args, index, "--limit")?;
                max_records = usize::try_from(parsed)
                    .map_err(|_| CliFailure::Usage("`--limit` does not fit usize".to_string()))?;
                if max_records == 0 {
                    return Err(CliFailure::Usage(
                        "`--limit` must be greater than zero".to_string(),
                    ));
                }
            }
            Some("--max-bytes") => {
                index += 1;
                max_bytes = parse_u64_arg(args, index, "--max-bytes")?;
            }
            Some(flag) if flag.starts_with('-') => {
                return Err(CliFailure::Usage(format!(
                    "unknown flag `{flag}` for `dump`"
                )));
            }
            _ => set_root(&mut root, &args[index])?,
        }
        index += 1;
    }

    let stream_id = stream_id
        .ok_or_else(|| CliFailure::Usage("`dump` requires `--stream <id>`".to_string()))?;
    Ok(Command::Dump {
        root: require_root(root)?,
        stream_id,
        after,
        limits: ReadLimits::new(max_records, max_bytes),
        include_bytes,
        json,
    })
}

fn parse_purge(args: &[OsString]) -> Result<Command, CliFailure> {
    let mut root = None;
    let mut stream_id = None;
    let mut target = None;
    let mut cap = CapacityCliFlags::default();
    let mut json = false;

    let mut index = 0;
    while index < args.len() {
        match args[index].to_str() {
            Some("-h" | "--help") => return Err(CliFailure::Help(usage_text())),
            Some("--json") => json = true,
            Some("--spool") => cap.spool = true,
            Some("--capacity-bytes") => {
                index += 1;
                cap.capacity_bytes = Some(parse_u64_arg(args, index, "--capacity-bytes")?);
            }
            Some("--max-release-records") => {
                index += 1;
                let parsed = parse_u64_arg(args, index, "--max-release-records")?;
                cap.max_release_records = Some(usize::try_from(parsed).map_err(|_| {
                    CliFailure::Usage("`--max-release-records` does not fit usize".to_string())
                })?);
            }
            Some("--stream") => {
                index += 1;
                stream_id = Some(StreamId::new(parse_u64_arg(args, index, "--stream")?));
            }
            Some("--records") => {
                index += 1;
                let count = parse_u64_arg(args, index, "--records")?;
                set_purge_target(&mut target, PurgeTarget::OldestRecords(count))?;
            }
            Some("--bytes") => {
                index += 1;
                let bytes = parse_u64_arg(args, index, "--bytes")?;
                set_purge_target(&mut target, PurgeTarget::OldestEncodedBytes(bytes))?;
            }
            Some("--all") => set_purge_target(&mut target, PurgeTarget::All)?,
            Some(flag) if flag.starts_with('-') => {
                return Err(CliFailure::Usage(format!(
                    "unknown flag `{flag}` for `purge`"
                )));
            }
            _ => set_root(&mut root, &args[index])?,
        }
        index += 1;
    }

    let stream_id = stream_id
        .ok_or_else(|| CliFailure::Usage("`purge` requires `--stream <id>`".to_string()))?;
    let target = target.ok_or_else(|| {
        CliFailure::Usage(
            "`purge` requires exactly one of `--records <n>`, `--bytes <n>`, or `--all`"
                .to_string(),
        )
    })?;
    let config = cap.build_config(require_root(root)?)?;
    Ok(Command::Purge {
        config,
        stream_id,
        target,
        json,
    })
}

fn set_purge_target(slot: &mut Option<PurgeTarget>, next: PurgeTarget) -> Result<(), CliFailure> {
    if slot.replace(next).is_some() {
        return Err(CliFailure::Usage(
            "specify at most one of `--records`, `--bytes`, or `--all`".to_string(),
        ));
    }
    Ok(())
}

fn set_root(slot: &mut Option<PathBuf>, value: &OsString) -> Result<(), CliFailure> {
    if slot.is_some() {
        return Err(CliFailure::Usage(
            "unexpected extra positional argument".to_string(),
        ));
    }
    *slot = Some(PathBuf::from(value));
    Ok(())
}

fn require_root(root: Option<PathBuf>) -> Result<PathBuf, CliFailure> {
    root.ok_or_else(|| CliFailure::Usage("missing `<root>` path".to_string()))
}

fn require_str_arg<'a>(
    args: &'a [OsString],
    index: usize,
    flag: &str,
) -> Result<&'a str, CliFailure> {
    let value = args
        .get(index)
        .ok_or_else(|| CliFailure::Usage(format!("missing value for `{flag}`")))?;
    value
        .to_str()
        .ok_or_else(|| CliFailure::Usage(format!("value for `{flag}` must be valid UTF-8")))
}

fn parse_u64_arg(args: &[OsString], index: usize, flag: &str) -> Result<u64, CliFailure> {
    let raw = require_str_arg(args, index, flag)?;
    raw.parse::<u64>()
        .map_err(|_| CliFailure::Usage(format!("invalid unsigned integer `{raw}` for `{flag}`")))
}

fn usage_text() -> String {
    concat!(
        "Usage:\n",
        "  camusctl inspect <root> [--json]\n",
        "  camusctl verify  <root> [--full | --pending-only | --metadata-only] [--json]\n",
        "  camusctl repair  <root> [--no-reclaim] [--no-compact | --force-compact] [--capacity-bytes <n> [--spool] [--max-release-records <n>]] [--json]\n",
        "  camusctl dump    <root> --stream <id> [--after <record-id-hex>] [--limit <n>] [--max-bytes <n>] [--include-bytes] [--json]\n",
        "  camusctl purge   <root> --stream <id> (--records <n> | --bytes <n> | --all) [--capacity-bytes <n> [--spool] [--max-release-records <n>]] [--json]\n",
        "\n",
        "Exit codes:\n",
        "  0  Success\n",
        "  1  I/O or operational error\n",
        "  2  Invalid CLI usage\n",
        "  3  Storage root is currently locked by an active writer\n",
        "  4  On-disk corruption detected\n",
    )
    .to_string()
}

fn format_inspect_human(report: &RootInspection) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "root_id:               {}", report.root_id_hex);
    let _ = writeln!(out, "actual_file_bytes:     {}", report.actual_file_bytes);
    let _ = writeln!(out, "raw_disk_bytes:        {}", report.raw_disk_bytes);
    let _ = writeln!(
        out,
        "manifest_bytes:        {} (checkpoint={}, log={}, frames={})",
        report
            .checkpoint_bytes
            .saturating_add(report.manifest_log_bytes),
        report.checkpoint_bytes,
        report.manifest_log_bytes,
        report.manifest_frames
    );
    let _ = writeln!(out, "next_segment_id:       {}", report.next_segment_id);
    let _ = writeln!(
        out,
        "active_segment_id:     {}",
        report
            .active_segment_id
            .map_or_else(|| "none".to_string(), |id| id.to_string())
    );
    let _ = writeln!(out, "durable_streams:       {}", report.durable_streams);
    let _ = writeln!(
        out,
        "pending_records:       {} ({} payload bytes)",
        report.pending_records, report.pending_payload_bytes
    );
    let _ = writeln!(
        out,
        "reclaimable_segments:  {} ({} bytes)",
        report.reclaimable_segments, report.reclaimable_bytes
    );
    write_pending_repairs_human(&mut out, &report.pending_repairs);

    if !report.segments.is_empty() {
        let _ = writeln!(out, "\nsegments ({}):", report.segments.len());
        for seg in &report.segments {
            let pinning = if seg.pinning_streams.is_empty() {
                "none".to_string()
            } else {
                seg.pinning_streams
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            };
            let _ = writeln!(
                out,
                "  segment={} state={} bytes={} epochs={} records={}/{} unreleased_payload_bytes={} pinning_streams=[{}]",
                seg.segment_id,
                seg.state,
                seg.file_bytes,
                seg.epochs,
                seg.unreleased_records,
                seg.total_records,
                seg.unreleased_payload_bytes,
                pinning
            );
        }
    }

    if !report.streams.is_empty() {
        let _ = writeln!(out, "\nstreams ({}):", report.streams.len());
        for stream in &report.streams {
            let range = match (
                stream.oldest_pending_sequence,
                stream.newest_pending_sequence,
            ) {
                (Some(oldest), Some(newest)) => format!("{oldest}..={newest}"),
                _ => "empty".to_string(),
            };
            let oldest_seg = stream
                .oldest_segment_id
                .map_or_else(|| "none".to_string(), |id| id.to_string());
            let _ = writeln!(
                out,
                "  stream={} highwater={} pending={} ({} B) range={} oldest_segment={} segment_span={}",
                stream.stream_id,
                stream.highwater_sequence,
                stream.pending_records,
                stream.pending_payload_bytes,
                range,
                oldest_seg,
                stream.segment_span
            );
        }
    }
    out
}

fn format_inspect_json(report: &RootInspection) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        concat!(
            "{{\"ok\":true",
            ",\"root_id\":\"{}\"",
            ",\"actual_file_bytes\":{}",
            ",\"raw_disk_bytes\":{}",
            ",\"checkpoint_bytes\":{}",
            ",\"manifest_log_bytes\":{}",
            ",\"manifest_frames\":{}",
            ",\"next_segment_id\":{}",
            ",\"active_segment_id\":{}",
            ",\"durable_streams\":{}",
            ",\"pending_records\":{}",
            ",\"pending_payload_bytes\":{}",
            ",\"reclaimable_segments\":{}",
            ",\"reclaimable_bytes\":{}",
            ",\"pending_repairs\":{}"
        ),
        report.root_id_hex,
        report.actual_file_bytes,
        report.raw_disk_bytes,
        report.checkpoint_bytes,
        report.manifest_log_bytes,
        report.manifest_frames,
        report.next_segment_id,
        opt_u64_json(report.active_segment_id),
        report.durable_streams,
        report.pending_records,
        report.pending_payload_bytes,
        report.reclaimable_segments,
        report.reclaimable_bytes,
        pending_repairs_json(&report.pending_repairs),
    );
    out.push_str(",\"segments\":[");
    for (idx, seg) in report.segments.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let pinning = seg
            .pinning_streams
            .iter()
            .map(|id| id.get().to_string())
            .collect::<Vec<_>>()
            .join(",");
        let _ = write!(
            out,
            concat!(
                "{{\"segment_id\":{}",
                ",\"state\":\"{}\"",
                ",\"created_at_unix_millis\":{}",
                ",\"file_bytes\":{}",
                ",\"raw_file_bytes\":{}",
                ",\"epochs\":{}",
                ",\"total_records\":{}",
                ",\"unreleased_records\":{}",
                ",\"unreleased_payload_bytes\":{}",
                ",\"pinning_streams\":[{}]}}"
            ),
            seg.segment_id,
            seg.state.as_str(),
            seg.created_at_unix_millis,
            seg.file_bytes,
            seg.raw_file_bytes,
            seg.epochs,
            seg.total_records,
            seg.unreleased_records,
            seg.unreleased_payload_bytes,
            pinning
        );
    }
    out.push_str("],\"streams\":[");
    for (idx, stream) in report.streams.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            concat!(
                "{{\"stream_id\":{}",
                ",\"highwater_sequence\":{}",
                ",\"pending_records\":{}",
                ",\"pending_payload_bytes\":{}",
                ",\"oldest_pending_sequence\":{}",
                ",\"newest_pending_sequence\":{}",
                ",\"oldest_segment_id\":{}",
                ",\"segment_span\":{}}}"
            ),
            stream.stream_id.get(),
            stream.highwater_sequence,
            stream.pending_records,
            stream.pending_payload_bytes,
            opt_u64_json(stream.oldest_pending_sequence),
            opt_u64_json(stream.newest_pending_sequence),
            opt_u64_json(stream.oldest_segment_id),
            stream.segment_span
        );
    }
    out.push_str("]}\n");
    out
}

fn format_verify_human(report: &VerifyReport) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "status:                  ok");
    let _ = writeln!(out, "level:                   {}", report.level);
    let _ = writeln!(out, "segments_verified:       {}", report.segments_verified);
    let _ = writeln!(out, "records_verified:        {}", report.records_verified);
    let _ = writeln!(
        out,
        "payload_records_checked: {}",
        report.payload_records_verified
    );
    let _ = writeln!(
        out,
        "metadata_bytes_checked:  {}",
        report.metadata_bytes_verified
    );
    let _ = writeln!(
        out,
        "payload_bytes_checked:   {}",
        report.payload_bytes_verified
    );
    let _ = writeln!(
        out,
        "elapsed_ms:              {:.3}",
        report.elapsed.as_secs_f64() * 1_000.0
    );
    write_pending_repairs_human(&mut out, &report.pending_repairs);
    out
}

fn format_verify_json(report: &VerifyReport) -> String {
    format!(
        concat!(
            "{{\"ok\":true",
            ",\"level\":\"{}\"",
            ",\"segments_verified\":{}",
            ",\"records_verified\":{}",
            ",\"payload_records_verified\":{}",
            ",\"metadata_bytes_verified\":{}",
            ",\"payload_bytes_verified\":{}",
            ",\"elapsed_nanos\":{}",
            ",\"pending_repairs\":{}}}\n"
        ),
        report.level.as_str(),
        report.segments_verified,
        report.records_verified,
        report.payload_records_verified,
        report.metadata_bytes_verified,
        report.payload_bytes_verified,
        report.elapsed.as_nanos(),
        pending_repairs_json(&report.pending_repairs),
    )
}

fn format_repair_human(report: &RepairReport) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "root_id:                     {}", report.root_id_hex);
    let _ = writeln!(
        out,
        "repaired_manifest_tails:     {}",
        report.recovery.repaired_manifest_tails
    );
    let _ = writeln!(
        out,
        "repaired_active_tails:       {}",
        report.recovery.repaired_active_tails
    );
    let _ = writeln!(
        out,
        "completed_segment_seals:     {}",
        report.recovery.completed_segment_seals
    );
    let _ = writeln!(
        out,
        "completed_segment_deletions: {}",
        report.recovery.completed_segment_deletions
    );
    let _ = writeln!(
        out,
        "removed_temporary_files:     {}",
        report.recovery.removed_temporary_files
    );
    let _ = writeln!(
        out,
        "reclaimed_segments:          {} ({} bytes)",
        report.reclaimed.segments, report.reclaimed.bytes
    );
    let _ = writeln!(
        out,
        "manifest_compacted:          {}",
        report.manifest_compacted
    );
    let _ = writeln!(
        out,
        "actual_file_bytes:           {} -> {}",
        report.actual_file_bytes_before_maintenance, report.actual_file_bytes_after
    );
    let _ = writeln!(
        out,
        "live_segments_after:         {}",
        report.live_segments_after
    );
    let _ = writeln!(
        out,
        "pending_records_after:       {}",
        report.pending_records_after
    );
    out
}

fn format_repair_json(report: &RepairReport) -> String {
    format!(
        concat!(
            "{{\"ok\":true",
            ",\"root_id\":\"{}\"",
            ",\"recovery\":{{",
            "\"manifest_frames_scanned\":{}",
            ",\"segments_scanned\":{}",
            ",\"epochs_scanned\":{}",
            ",\"records_scanned\":{}",
            ",\"repaired_active_tails\":{}",
            ",\"repaired_manifest_tails\":{}",
            ",\"completed_segment_seals\":{}",
            ",\"completed_segment_deletions\":{}",
            ",\"removed_temporary_files\":{}",
            "}}",
            ",\"reclaimed_segments\":{}",
            ",\"reclaimed_bytes\":{}",
            ",\"manifest_compacted\":{}",
            ",\"actual_file_bytes_before_maintenance\":{}",
            ",\"actual_file_bytes_after\":{}",
            ",\"live_segments_after\":{}",
            ",\"pending_records_after\":{}}}\n"
        ),
        report.root_id_hex,
        report.recovery.manifest_frames_scanned,
        report.recovery.segments_scanned,
        report.recovery.epochs_scanned,
        report.recovery.records_scanned,
        report.recovery.repaired_active_tails,
        report.recovery.repaired_manifest_tails,
        report.recovery.completed_segment_seals,
        report.recovery.completed_segment_deletions,
        report.recovery.removed_temporary_files,
        report.reclaimed.segments,
        report.reclaimed.bytes,
        report.manifest_compacted,
        report.actual_file_bytes_before_maintenance,
        report.actual_file_bytes_after,
        report.live_segments_after,
        report.pending_records_after,
    )
}

fn format_dump_human(
    stream_id: StreamId,
    records: &[ops::InspectedRecord],
    include_bytes: bool,
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "stream:  {stream_id}");
    let _ = writeln!(out, "records: {}", records.len());
    for record in records {
        let _ = writeln!(
            out,
            "  seq={} id={} segment={} metadata_len={} payload_len={} metadata_preview=\"{}\"",
            record.sequence,
            record.id,
            record.segment_id,
            record.metadata.len(),
            record.payload.len(),
            ascii_preview(&record.metadata, PREVIEW_BYTES)
        );
        if include_bytes {
            let _ = writeln!(out, "    metadata_hex: {}", hex_encode(&record.metadata));
            let _ = writeln!(out, "    payload_hex:  {}", hex_encode(&record.payload));
        }
    }
    out
}

fn format_dump_json(
    stream_id: StreamId,
    records: &[ops::InspectedRecord],
    include_bytes: bool,
) -> String {
    let mut out = String::new();
    let _ = write!(
        out,
        "{{\"ok\":true,\"stream_id\":{},\"count\":{},\"records\":[",
        stream_id.get(),
        records.len()
    );
    for (idx, record) in records.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            concat!(
                "{{\"sequence\":{}",
                ",\"id\":\"{}\"",
                ",\"segment_id\":{}",
                ",\"metadata_len\":{}",
                ",\"payload_len\":{}",
                ",\"metadata_preview\":\"{}\""
            ),
            record.sequence,
            record.id,
            record.segment_id,
            record.metadata.len(),
            record.payload.len(),
            json_escape(&ascii_preview(&record.metadata, PREVIEW_BYTES)),
        );
        if include_bytes {
            let _ = write!(
                out,
                ",\"metadata_hex\":\"{}\",\"payload_hex\":\"{}\"",
                hex_encode(&record.metadata),
                hex_encode(&record.payload)
            );
        }
        out.push('}');
    }
    out.push_str("]}\n");
    out
}

fn format_purge_human(report: &PurgeReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "root_id:                        {}",
        report.root_id_hex
    );
    let _ = writeln!(out, "stream_id:                      {}", report.stream_id);
    let _ = writeln!(
        out,
        "purged_records:                 {}",
        report.purged.records
    );
    let _ = writeln!(
        out,
        "purged_payload_bytes:           {}",
        report.purged.payload_bytes
    );
    let _ = writeln!(
        out,
        "purged_encoded_bytes:           {}",
        report.purged.encoded_bytes
    );
    let _ = writeln!(
        out,
        "reclaimed_segments:             {} ({} bytes)",
        report.reclaimed.segments, report.reclaimed.bytes
    );
    let _ = writeln!(
        out,
        "manifest_compacted:             {}",
        report.manifest_compacted
    );
    let _ = writeln!(
        out,
        "actual_file_bytes_after:        {}",
        report.actual_file_bytes_after
    );
    let _ = writeln!(
        out,
        "live_segments_after:            {}",
        report.live_segments_after
    );
    let _ = writeln!(
        out,
        "remaining_pending_records:      {}",
        report.remaining_pending_records
    );
    let _ = writeln!(
        out,
        "remaining_pending_payload_bytes: {}",
        report.remaining_pending_payload_bytes
    );
    out
}

fn format_purge_json(report: &PurgeReport) -> String {
    format!(
        concat!(
            "{{\"ok\":true",
            ",\"root_id\":\"{}\"",
            ",\"stream_id\":{}",
            ",\"purged_records\":{}",
            ",\"purged_payload_bytes\":{}",
            ",\"purged_encoded_bytes\":{}",
            ",\"reclaimed_segments\":{}",
            ",\"reclaimed_bytes\":{}",
            ",\"manifest_compacted\":{}",
            ",\"actual_file_bytes_after\":{}",
            ",\"live_segments_after\":{}",
            ",\"remaining_pending_records\":{}",
            ",\"remaining_pending_payload_bytes\":{}}}\n"
        ),
        report.root_id_hex,
        report.stream_id.get(),
        report.purged.records,
        report.purged.payload_bytes,
        report.purged.encoded_bytes,
        report.reclaimed.segments,
        report.reclaimed.bytes,
        report.manifest_compacted,
        report.actual_file_bytes_after,
        report.live_segments_after,
        report.remaining_pending_records,
        report.remaining_pending_payload_bytes,
    )
}

fn write_pending_repairs_human(out: &mut String, repairs: &PendingRepairs) {
    let _ = writeln!(out, "pending_repairs:       {}", repairs.has_any());
    if repairs.has_any() {
        let _ = writeln!(
            out,
            "  repaired_manifest_tail_bytes: {}",
            repairs.repaired_manifest_tail_bytes
        );
        let _ = writeln!(
            out,
            "  repaired_active_tail_bytes:   {}",
            repairs.repaired_active_tail_bytes
        );
        let _ = writeln!(
            out,
            "  unpublished_segment_seals:    {}",
            repairs.unpublished_segment_seals
        );
        let _ = writeln!(
            out,
            "  unlinked_removed_segments:    {}",
            repairs.unlinked_removed_segments
        );
        let _ = writeln!(
            out,
            "  temporary_files:              {}",
            repairs.temporary_files
        );
        let _ = writeln!(
            out,
            "  incomplete_empty_root_control: {}",
            repairs.incomplete_empty_root_control
        );
    }
}

fn pending_repairs_json(repairs: &PendingRepairs) -> String {
    format!(
        concat!(
            "{{\"has_any\":{}",
            ",\"repaired_manifest_tail_bytes\":{}",
            ",\"repaired_active_tail_bytes\":{}",
            ",\"unpublished_segment_seals\":{}",
            ",\"unlinked_removed_segments\":{}",
            ",\"temporary_files\":{}",
            ",\"incomplete_empty_root_control\":{}}}"
        ),
        repairs.has_any(),
        repairs.repaired_manifest_tail_bytes,
        repairs.repaired_active_tail_bytes,
        repairs.unpublished_segment_seals,
        repairs.unlinked_removed_segments,
        repairs.temporary_files,
        repairs.incomplete_empty_root_control,
    )
}

fn opt_u64_json(value: Option<u64>) -> String {
    value.map_or_else(|| "null".to_string(), |v| v.to_string())
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn ascii_preview(bytes: &[u8], limit: usize) -> String {
    let slice = &bytes[..bytes.len().min(limit)];
    let mut out = String::new();
    for &byte in slice {
        match byte {
            b'\\' => out.push_str("\\\\"),
            b'"' => out.push_str("\\\""),
            0x20..=0x7e => out.push(char::from(byte)),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            other => {
                let _ = write!(out, "\\x{other:02x}");
            }
        }
    }
    if bytes.len() > limit {
        out.push_str("...");
    }
    out
}

fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out
}
