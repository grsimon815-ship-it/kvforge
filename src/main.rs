use std::env;
use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use kvforge::bench::{run_benchmark, BenchConfig, BenchReport};
use kvforge::server::{serve_dir, ServerConfig};
use kvforge::{Engine, EngineStats, Error, Result, VerifyReport};

const VERSION: &str = env!("CARGO_PKG_VERSION");

struct Style {
    color: bool,
}

impl Style {
    fn new(no_color: bool) -> Self {
        let env_no_color = env::var_os("NO_COLOR").is_some();
        Self {
            color: !no_color && !env_no_color && io::stdout().is_terminal(),
        }
    }

    fn paint(&self, code: &str, text: &str) -> String {
        if self.color {
            format!("\x1b[{code}m{text}\x1b[0m")
        } else {
            text.to_string()
        }
    }

    fn bold(&self, s: &str) -> String {
        self.paint("1", s)
    }
    fn cyan(&self, s: &str) -> String {
        self.paint("36", s)
    }
    fn green(&self, s: &str) -> String {
        self.paint("32", s)
    }
    fn yellow(&self, s: &str) -> String {
        self.paint("33", s)
    }
    fn red(&self, s: &str) -> String {
        self.paint("31", s)
    }
    fn dim(&self, s: &str) -> String {
        self.paint("2", s)
    }
}

fn main() -> ExitCode {
    let raw_args: Vec<String> = env::args().skip(1).collect();
    let mut no_color = false;
    let mut args = Vec::with_capacity(raw_args.len());
    for arg in raw_args {
        if arg == "--no-color" {
            no_color = true;
        } else {
            args.push(arg);
        }
    }
    let style = Style::new(no_color);

    match dispatch(&args, &style) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("{} {err}", style.red("error:"));
            ExitCode::FAILURE
        }
    }
}

fn dispatch(args: &[String], style: &Style) -> Result<ExitCode> {
    let Some(cmd) = args.first().map(String::as_str) else {
        print_help(style);
        return Ok(ExitCode::SUCCESS);
    };

    match cmd {
        "-h" | "--help" | "help" => {
            print_help(style);
            Ok(ExitCode::SUCCESS)
        }
        "-V" | "--version" | "version" => {
            println!("kvforge {VERSION}");
            Ok(ExitCode::SUCCESS)
        }
        "set" => {
            let (dir, rest) = require_dir(&args[1..], "set <dir> <key> <value>")?;
            if rest.len() != 2 {
                return Err(Error::invalid_input(
                    "usage: kvforge set <dir> <key> <value>",
                ));
            }
            let engine = Engine::open_default(dir)?;
            engine.put(rest[0].as_bytes(), rest[1].as_bytes())?;
            engine.flush()?;
            println!("{}", style.green("OK"));
            Ok(ExitCode::SUCCESS)
        }
        "get" => {
            let (dir, rest) = require_dir(&args[1..], "get <dir> <key>")?;
            if rest.len() != 1 {
                return Err(Error::invalid_input("usage: kvforge get <dir> <key>"));
            }
            let engine = Engine::open_default(dir)?;
            match engine.get(rest[0].as_bytes())? {
                Some(val) => {
                    println!("{}", String::from_utf8_lossy(&val));
                    Ok(ExitCode::SUCCESS)
                }
                None => {
                    println!("{}", style.dim("(nil)"));
                    Ok(ExitCode::from(2))
                }
            }
        }
        "del" | "delete" => {
            let (dir, rest) = require_dir(&args[1..], "del <dir> <key>")?;
            if rest.len() != 1 {
                return Err(Error::invalid_input("usage: kvforge del <dir> <key>"));
            }
            let engine = Engine::open_default(dir)?;
            engine.delete(rest[0].as_bytes())?;
            engine.flush()?;
            println!("{}", style.green("OK"));
            Ok(ExitCode::SUCCESS)
        }
        "scan" => {
            let (dir, rest) = require_dir(&args[1..], "scan <dir> [start] [end] [--limit N]")?;
            let (positional, limit, _json) = parse_common_flags(rest)?;
            if positional.len() > 2 {
                return Err(Error::invalid_input(
                    "usage: kvforge scan <dir> [start] [end] [--limit N]",
                ));
            }
            let start = positional.first().map(|s| s.as_bytes());
            let end = positional.get(1).map(|s| s.as_bytes());
            let engine = Engine::open_default(dir)?;
            let rows = engine.scan(start, end, limit)?;
            print_rows(&rows, style);
            Ok(ExitCode::SUCCESS)
        }
        "prefix" => {
            let (dir, rest) = require_dir(&args[1..], "prefix <dir> <prefix> [--limit N]")?;
            let (positional, limit, _json) = parse_common_flags(rest)?;
            if positional.len() != 1 {
                return Err(Error::invalid_input(
                    "usage: kvforge prefix <dir> <prefix> [--limit N]",
                ));
            }
            let engine = Engine::open_default(dir)?;
            let rows = engine.scan_prefix(positional[0].as_bytes(), limit)?;
            print_rows(&rows, style);
            Ok(ExitCode::SUCCESS)
        }
        "compact" => {
            let (dir, rest) = require_dir(&args[1..], "compact <dir>")?;
            if !rest.is_empty() {
                return Err(Error::invalid_input("usage: kvforge compact <dir>"));
            }
            let engine = Engine::open_default(dir)?;
            engine.compact_all()?;
            let stats = engine.stats()?;
            println!(
                "{} compacted ({} tables, {}, {} compactions)",
                style.green("OK"),
                stats.total_sst_tables,
                format_bytes(stats.total_sst_bytes),
                stats.compactions
            );
            Ok(ExitCode::SUCCESS)
        }
        "stats" => {
            let (dir, rest) = require_dir(&args[1..], "stats <dir> [--json]")?;
            let (positional, _limit, json) = parse_common_flags(rest)?;
            if !positional.is_empty() {
                return Err(Error::invalid_input("usage: kvforge stats <dir> [--json]"));
            }
            let engine = Engine::open_default(dir)?;
            let stats = engine.stats()?;
            if json {
                println!("{}", stats_to_json(&stats));
            } else {
                print_stats(&stats, engine.path(), style);
            }
            Ok(ExitCode::SUCCESS)
        }
        "verify" => {
            let (dir, rest) = require_dir(&args[1..], "verify <dir> [--json]")?;
            let (positional, _limit, json) = parse_common_flags(rest)?;
            if !positional.is_empty() {
                return Err(Error::invalid_input("usage: kvforge verify <dir> [--json]"));
            }
            let engine = Engine::open_default(dir)?;
            let report = engine.verify()?;
            if json {
                println!("{}", verify_to_json(&report));
            } else {
                print_verify(&report, style);
            }
            if report.is_ok() {
                Ok(ExitCode::SUCCESS)
            } else {
                Ok(ExitCode::FAILURE)
            }
        }
        "bench" => cmd_bench(&args[1..], style),
        "ui" | "serve" => cmd_ui(&args[1..]),
        "repl" => {
            let (dir, rest) = require_dir(&args[1..], "repl <dir>")?;
            if !rest.is_empty() {
                return Err(Error::invalid_input("usage: kvforge repl <dir>"));
            }
            let engine = Engine::open_default(dir)?;
            run_repl(&engine, style)?;
            Ok(ExitCode::SUCCESS)
        }
        other => Err(Error::invalid_input(format!(
            "unknown command '{other}' (run 'kvforge --help' for usage)"
        ))),
    }
}

fn cmd_ui(args: &[String]) -> Result<ExitCode> {
    let mut cfg = ServerConfig::default();
    let mut dir: Option<PathBuf> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--port" | "-p" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| Error::invalid_input("--port requires a port number"))?;
                cfg.port = v
                    .parse::<u16>()
                    .map_err(|_| Error::invalid_input(format!("invalid --port value: {v}")))?;
            }
            "--host" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| Error::invalid_input("--host requires an address"))?;
                cfg.host = v.clone();
            }
            "--no-open" => cfg.open_browser = false,
            flag if flag.starts_with('-') => {
                return Err(Error::invalid_input(format!("unknown ui flag '{flag}'")));
            }
            pos => {
                if dir.is_some() {
                    return Err(Error::invalid_input(
                        "usage: kvforge ui [dir] [--port N] [--host ADDR] [--no-open]",
                    ));
                }
                dir = Some(PathBuf::from(pos));
            }
        }
        i += 1;
    }
    let db_dir = dir.unwrap_or_else(|| PathBuf::from("./kvforge-data"));
    serve_dir(&db_dir, &cfg)?;
    Ok(ExitCode::SUCCESS)
}

fn cmd_bench(args: &[String], style: &Style) -> Result<ExitCode> {
    let mut cfg = BenchConfig::default();
    let mut custom_dir: Option<PathBuf> = None;
    let mut json = false;
    let mut keep = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--ops" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| Error::invalid_input("--ops requires a number"))?;
                cfg.ops = v
                    .parse::<usize>()
                    .map_err(|_| Error::invalid_input(format!("invalid --ops value: {v}")))?;
            }
            "--value-size" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| Error::invalid_input("--value-size requires a number"))?;
                cfg.value_size = v.parse::<usize>().map_err(|_| {
                    Error::invalid_input(format!("invalid --value-size value: {v}"))
                })?;
            }
            "--dir" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| Error::invalid_input("--dir requires a path"))?;
                custom_dir = Some(PathBuf::from(v));
            }
            "--json" => json = true,
            "--keep" => keep = true,
            other => {
                return Err(Error::invalid_input(format!(
                    "unknown bench flag '{other}'"
                )));
            }
        }
        i += 1;
    }

    let is_temp = custom_dir.is_none();
    let dir = custom_dir
        .unwrap_or_else(|| env::temp_dir().join(format!("kvforge-bench-{}", std::process::id())));
    if dir.exists() && is_temp {
        let _ = fs::remove_dir_all(&dir);
    }

    let report = run_benchmark(&dir, &cfg)?;

    if json {
        println!("{}", bench_to_json(&report));
    } else {
        print_bench(&report, style);
    }

    if is_temp && !keep {
        let _ = fs::remove_dir_all(&dir);
    }
    Ok(ExitCode::SUCCESS)
}

fn run_repl(engine: &Engine, style: &Style) -> Result<()> {
    println!(
        "{} {} — database: {}",
        style.bold(&style.cyan("kvforge")),
        VERSION,
        engine.path().display()
    );
    println!("{}", style.dim("Type HELP for commands, QUIT to exit."));

    let stdin = io::stdin();
    let mut stdout = io::stdout();

    loop {
        print!("{} ", style.cyan("kvforge>"));
        stdout.flush()?;

        let mut line = String::new();
        if stdin.lock().read_line(&mut line)? == 0 {
            println!();
            break;
        }
        let tokens = tokenize(&line);
        if tokens.is_empty() {
            continue;
        }
        let cmd = tokens[0].to_ascii_uppercase();
        match cmd.as_str() {
            "QUIT" | "EXIT" => {
                engine.flush()?;
                break;
            }
            "HELP" => {
                println!("  SET <key> <value>           Insert or overwrite a key");
                println!("  GET <key>                   Look up a key");
                println!("  DEL <key>                   Delete a key");
                println!("  SCAN [start] [end]          List keys in [start, end)");
                println!("  PREFIX <prefix>             List keys starting with prefix");
                println!("  FLUSH                       Flush MemTable to L0 SSTable");
                println!("  COMPACT                     Compact all eligible levels");
                println!("  STATS                       Show LSM storage metrics");
                println!("  VERIFY                      Verify WAL and SSTable checksums");
                println!("  QUIT                        Flush and exit");
            }
            "SET" | "PUT" => {
                if tokens.len() != 3 {
                    println!("{}", style.yellow("usage: SET <key> <value>"));
                    continue;
                }
                if let Err(err) = engine.put(tokens[1].as_bytes(), tokens[2].as_bytes()) {
                    println!("{} {err}", style.red("error:"));
                } else {
                    println!("{}", style.green("OK"));
                }
            }
            "GET" => {
                if tokens.len() != 2 {
                    println!("{}", style.yellow("usage: GET <key>"));
                    continue;
                }
                match engine.get(tokens[1].as_bytes()) {
                    Ok(Some(val)) => println!("{}", String::from_utf8_lossy(&val)),
                    Ok(None) => println!("{}", style.dim("(nil)")),
                    Err(err) => println!("{} {err}", style.red("error:")),
                }
            }
            "DEL" | "DELETE" => {
                if tokens.len() != 2 {
                    println!("{}", style.yellow("usage: DEL <key>"));
                    continue;
                }
                if let Err(err) = engine.delete(tokens[1].as_bytes()) {
                    println!("{} {err}", style.red("error:"));
                } else {
                    println!("{}", style.green("OK"));
                }
            }
            "SCAN" => {
                let start = tokens.get(1).map(|s| s.as_bytes());
                let end = tokens.get(2).map(|s| s.as_bytes());
                match engine.scan(start, end, Some(100)) {
                    Ok(rows) => print_rows(&rows, style),
                    Err(err) => println!("{} {err}", style.red("error:")),
                }
            }
            "PREFIX" => {
                if tokens.len() != 2 {
                    println!("{}", style.yellow("usage: PREFIX <prefix>"));
                    continue;
                }
                match engine.scan_prefix(tokens[1].as_bytes(), Some(100)) {
                    Ok(rows) => print_rows(&rows, style),
                    Err(err) => println!("{} {err}", style.red("error:")),
                }
            }
            "FLUSH" => match engine.flush() {
                Ok(()) => println!("{}", style.green("OK")),
                Err(err) => println!("{} {err}", style.red("error:")),
            },
            "COMPACT" => match engine.compact_all() {
                Ok(()) => println!("{}", style.green("OK")),
                Err(err) => println!("{} {err}", style.red("error:")),
            },
            "STATS" => match engine.stats() {
                Ok(stats) => print_stats(&stats, engine.path(), style),
                Err(err) => println!("{} {err}", style.red("error:")),
            },
            "VERIFY" => match engine.verify() {
                Ok(report) => print_verify(&report, style),
                Err(err) => println!("{} {err}", style.red("error:")),
            },
            other => println!("{}", style.yellow(&format!("unknown command: {other}"))),
        }
    }
    Ok(())
}

fn require_dir<'a>(args: &'a [String], usage: &str) -> Result<(&'a Path, &'a [String])> {
    let dir = args
        .first()
        .ok_or_else(|| Error::invalid_input(format!("usage: kvforge {usage}")))?;
    Ok((Path::new(dir), &args[1..]))
}

fn parse_common_flags(args: &[String]) -> Result<(Vec<&str>, Option<usize>, bool)> {
    let mut positional = Vec::new();
    let mut limit = None;
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--limit" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| Error::invalid_input("--limit requires a number"))?;
                limit =
                    Some(v.parse::<usize>().map_err(|_| {
                        Error::invalid_input(format!("invalid --limit value: {v}"))
                    })?);
            }
            "--json" => json = true,
            flag if flag.starts_with("--") => {
                return Err(Error::invalid_input(format!("unknown flag '{flag}'")));
            }
            pos => positional.push(pos),
        }
        i += 1;
    }
    Ok((positional, limit, json))
}

fn print_help(style: &Style) {
    println!(
        "{} {} — zero-dependency embedded LSM-Tree KV engine",
        style.bold(&style.cyan("kvforge")),
        VERSION
    );
    println!();
    println!("{}", style.bold("USAGE:"));
    println!("  kvforge <command> [args] [--no-color]");
    println!();
    println!("{}", style.bold("COMMANDS:"));
    println!("  set <dir> <key> <value>              Insert or overwrite a key");
    println!("  get <dir> <key>                      Read a key (exit code 2 if missing)");
    println!("  del <dir> <key>                      Delete a key with an MVCC tombstone");
    println!("  scan <dir> [start] [end] [--limit N] Range scan in [start, end)");
    println!("  prefix <dir> <prefix> [--limit N]    Scan keys sharing a prefix");
    println!("  compact <dir>                        Flush and compact all eligible levels");
    println!("  stats <dir> [--json]                 Show LSM levels, Bloom, and write amp");
    println!("  verify <dir> [--json]                Verify WAL, MANIFEST, and SSTable CRCs");
    println!("  bench [--ops N] [--value-size B]     Run reproducible throughput benchmark");
    println!("        [--dir PATH] [--json] [--keep]");
    println!("  ui [dir] [--port N] [--no-open]      Launch embedded Web Studio UI (port 7878)");
    println!("  repl <dir>                           Open an interactive REPL session");
}

fn print_rows(rows: &[(Vec<u8>, Vec<u8>)], style: &Style) {
    if rows.is_empty() {
        println!("{}", style.dim("(empty)"));
        return;
    }
    for (k, v) in rows {
        println!(
            "{} = {}",
            style.cyan(&String::from_utf8_lossy(k)),
            String::from_utf8_lossy(v)
        );
    }
}

fn print_stats(stats: &EngineStats, dir: &Path, style: &Style) {
    println!("{}", style.bold(&format!("Database: {}", dir.display())));
    println!(
        "  Sequence:          {} | Active snapshots: {}",
        stats.seq, stats.active_snapshots
    );
    println!(
        "  MemTable:          {} entries ({}) | WAL: {}",
        stats.memtable_entries,
        format_bytes(stats.memtable_bytes as u64),
        format_bytes(stats.wal_bytes)
    );
    println!(
        "  SSTables:          {} files ({})",
        stats.total_sst_tables,
        format_bytes(stats.total_sst_bytes)
    );
    println!(
        "  Flushes / Compact: {} / {} | Write amp: {:.2}x",
        stats.flushes,
        stats.compactions,
        stats.write_amplification()
    );
    if stats.bloom_checks > 0 {
        println!(
            "  Bloom filter:      {} checks, {:.1}% skipped, {:.2}% FP rate",
            stats.bloom_checks,
            stats.bloom_skip_rate() * 100.0,
            stats.bloom_false_positive_rate() * 100.0
        );
    }
    if stats.wal_truncated_bytes > 0 {
        println!(
            "  WAL recovery:      {} trailing bytes truncated",
            stats.wal_truncated_bytes
        );
    }
    println!("  Levels:");
    for lvl in &stats.levels {
        if lvl.table_count == 0 && lvl.level > 0 {
            continue;
        }
        println!(
            "    L{}: {} table(s), {:>9}, {} entries",
            lvl.level,
            lvl.table_count,
            format_bytes(lvl.total_bytes),
            lvl.entry_count
        );
    }
}

fn print_verify(report: &VerifyReport, style: &Style) {
    if report.is_ok() {
        println!("{}", style.green("INTEGRITY OK"));
    } else {
        println!("{}", style.red("INTEGRITY FAILED"));
    }
    println!("  WAL frames checked: {}", report.wal_frames_checked);
    println!("  SSTables checked:   {}", report.tables_checked);
    println!("  Blocks checked:     {}", report.blocks_checked);
    println!("  Entries checked:    {}", report.entries_checked);
    for err in &report.errors {
        println!("  {} {err}", style.red("-"));
    }
}

fn print_bench(report: &BenchReport, style: &Style) {
    println!(
        "{}",
        style.bold(&format!(
            "kvforge benchmark ({} keys, {} B values)",
            report.ops, report.value_size
        ))
    );
    println!(
        "{:<20} {:>10} {:>12} {:>10} {:>9} {:>9} {:>9}",
        "Phase", "Ops", "Ops/sec", "MB/sec", "p50 (us)", "p95 (us)", "p99 (us)"
    );
    println!("{}", "-".repeat(85));
    for p in &report.phases {
        println!(
            "{:<20} {:>10} {:>12.0} {:>10.2} {:>9.1} {:>9.1} {:>9.1}",
            p.name, p.ops, p.ops_per_sec, p.mb_per_sec, p.p50_us, p.p95_us, p.p99_us
        );
    }
    println!();
    println!(
        "  Flushes: {} | Compactions: {} | SSTables: {} ({})",
        report.flushes,
        report.compactions,
        report.total_sst_tables,
        format_bytes(report.total_sst_bytes)
    );
    println!("  Write amplification: {:.2}x", report.write_amplification);
    println!(
        "  Bloom (miss phase):  {} checks, {:.1}% skipped, {:.2}% FP rate",
        report.bloom_checks,
        report.bloom_skip_rate * 100.0,
        report.bloom_false_positive_rate * 100.0
    );
}

fn stats_to_json(stats: &EngineStats) -> String {
    let levels: Vec<String> = stats
        .levels
        .iter()
        .map(|l| {
            format!(
                r#"{{"level":{},"table_count":{},"total_bytes":{},"entry_count":{}}}"#,
                l.level, l.table_count, l.total_bytes, l.entry_count
            )
        })
        .collect();
    format!(
        r#"{{"seq":{},"memtable_entries":{},"memtable_bytes":{},"wal_bytes":{},"active_snapshots":{},"total_sst_tables":{},"total_sst_bytes":{},"flushes":{},"compactions":{},"write_amplification":{:.4},"bloom_checks":{},"bloom_skips":{},"bloom_false_positives":{},"bloom_skip_rate":{:.4},"bloom_false_positive_rate":{:.4},"wal_truncated_bytes":{},"levels":[{}]}}"#,
        stats.seq,
        stats.memtable_entries,
        stats.memtable_bytes,
        stats.wal_bytes,
        stats.active_snapshots,
        stats.total_sst_tables,
        stats.total_sst_bytes,
        stats.flushes,
        stats.compactions,
        stats.write_amplification(),
        stats.bloom_checks,
        stats.bloom_skips,
        stats.bloom_false_positives,
        stats.bloom_skip_rate(),
        stats.bloom_false_positive_rate(),
        stats.wal_truncated_bytes,
        levels.join(",")
    )
}

fn verify_to_json(report: &VerifyReport) -> String {
    let errs: Vec<String> = report
        .errors
        .iter()
        .map(|e| format!("\"{}\"", json_escape(e)))
        .collect();
    format!(
        r#"{{"ok":{},"wal_frames_checked":{},"tables_checked":{},"blocks_checked":{},"entries_checked":{},"errors":[{}]}}"#,
        report.is_ok(),
        report.wal_frames_checked,
        report.tables_checked,
        report.blocks_checked,
        report.entries_checked,
        errs.join(",")
    )
}

fn bench_to_json(report: &BenchReport) -> String {
    let phases: Vec<String> = report
        .phases
        .iter()
        .map(|p| {
            format!(
                r#"{{"name":"{}","ops":{},"elapsed_ms":{:.3},"ops_per_sec":{:.1},"mb_per_sec":{:.3},"p50_us":{:.2},"p95_us":{:.2},"p99_us":{:.2}}}"#,
                json_escape(p.name),
                p.ops,
                p.elapsed_ms,
                p.ops_per_sec,
                p.mb_per_sec,
                p.p50_us,
                p.p95_us,
                p.p99_us
            )
        })
        .collect();
    format!(
        r#"{{"ops":{},"value_size":{},"flushes":{},"compactions":{},"total_sst_tables":{},"total_sst_bytes":{},"write_amplification":{:.4},"bloom_checks":{},"bloom_skips":{},"bloom_skip_rate":{:.4},"bloom_false_positive_rate":{:.4},"phases":[{}]}}"#,
        report.ops,
        report.value_size,
        report.flushes,
        report.compactions,
        report.total_sst_tables,
        report.total_sst_bytes,
        report.write_amplification,
        report.bloom_checks,
        report.bloom_skips,
        report.bloom_skip_rate,
        report.bloom_false_positive_rate,
        phases.join(",")
    )
}

fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn tokenize(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;

    for ch in input.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }
        if ch == '\\' && quote.is_some() {
            escaped = true;
            continue;
        }
        if let Some(q) = quote {
            if ch == q {
                quote = None;
            } else {
                current.push(ch);
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            quote = Some(ch);
        } else if ch.is_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
        } else {
            current.push(ch);
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}
