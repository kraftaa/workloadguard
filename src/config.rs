use std::{
    collections::{HashMap, HashSet},
    env, fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use chrono::{Months, NaiveDate};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub version: u32,
    pub source: SourceConfig,
    pub destination: DestinationConfig,
    pub protection: ProtectionConfig,
    pub execution: ExecutionConfig,
    pub workloads: Vec<WorkloadConfig>,
    #[serde(default)]
    pub report: ReportConfig,
    #[serde(default)]
    pub profile: ProfileConfig,
    #[serde(skip)]
    pub base_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    pub connection: String,
    #[serde(default = "default_provider")]
    pub provider: String,
    pub instance_id: Option<String>,
    #[serde(default)]
    pub metrics: MetricsConfig,
}

fn default_provider() -> String {
    "postgres".into()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    pub cpu_percent_query: Option<String>,
    pub replication_lag_seconds_query: Option<String>,
    pub read_latency_ms_query: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DestinationConfig {
    pub connection: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProtectionConfig {
    pub cpu_target_percent: f64,
    pub cpu_hard_limit_percent: f64,
    pub max_replication_lag_seconds: f64,
    pub max_extraction_connections: usize,
    pub max_metrics_age_seconds: i64,
    #[serde(default = "yes")]
    pub fail_closed: bool,
    #[serde(default = "default_active_sessions")]
    pub active_sessions_target: i64,
    #[serde(default = "default_required_metrics")]
    pub required_metrics: Vec<RequiredMetric>,
}

fn yes() -> bool {
    true
}
fn default_active_sessions() -> i64 {
    20
}
fn default_required_metrics() -> Vec<RequiredMetric> {
    vec![
        RequiredMetric::CpuPercent,
        RequiredMetric::ReplicationLagSeconds,
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequiredMetric {
    CpuPercent,
    ReplicationLagSeconds,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionConfig {
    pub deadline_minutes: u64,
    pub min_concurrency: usize,
    pub max_concurrency: usize,
    pub initial_concurrency: usize,
    pub cooldown_seconds: u64,
    #[serde(default = "default_poll")]
    pub metrics_interval_seconds: u64,
    #[serde(default = "default_timeout")]
    pub statement_timeout_seconds: u64,
}

fn default_poll() -> u64 {
    15
}
fn default_timeout() -> u64 {
    900
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    High,
    #[default]
    Normal,
    Low,
}

impl Priority {
    pub fn weight(&self) -> i32 {
        match self {
            Self::High => 2,
            Self::Normal => 1,
            Self::Low => 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkloadConfig {
    pub name: String,
    pub sql_file: PathBuf,
    #[serde(default)]
    pub priority: Priority,
    pub estimated_seconds: Option<u64>,
    pub estimated_seconds_per_partition: Option<u64>,
    pub deadline_minutes: Option<u64>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    pub partitions: Option<PartitionConfig>,
    #[serde(default)]
    pub immutable: bool,
    /// Optional change watermark. Xmin mode is deliberately limited to
    /// insert/update upserts; PostgreSQL xmin cannot represent deletes.
    pub incremental: Option<IncrementalConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum IncrementalConfig {
    Xmin {
        /// First full load normally starts at zero. A non-zero value must come
        /// from a previously verified safe transaction horizon.
        initial_xid: i64,
        #[serde(default)]
        acknowledge_deletes_not_captured: bool,
    },
}

impl IncrementalConfig {
    pub fn initial_xid(&self) -> i64 {
        match self {
            Self::Xmin { initial_xid, .. } => *initial_xid,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum PartitionConfig {
    Year {
        start: i32,
        end: i32,
    },
    /// Calendar months as `YYYY-MM`; `end` is exclusive.
    Month {
        start: String,
        end: String,
    },
    /// Integer key ranges `[start, end)` in chunks of `step`; the last chunk ends at `end`.
    IdRange {
        start: i64,
        end: i64,
        step: i64,
    },
}

/// Upper bound on tasks a single partitioned workload may expand into.
pub const MAX_PARTITIONS: usize = 10_000;

/// First day of each month in `[start, end)`, both given as `YYYY-MM`.
pub fn month_starts(start: &str, end: &str) -> Result<Vec<NaiveDate>> {
    let parse = |s: &str| {
        NaiveDate::parse_from_str(&format!("{s}-01"), "%Y-%m-%d")
            .with_context(|| format!("month {s:?} must be YYYY-MM"))
    };
    let (mut month, end) = (parse(start)?, parse(end)?);
    let mut months = Vec::new();
    while month < end {
        months.push(month);
        if months.len() > MAX_PARTITIONS {
            bail!("month range expands to more than {MAX_PARTITIONS} partitions");
        }
        month = month
            .checked_add_months(Months::new(1))
            .context("month out of range")?;
    }
    Ok(months)
}

/// `[start, end)` id chunks of width `step`.
pub fn id_chunks(start: i64, end: i64, step: i64) -> Vec<(i64, i64)> {
    let mut chunks = Vec::new();
    let mut lo = start;
    while lo < end {
        let hi = lo.saturating_add(step).min(end);
        chunks.push((lo, hi));
        lo = hi;
    }
    chunks
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileConfig {
    /// Sample local and remote wait events for each running task.
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_sample_ms")]
    pub sample_interval_ms: u64,
}

fn default_sample_ms() -> u64 {
    1000
}
impl Default for ProfileConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sample_interval_ms: default_sample_ms(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportConfig {
    #[serde(default = "default_formats")]
    pub formats: Vec<String>,
    #[serde(default = "default_report_dir")]
    pub directory: PathBuf,
}

fn default_formats() -> Vec<String> {
    vec!["json".into(), "html".into()]
}
fn default_report_dir() -> PathBuf {
    PathBuf::from(".workloadguard/runs")
}
impl Default for ReportConfig {
    fn default() -> Self {
        Self {
            formats: default_formats(),
            directory: default_report_dir(),
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let expanded = interpolate_env(&raw)?;
        let mut config: Self =
            serde_yaml::from_str(&expanded).context("parse configuration YAML")?;
        config.base_dir = path.parent().unwrap_or(Path::new(".")).to_path_buf();
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            bail!("unsupported config version {}; expected 1", self.version);
        }
        if self.source.connection.trim().is_empty() || self.destination.connection.trim().is_empty()
        {
            bail!("source and destination connections are required");
        }
        let p = &self.protection;
        if !(0.0..=100.0).contains(&p.cpu_target_percent)
            || !(0.0..=100.0).contains(&p.cpu_hard_limit_percent)
            || p.cpu_target_percent >= p.cpu_hard_limit_percent
        {
            bail!("CPU target must be below hard limit and both must be between 0 and 100");
        }
        let e = &self.execution;
        if e.min_concurrency == 0
            || e.min_concurrency > e.initial_concurrency
            || e.initial_concurrency > e.max_concurrency
        {
            bail!("concurrency must satisfy 1 <= min <= initial <= max");
        }
        if e.max_concurrency > p.max_extraction_connections {
            bail!("execution.max_concurrency exceeds protection.max_extraction_connections");
        }
        if !matches!(self.source.provider.as_str(), "postgres" | "aws_aurora") {
            bail!("unsupported source provider: {}", self.source.provider);
        }
        if p.max_replication_lag_seconds < 0.0
            || p.max_extraction_connections == 0
            || p.max_metrics_age_seconds <= 0
            || p.active_sessions_target <= 0
        {
            bail!("protection limits and metric age must be positive");
        }
        if e.deadline_minutes == 0
            || e.metrics_interval_seconds == 0
            || e.statement_timeout_seconds == 0
        {
            bail!("deadline, metrics interval, and statement timeout must be positive");
        }
        if self.workloads.is_empty() {
            bail!("at least one workload is required");
        }
        let mut names = HashSet::new();
        for w in &self.workloads {
            if !names.insert(w.name.as_str()) {
                bail!("duplicate workload name: {}", w.name);
            }
            let sql = self.base_dir.join(&w.sql_file);
            if !sql.is_file() {
                bail!("SQL file for {} does not exist: {}", w.name, sql.display());
            }
            if w.estimated_seconds.is_none() && w.estimated_seconds_per_partition.is_none() {
                bail!("{} requires an execution estimate", w.name);
            }
            if w.estimated_seconds == Some(0) || w.estimated_seconds_per_partition == Some(0) {
                bail!("{} execution estimates must be positive", w.name);
            }
            if w.deadline_minutes == Some(0) {
                bail!("{} deadline must be positive", w.name);
            }
            if let Some(partitions) = &w.partitions {
                match partitions {
                    PartitionConfig::Year { start, end } if start >= end => bail!(
                        "{} year partition range must be start < end (end is exclusive)",
                        w.name
                    ),
                    PartitionConfig::Month { start, end } => {
                        let months = month_starts(start, end)
                            .with_context(|| format!("{} month partitions", w.name))?;
                        if months.is_empty() {
                            bail!(
                                "{} month partition range must be start < end (end is exclusive)",
                                w.name
                            );
                        }
                    }
                    PartitionConfig::IdRange { start, end, step } => {
                        if start >= end || *step <= 0 {
                            bail!(
                                "{} id_range must have start < end (end is exclusive) and step > 0",
                                w.name
                            );
                        }
                        let count =
                            (*end as i128 - *start as i128 + *step as i128 - 1) / *step as i128;
                        if count > MAX_PARTITIONS as i128 {
                            bail!(
                                "{} id_range expands to {count} partitions; the limit is {MAX_PARTITIONS}",
                                w.name
                            );
                        }
                    }
                    _ => {}
                }
                if !w.immutable {
                    bail!(
                        "partitioned workload {} must explicitly set immutable: true in the MVP",
                        w.name
                    );
                }
            }
            if let Some(IncrementalConfig::Xmin {
                initial_xid,
                acknowledge_deletes_not_captured,
            }) = &w.incremental
            {
                if *initial_xid < 0 {
                    bail!("{} incremental.initial_xid must be non-negative", w.name);
                }
                if !acknowledge_deletes_not_captured {
                    bail!(
                        "{} xmin mode requires acknowledge_deletes_not_captured: true",
                        w.name
                    );
                }
                if w.partitions.is_some() {
                    bail!(
                        "{} cannot combine xmin incremental mode with static partitions",
                        w.name
                    );
                }
                let template = fs::read_to_string(&sql)
                    .with_context(|| format!("read SQL file for {}", w.name))?;
                if !template.contains("{{xmin_start}}") || !template.contains("{{xmin_end}}") {
                    bail!(
                        "{} xmin SQL must contain both {{{{xmin_start}}}} and {{{{xmin_end}}}}",
                        w.name
                    );
                }
            }
        }
        for w in &self.workloads {
            for dep in &w.depends_on {
                if !names.contains(dep.as_str()) {
                    bail!("{} depends on unknown workload {}", w.name, dep);
                }
            }
        }
        detect_cycle(&self.workloads)?;
        if self.profile.sample_interval_ms < 100 {
            bail!("profile.sample_interval_ms must be at least 100");
        }
        for f in &self.report.formats {
            if f != "json" && f != "html" {
                bail!("unsupported report format: {f}");
            }
        }
        Ok(())
    }

    pub fn report_dir(&self) -> PathBuf {
        if self.report.directory.is_absolute() {
            self.report.directory.clone()
        } else {
            self.base_dir.join(&self.report.directory)
        }
    }
}

fn detect_cycle(workloads: &[WorkloadConfig]) -> Result<()> {
    fn visit<'a>(
        name: &'a str,
        map: &HashMap<&'a str, &'a WorkloadConfig>,
        visiting: &mut HashSet<&'a str>,
        done: &mut HashSet<&'a str>,
    ) -> Result<()> {
        if done.contains(name) {
            return Ok(());
        }
        if !visiting.insert(name) {
            bail!("dependency cycle includes {name}");
        }
        for dep in &map[name].depends_on {
            visit(dep, map, visiting, done)?;
        }
        visiting.remove(name);
        done.insert(name);
        Ok(())
    }
    let map: HashMap<_, _> = workloads.iter().map(|w| (w.name.as_str(), w)).collect();
    let mut visiting = HashSet::new();
    let mut done = HashSet::new();
    for name in map.keys() {
        visit(name, &map, &mut visiting, &mut done)?;
    }
    Ok(())
}

fn interpolate_env(input: &str) -> Result<String> {
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            let end = input[i + 2..]
                .find('}')
                .map(|p| i + 2 + p)
                .context("unclosed ${...} variable")?;
            let name = &input[i + 2..end];
            if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                bail!("invalid environment variable: {name}");
            }
            let value = env::var(name)
                .with_context(|| format!("environment variable {name} is not set"))?;
            out.push_str(&value);
            i = end + 1;
        } else {
            out.push(bytes[i] as char);
            i += 1;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn interpolates() {
        let expected = env::var("PATH").unwrap();
        assert_eq!(interpolate_env("${PATH}").unwrap(), expected);
    }
    #[test]
    fn expands_months_across_year_end() {
        let months = month_starts("2024-11", "2025-02").unwrap();
        let rendered: Vec<_> = months.iter().map(|m| m.to_string()).collect();
        assert_eq!(rendered, ["2024-11-01", "2024-12-01", "2025-01-01"]);
        assert!(month_starts("2024-13", "2025-01").is_err());
        assert!(month_starts("2025-01", "2025-01").unwrap().is_empty());
    }
    #[test]
    fn id_chunks_cover_range_exactly() {
        assert_eq!(id_chunks(0, 25, 10), [(0, 10), (10, 20), (20, 25)]);
        assert_eq!(id_chunks(5, 6, 100), [(5, 6)]);
    }
    #[test]
    fn rejects_missing() {
        assert!(interpolate_env("${WORKLOADGUARD_VARIABLE_THAT_DOES_NOT_EXIST_9F32}").is_err());
    }
}
