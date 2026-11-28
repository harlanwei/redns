// Copyright (C) 2026, Harlan Wei
//
// This file is part of redns.
//
// redns is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// redns is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

//! Configuration types for the YAML config layer.

use crate::plugin::PluginResult;
use indexmap::IndexMap;
use serde::Deserialize;
use std::collections::HashSet;

/// Opaque YAML args captured as text for a typed config section.
///
/// This keeps the existing plugin factories (`Fn(&str)`) working while the
/// top-level schema gives the common plugin types dedicated sections.
#[derive(Debug, Clone, Default)]
pub struct RawArgs(pub String);

impl<'de> Deserialize<'de> for RawArgs {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(RawArgs(value_to_string(deserializer)?))
    }
}

/// Top-level redns configuration.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct Config {
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub include: Vec<String>,
    /// Legacy/generic plugin list. Prefer the typed sections below for the
    /// common plugin types; keep this for uncommon and custom plugins.
    #[serde(default)]
    pub plugins: Vec<PluginConfig>,
    /// Named forwarder groups: `forwarders: { <tag>: <forward args> }`.
    #[serde(default)]
    pub forwarders: IndexMap<String, RawArgs>,
    /// Named domain sets: `domain_sets: { <tag>: <domain_set args> }`.
    #[serde(default)]
    pub domain_sets: IndexMap<String, RawArgs>,
    /// Named caches: `caches: { <tag>: <cache args> }`.
    #[serde(default)]
    pub caches: IndexMap<String, RawArgs>,
    /// Named fallbacks: `fallbacks: { <tag>: { primary: ..., secondary: ... } }`.
    #[serde(default)]
    pub fallbacks: IndexMap<String, RawArgs>,
    /// Named sequences: `sequences: { <tag>: [ <rule>, ... ] }`.
    #[serde(default)]
    pub sequences: IndexMap<String, Vec<RuleArgs>>,
    #[serde(default)]
    pub api: ApiConfig,
    #[serde(default)]
    pub dashboard: DashboardConfig,
    #[serde(default)]
    pub servers: Vec<ServerConfig>,
    /// When enabled, retry a query against the WAN-assigned system DNS as a
    /// last resort — but only when NO upstream produced a response at all
    /// (every upstream timed out or hit a transport failure). Any response an
    /// upstream did produce, including SERVFAIL, is treated as authoritative and
    /// returned as-is. This avoids silently defeating DNSSEC: a SERVFAIL is how
    /// a validating upstream rejects a DNSSEC-bogus answer, and re-resolving it
    /// through the (typically non-validating) system DNS would serve a record
    /// the upstream refused to vouch for and leak the query.
    #[serde(default)]
    pub best_effort: bool,
    /// EDNS0 UDP payload size advertised in queries sent to upstreams.
    /// Defaults to 1232 bytes (safe for most networks, avoids fragmentation).
    /// RFC 6891 recommends at least 512; modern networks can handle 4096+.
    #[serde(default = "default_edns_size")]
    pub edns_udp_size: u16,
    /// Paths to ASN database files (MaxMind DB format) backing the `asn`
    /// matcher. Accepts a single path string or a list of paths. When this
    /// key is omitted and the config uses the `asn` matcher, redns downloads
    /// the default `origin-asn.mmdb` database (sapics/ip-location-db) on
    /// first use and caches it under `$XDG_CACHE_HOME/redns/` (or
    /// `~/.cache/redns/`).
    #[serde(default, deserialize_with = "string_or_vec")]
    pub asn_db: Vec<String>,
}

fn default_edns_size() -> u16 {
    1232
}

/// Server listener configuration.
#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    /// Protocol: "udp", "tcp", or "udp+tcp" (default).
    #[serde(default = "default_protocol")]
    pub protocol: String,
    /// Legacy single listen address (e.g. "0.0.0.0:53").
    #[serde(default)]
    pub addr: String,
    /// One or more listen addresses. Takes precedence over `addr`.
    #[serde(default, deserialize_with = "string_or_vec")]
    pub listen: Vec<String>,
    /// Entry sequence tag to use for this server.
    #[serde(default)]
    pub entry: String,
    /// UDP backend: "epoll" (default) or "io-uring" (Linux-only, requires io-uring feature).
    #[serde(default)]
    pub udp_backend: Option<String>,
    /// Optional epoll UDP receive-loop worker count.
    #[serde(default)]
    pub udp_workers: Option<usize>,
    /// Optional cap on concurrently in-flight UDP handler tasks.
    #[serde(default)]
    pub udp_max_inflight: Option<usize>,
}

impl ServerConfig {
    /// Returns every address this listener should bind.
    ///
    /// `listen` wins over the legacy `addr` field. An empty result is a
    /// configuration error reported by the caller.
    pub fn addresses(&self) -> Vec<String> {
        if !self.listen.is_empty() {
            self.listen.clone()
        } else if self.addr.is_empty() {
            Vec::new()
        } else {
            vec![self.addr.clone()]
        }
    }
}

fn default_protocol() -> String {
    "udp+tcp".to_string()
}

/// Logging configuration.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct LogConfig {
    /// Log level string (e.g. "info", "debug").
    #[serde(default)]
    pub level: Option<String>,
    /// Optional log file path.
    #[serde(default)]
    pub file: Option<String>,
}

/// A single plugin configuration entry.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct PluginConfig {
    /// Optional tag (unique name). If empty, an anonymous tag is generated.
    #[serde(default)]
    pub tag: String,
    /// The plugin type (e.g. "sequence", "forward").
    #[serde(default, rename = "type")]
    pub plugin_type: String,
    /// Plugin-specific arguments as a raw YAML string, deserialized further by the plugin itself.
    #[serde(default, deserialize_with = "value_to_string")]
    pub args: String,
}

/// API server configuration.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ApiConfig {
    /// HTTP listen address (e.g. "127.0.0.1:8080").
    #[serde(default)]
    pub http: Option<String>,
}

/// Dashboard server configuration.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct DashboardConfig {
    /// HTTP listen address for the dashboard (e.g. "127.0.0.1:9090").
    #[serde(default)]
    pub http: Option<String>,
    /// Optional SQLite path for dashboard data.
    /// Only used when [`Self::persist`] is true.
    #[serde(default)]
    pub sqlite: Option<String>,
    /// When true, query logs and client statistics are written to a durable
    /// SQLite file (see [`Self::sqlite`]) and survive process restarts.
    /// When false (default), they are kept in a process-local in-memory
    /// database and discarded when redns exits.
    #[serde(default)]
    pub persist: bool,
    /// Directory to serve static frontend files from. Defaults to "./dashboard/dist".
    #[serde(default)]
    pub static_dir: Option<String>,
    /// Paths to DHCP lease files for resolving client IPs to hostnames.
    /// Supports dnsmasq lease format (`/tmp/dhcp.leases`) and
    /// hosts-file format (`/tmp/hosts/odhcpd`).
    #[serde(default)]
    pub dhcp_leases: Vec<String>,
}

// ── Sequence Rule Config ─────────────────────────────────────────

/// A rule as written by the user in YAML.
///
/// Both the legacy `matches` + `exec` form and the cleaner `when` + `do` form
/// are accepted:
///
/// ```yaml
/// - when: { qname: blocked }
///   do: reject(NXDOMAIN)
/// - when: { qname: [cn, prefer_cn], qtype: [A, AAAA] }
///   do: domestic
/// ```
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RuleArgs {
    #[serde(default, deserialize_with = "string_or_vec")]
    pub matches: Vec<String>,
    #[serde(default)]
    pub exec: String,
    /// Structured matcher block. Keys AND together; list values OR together.
    #[serde(default)]
    pub when: Option<WhenArgs>,
    /// Action in function-call or bare-name form.
    #[serde(default, rename = "do")]
    pub action: Option<String>,
    /// Accept when this rule newly produces a response.
    #[serde(default)]
    pub on_response: Option<String>,
}

/// The `when:` value: a single matcher string, a list of matcher strings, or a
/// map from matcher type to arguments.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum WhenArgs {
    Text(String),
    List(Vec<String>),
    Map(IndexMap<String, WhenValue>),
}

/// A matcher's arguments inside a `when:` map.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum WhenValue {
    Bool(bool),
    Int(i64),
    String(String),
    List(Vec<WhenScalar>),
    /// Only used for `not:` and currently limited to one nested matcher.
    Map(IndexMap<String, WhenValue>),
}

/// A scalar inside a `when:` list.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum WhenScalar {
    Bool(bool),
    Int(i64),
    String(String),
}

fn scalar_to_string(v: &WhenScalar) -> String {
    match v {
        WhenScalar::Bool(b) => b.to_string(),
        WhenScalar::Int(i) => i.to_string(),
        WhenScalar::String(s) => s.clone(),
    }
}

fn match_from_when_pair(key: &str, value: &WhenValue, reverse: bool) -> PluginResult<MatchConfig> {
    let (args, value_reverse) = match value {
        WhenValue::Bool(b) => (String::new(), !*b),
        WhenValue::Int(i) => (i.to_string(), false),
        WhenValue::String(s) => (s.clone(), false),
        WhenValue::List(items) => (
            items
                .iter()
                .map(scalar_to_string)
                .collect::<Vec<_>>()
                .join(" "),
            false,
        ),
        WhenValue::Map(_) => {
            return Err(
                format!("matcher '{key}': nested maps are only supported under 'not'").into(),
            );
        }
    };

    Ok(MatchConfig {
        tag: String::new(),
        match_type: key.to_string(),
        args,
        reverse: reverse ^ value_reverse,
    })
}

/// Parses a structured `when:` value into match directives.
fn matches_from_when(when: &WhenArgs) -> PluginResult<Vec<MatchConfig>> {
    match when {
        WhenArgs::Text(s) => Ok(vec![parse_match(s)]),
        WhenArgs::List(items) => Ok(items.iter().map(|s| parse_match(s)).collect()),
        WhenArgs::Map(map) => {
            let mut matches = Vec::new();
            for (key, value) in map {
                if key == "not" {
                    let mut inner = match value {
                        WhenValue::String(s) => vec![parse_match(s)],
                        WhenValue::List(items) if items.len() == 1 => {
                            vec![parse_match(&scalar_to_string(&items[0]))]
                        }
                        WhenValue::Map(m) if m.len() == 1 => {
                            let (k, v) = m.iter().next().unwrap();
                            vec![match_from_when_pair(k, v, false)?]
                        }
                        _ => {
                            return Err(
                                "'not' expects exactly one matcher string, list item, or map entry"
                                    .into(),
                            );
                        }
                    };
                    for m in &mut inner {
                        m.reverse = !m.reverse;
                    }
                    matches.extend(inner);
                } else {
                    matches.push(match_from_when_pair(key, value, false)?);
                }
            }
            Ok(matches)
        }
    }
}

/// Normalizes `do:` actions into the internal `type args` / `$tag` form.
///
/// - `reject(NXDOMAIN)` -> `reject NXDOMAIN`
/// - `accept(None)` -> `accept`
/// - `run(cache)` -> internal `$cache` marker
/// - `drop()` -> `drop_resp`
fn normalize_action(s: &str) -> PluginResult<String> {
    let s = s.trim();
    let Some((name, rest)) = s.split_once('(') else {
        return Ok(s.to_string());
    };
    let name = name.trim();
    let args = rest
        .strip_suffix(')')
        .ok_or_else(|| -> Box<dyn std::error::Error + Send + Sync> {
            format!("invalid action '{s}': missing closing ')'").into()
        })?
        .trim();

    if name == "run" {
        let tag = args.trim();
        if tag.is_empty() {
            return Err("run() requires a plugin name".into());
        }
        return Ok(format!("${tag}"));
    }

    if name == "drop" && (args.is_empty() || args.eq_ignore_ascii_case("none")) {
        return Ok("drop_resp".to_string());
    }

    if args.is_empty() || args.eq_ignore_ascii_case("none") {
        Ok(name.to_string())
    } else {
        Ok(format!("{name} {args}"))
    }
}

/// Deserializes a YAML value that can be either a string or a list of strings.
///
/// - `"qname $cn_domains"` → `vec!["qname $cn_domains"]`
/// - `["qname $cn_domains", "has_resp"]` → `vec!["qname $cn_domains", "has_resp"]`
fn string_or_vec<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de;

    struct StringOrVec;
    impl<'de> de::Visitor<'de> for StringOrVec {
        type Value = Vec<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a string or a list of strings")
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(vec![v.to_string()])
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut v = Vec::new();
            while let Some(s) = seq.next_element::<String>()? {
                v.push(s);
            }
            Ok(v)
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(Vec::new())
        }
    }
    deserializer.deserialize_any(StringOrVec)
}

/// A parsed rule ready for building chain nodes.
#[derive(Debug, Clone, Default)]
pub struct RuleConfig {
    pub matches: Vec<MatchConfig>,
    pub tag: String,
    pub plugin_type: String,
    pub args: String,
    /// When true, accept the query if this rule transitions it from having no
    /// response output to having one.
    pub accept_on_response: bool,
    /// True when the action was written as a function call (`cache(4096)`),
    /// so a same-named plugin must not shadow the built-in.
    pub action_is_call: bool,
}

/// A parsed match directive.
#[derive(Debug, Clone, Default)]
pub struct MatchConfig {
    pub tag: String,
    pub match_type: String,
    pub args: String,
    pub reverse: bool,
}

/// Resolves bare plugin names against the namespace that is valid in the
/// current position:
///
/// - `do`/`exec` names come from `forwarders`, `sequences`, `caches`, and
///   `fallbacks` (the executable namespace).
/// - `qname` names come from `domain_sets` (the domain-set namespace).
///
/// The same name may exist in both namespaces. A bare name that does not match
/// the applicable namespace is left as a literal matcher argument/action type.
#[derive(Debug, Clone, Default)]
pub struct NameResolver {
    domain_sets: HashSet<String>,
    execs: HashSet<String>,
}

impl NameResolver {
    pub fn add_domain_set(&mut self, name: impl Into<String>) {
        self.domain_sets.insert(name.into());
    }

    pub fn add_exec(&mut self, name: impl Into<String>) {
        self.execs.insert(name.into());
    }

    pub fn has_domain_set(&self, name: &str) -> bool {
        self.domain_sets.contains(name)
    }

    pub fn has_exec(&self, name: &str) -> bool {
        self.execs.contains(name)
    }

    /// Rewrites bare references in a parsed rule to internal `$tag` markers.
    ///
    /// `qname` tokens resolve only against domain sets; actions resolve only
    /// against executable sections.
    pub fn resolve_rule(&self, rc: &mut RuleConfig) -> PluginResult<()> {
        for mc in &mut rc.matches {
            if !mc.tag.is_empty() {
                continue;
            }

            // `when: blocked` / `matches: blocked` — a bare matcher reference.
            if !mc.match_type.is_empty()
                && mc.args.is_empty()
                && self.domain_sets.contains(&mc.match_type)
            {
                mc.tag = std::mem::take(&mut mc.match_type);
                continue;
            }

            // `qname: cn_domains` / `qname: [cn_domains, example.com]`.
            if mc.match_type == "qname" {
                let resolved: Vec<String> = mc
                    .args
                    .split_whitespace()
                    .map(|token| {
                        if token.starts_with('$') || !self.domain_sets.contains(token) {
                            token.to_string()
                        } else {
                            format!("${token}")
                        }
                    })
                    .collect();
                mc.args = resolved.join(" ");
            }
        }

        // `do: nova` / `exec: nova` — a bare executable reference. A
        // function call such as `cache(4096)` is a built-in and is never
        // shadowed by a same-named section.
        if rc.tag.is_empty() && !rc.action_is_call && self.execs.contains(&rc.plugin_type) {
            if !rc.args.is_empty() {
                return Err(
                    format!("named action '{}' does not take arguments", rc.plugin_type).into(),
                );
            }
            rc.tag = std::mem::take(&mut rc.plugin_type);
        }

        Ok(())
    }
}

fn legacy_ref_error() -> Box<dyn std::error::Error + Send + Sync> {
    "the '$' prefix is no longer supported; use a bare plugin name".into()
}

/// Rejects the old `$name` marker in user-written rules.
fn contains_legacy_ref(s: &str) -> bool {
    s.split(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | ',' | '[' | ']'))
        .any(|token| token.trim_start_matches('!').starts_with('$'))
}

fn reject_legacy_when(when: &WhenArgs) -> PluginResult<()> {
    match when {
        WhenArgs::Text(s) => {
            if contains_legacy_ref(s) {
                return Err(legacy_ref_error());
            }
        }
        WhenArgs::List(items) => {
            if items.iter().any(|s| contains_legacy_ref(s)) {
                return Err(legacy_ref_error());
            }
        }
        WhenArgs::Map(map) => {
            for (key, value) in map {
                if key.starts_with('$') {
                    return Err(legacy_ref_error());
                }
                reject_legacy_when_value(value)?;
            }
        }
    }
    Ok(())
}

fn reject_legacy_when_value(value: &WhenValue) -> PluginResult<()> {
    match value {
        WhenValue::String(s) => {
            if contains_legacy_ref(s) {
                return Err(legacy_ref_error());
            }
        }
        WhenValue::List(items) => {
            if items
                .iter()
                .any(|item| contains_legacy_ref(&scalar_to_string(item)))
            {
                return Err(legacy_ref_error());
            }
        }
        WhenValue::Map(map) => {
            for (key, value) in map {
                if key.starts_with('$') {
                    return Err(legacy_ref_error());
                }
                reject_legacy_when_value(value)?;
            }
        }
        WhenValue::Bool(_) | WhenValue::Int(_) => {}
    }
    Ok(())
}

/// Parses a [`RuleArgs`] into a [`RuleConfig`].
///
/// Supports both the legacy `matches`/`exec` form and the structured
/// `when`/`do` form. Mixing the two forms in one rule is rejected so there is
/// no ambiguity about which one wins.
pub fn parse_rule_args(ra: &RuleArgs) -> PluginResult<RuleConfig> {
    if ra.when.is_some() && !ra.matches.is_empty() {
        return Err("rule has both 'when' and 'matches'; use one form".into());
    }
    if ra.action.is_some() && !ra.exec.trim().is_empty() {
        return Err("rule has both 'do' and 'exec'; use one form".into());
    }

    if ra.matches.iter().any(|s| contains_legacy_ref(s)) {
        return Err(legacy_ref_error());
    }
    if let Some(when) = &ra.when {
        reject_legacy_when(when)?;
    }

    let mut rc = RuleConfig::default();
    rc.matches = if let Some(when) = &ra.when {
        matches_from_when(when)?
    } else {
        ra.matches.iter().map(|s| parse_match(s)).collect()
    };

    let raw_action = ra.action.as_deref().unwrap_or(ra.exec.as_str()).trim();
    if raw_action.is_empty() {
        return Err("rule has no action ('do' or 'exec')".into());
    }
    if contains_legacy_ref(raw_action) {
        return Err(legacy_ref_error());
    }
    rc.action_is_call = raw_action.contains('(');
    let action = normalize_action(raw_action)?;
    let (tag, typ, args) = parse_exec(&action);
    rc.tag = tag;
    rc.plugin_type = typ;
    rc.args = args;

    // A structured `when` rule implicitly accepts when its action newly
    // produces a response. Set `on_response: continue` to opt out.
    rc.accept_on_response = match ra.on_response.as_deref().map(str::trim) {
        None | Some("") => ra.when.is_some(),
        Some(v) if v.eq_ignore_ascii_case("accept") || v.eq_ignore_ascii_case("true") => true,
        Some(v)
            if v.eq_ignore_ascii_case("continue")
                || v.eq_ignore_ascii_case("false")
                || v.eq_ignore_ascii_case("none")
                || v.eq_ignore_ascii_case("never") =>
        {
            false
        }
        Some(v) => {
            return Err(
                format!("invalid on_response '{v}': expected 'accept' or 'continue'").into(),
            );
        }
    };

    Ok(rc)
}

/// Parses a match string like `"!$my_matcher args"` or `"qtype 1 28"`.
pub fn parse_match(s: &str) -> MatchConfig {
    let mut mc = MatchConfig::default();
    let s = s.trim();
    let (s, reverse) = trim_prefix_field(s, "!");
    mc.reverse = reverse;

    let (prefix, args) = s.split_once(char::is_whitespace).unwrap_or((s, ""));
    mc.args = args.trim().to_string();

    if let Some(tag) = prefix.strip_prefix('$') {
        mc.tag = tag.trim().to_string();
    } else {
        mc.match_type = prefix.to_string();
    }
    mc
}

/// Parses an internal exec string like `"$forward_google"` or `"reject 5"`.
pub fn parse_exec(s: &str) -> (String, String, String) {
    let s = s.trim();
    let (prefix, args) = s.split_once(char::is_whitespace).unwrap_or((s, ""));
    let args = args.trim().to_string();

    if let Some(tag) = prefix.strip_prefix('$') {
        (tag.trim().to_string(), String::new(), args)
    } else {
        (String::new(), prefix.to_string(), args)
    }
}

/// Parses a named or numeric DNS response code.
pub fn parse_rcode(s: &str) -> PluginResult<u16> {
    use hickory_proto::op::ResponseCode;

    let s = s.trim();
    if s.is_empty() {
        return Err("empty rcode".into());
    }
    if let Ok(value) = s.parse::<u16>() {
        return Ok(value);
    }

    let normalized = s.to_ascii_uppercase().replace(['-', '_'], "");
    let code = match normalized.as_str() {
        "NOERROR" => ResponseCode::NoError,
        "FORMERR" | "FORMATERROR" => ResponseCode::FormErr,
        "SERVFAIL" | "SERVERFAILURE" => ResponseCode::ServFail,
        "NXDOMAIN" | "NONEXISTENTDOMAIN" => ResponseCode::NXDomain,
        "NOTIMP" | "NOTIMPL" => ResponseCode::NotImp,
        "REFUSED" => ResponseCode::Refused,
        "YXDOMAIN" => ResponseCode::YXDomain,
        "YXRRSET" => ResponseCode::YXRRSet,
        "NXRRSET" => ResponseCode::NXRRSet,
        "NOTAUTH" => ResponseCode::NotAuth,
        "NOTZONE" => ResponseCode::NotZone,
        "BADVERS" => ResponseCode::BADVERS,
        "BADSIG" => ResponseCode::BADSIG,
        "BADKEY" => ResponseCode::BADKEY,
        "BADTIME" => ResponseCode::BADTIME,
        "BADMODE" => ResponseCode::BADMODE,
        "BADNAME" => ResponseCode::BADNAME,
        "BADALG" => ResponseCode::BADALG,
        "BADTRUNC" => ResponseCode::BADTRUNC,
        "BADCOOKIE" => ResponseCode::BADCOOKIE,
        _ => {
            return Err(format!(
                "unknown rcode '{s}'; expected a number or a name such as NOERROR, SERVFAIL, NXDOMAIN, or REFUSED"
            )
            .into());
        }
    };
    Ok(u16::from(code))
}

/// Parses a named or numeric DNS record type.
pub fn parse_record_type(s: &str) -> PluginResult<u16> {
    use hickory_proto::rr::RecordType;

    let s = s.trim();
    if s.is_empty() {
        return Err("empty record type".into());
    }
    if let Ok(value) = s.parse::<u16>() {
        return Ok(value);
    }
    let record_type = s.to_ascii_uppercase().parse::<RecordType>().map_err(
        |e| -> Box<dyn std::error::Error + Send + Sync> {
            format!("unknown record type '{s}': {e}").into()
        },
    )?;
    Ok(u16::from(record_type))
}

/// Deserializes a YAML string into a concrete type.
///
/// This is a convenience wrapper so downstream crates don't need
/// to depend on serde_saphyr directly.
pub fn deserialize_yaml_str<T: serde::de::DeserializeOwned>(
    yaml: &str,
) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
    Ok(serde_saphyr::from_str(yaml)?)
}

/// Custom deserializer that captures any YAML value subtree as a string.
///
/// Scalar values are captured directly. Mappings and sequences are deserialized
/// into a generic container and re-serialized back to a YAML string, preserving
/// the structure for later on-demand deserialization by each plugin.
fn value_to_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de;

    /// A generic YAML value that can hold any YAML structure.
    /// Used only as a bridge to re-serialize complex args to a string.
    #[derive(serde::Deserialize, serde::Serialize)]
    #[serde(untagged)]
    enum GenericYaml {
        Null,
        Bool(bool),
        Int(i64),
        Float(f64),
        String(String),
        Seq(Vec<GenericYaml>),
        Map(std::collections::BTreeMap<String, GenericYaml>),
    }

    struct ValueVisitor;
    impl<'de> de::Visitor<'de> for ValueVisitor {
        type Value = String;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("any YAML value")
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(v.to_string())
        }

        fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
            Ok(v)
        }

        fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
            Ok(v.to_string())
        }

        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(v.to_string())
        }

        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(v.to_string())
        }

        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            Ok(v.to_string())
        }

        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(String::new())
        }

        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(String::new())
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            use serde::Deserialize;
            let values: Vec<GenericYaml> =
                Vec::deserialize(de::value::SeqAccessDeserializer::new(seq))?;
            serde_saphyr::to_string(&values).map_err(de::Error::custom)
        }

        fn visit_map<A: de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            use serde::Deserialize;
            use std::collections::BTreeMap;
            let values: BTreeMap<String, GenericYaml> =
                BTreeMap::deserialize(de::value::MapAccessDeserializer::new(map))?;
            serde_saphyr::to_string(&values).map_err(de::Error::custom)
        }
    }
    deserializer.deserialize_any(ValueVisitor)
}

fn trim_prefix_field<'a>(s: &'a str, prefix: &str) -> (&'a str, bool) {
    if let Some(rest) = s.strip_prefix(prefix) {
        (rest.trim(), true)
    } else {
        (s, false)
    }
}

/// Loads data from a file or returns inline text.
///
/// If `s` starts with `file:`, the rest is treated as a file path and its
/// contents are loaded. Otherwise `s` is returned as-is.
///
/// This allows matchers to accept either inline data or file references:
/// ```text
/// qname "domain:example.com example.org"    # inline
/// qname "file:blocklist.txt"                # from file
/// ```
pub fn load_file_or_inline(s: &str) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let s = s.trim();
    if let Some(path) = s.strip_prefix("file:") {
        let path = path.trim();
        std::fs::read_to_string(path).map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
            format!("failed to load file '{}': {}", path, e).into()
        })
    } else {
        Ok(s.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_match_type_with_args() {
        let mc = parse_match("qtype 1 28");
        assert_eq!(mc.match_type, "qtype");
        assert_eq!(mc.args, "1 28");
        assert!(!mc.reverse);
        assert!(mc.tag.is_empty());
    }

    #[test]
    fn parse_match_type_with_reverse() {
        let mc = parse_match("! qname example.com");
        assert!(mc.reverse);
        assert_eq!(mc.match_type, "qname");
        assert_eq!(mc.args, "example.com");
    }

    #[test]
    fn parse_match_type_no_args() {
        let mc = parse_match("has_resp");
        assert_eq!(mc.match_type, "has_resp");
        assert!(mc.args.is_empty());
    }

    #[test]
    fn parse_exec_internal_tag() {
        let (tag, typ, args) = parse_exec("$forward_google");
        assert_eq!(tag, "forward_google");
        assert!(typ.is_empty());
        assert!(args.is_empty());
    }

    #[test]
    fn parse_exec_type_with_args() {
        let (tag, typ, args) = parse_exec("reject 5");
        assert!(tag.is_empty());
        assert_eq!(typ, "reject");
        assert_eq!(args, "5");
    }

    #[test]
    fn parse_rule_args_full() {
        let ra = RuleArgs {
            matches: vec!["qtype 1".to_string(), "!has_resp".to_string()],
            exec: "accept".to_string(),
            ..Default::default()
        };
        let rc = parse_rule_args(&ra).unwrap();
        assert_eq!(rc.matches.len(), 2);
        assert_eq!(rc.matches[0].match_type, "qtype");
        assert_eq!(rc.matches[0].args, "1");
        assert!(rc.matches[1].reverse);
        assert_eq!(rc.matches[1].match_type, "has_resp");
        assert_eq!(rc.plugin_type, "accept");
        assert!(!rc.accept_on_response);
    }

    #[test]
    fn legacy_dollar_refs_are_rejected() {
        for yaml in [
            "do: $cache\n",
            "when: { qname: $blocked }\ndo: accept\n",
            "when: $blocked\ndo: accept\n",
            "when: { qname: [\"!$blocked\"] }\ndo: accept\n",
            "exec: $forward\n",
            "do: run($cache)\n",
        ] {
            let ra: RuleArgs = serde_saphyr::from_str(yaml).unwrap();
            assert!(parse_rule_args(&ra).is_err(), "accepted legacy ref: {yaml}");
        }
    }

    #[test]
    fn when_defaults_to_accept_on_response() {
        let ra: RuleArgs =
            serde_saphyr::from_str("when: { qname: example.com }\ndo: forward\n").unwrap();
        let rc = parse_rule_args(&ra).unwrap();
        assert!(rc.accept_on_response);

        let ra: RuleArgs = serde_saphyr::from_str(
            "when: { qname: example.com }\ndo: forward\non_response: continue\n",
        )
        .unwrap();
        let rc = parse_rule_args(&ra).unwrap();
        assert!(!rc.accept_on_response);
    }

    #[test]
    fn name_resolver_uses_the_right_namespace() {
        let mut resolver = NameResolver::default();
        resolver.add_domain_set("dual");
        resolver.add_domain_set("cn");
        resolver.add_exec("dual");
        resolver.add_exec("main");

        let ra: RuleArgs =
            serde_saphyr::from_str("when: { qname: [dual, example.com, cn] }\ndo: dual\n").unwrap();
        let mut rc = parse_rule_args(&ra).unwrap();
        resolver.resolve_rule(&mut rc).unwrap();
        assert_eq!(rc.matches[0].args, "$dual example.com $cn");
        assert_eq!(rc.tag, "dual");
        assert!(rc.plugin_type.is_empty());

        let ra: RuleArgs = serde_saphyr::from_str("do: main\n").unwrap();
        let mut rc = parse_rule_args(&ra).unwrap();
        resolver.resolve_rule(&mut rc).unwrap();
        assert_eq!(rc.tag, "main");
    }

    #[test]
    fn name_resolver_does_not_cross_namespaces() {
        let mut resolver = NameResolver::default();
        resolver.add_exec("only_forwarder");

        let ra: RuleArgs =
            serde_saphyr::from_str("when: { qname: only_forwarder }\ndo: accept\n").unwrap();
        let mut rc = parse_rule_args(&ra).unwrap();
        resolver.resolve_rule(&mut rc).unwrap();
        // Not a domain set, so it stays a literal qname expression.
        assert_eq!(rc.matches[0].args, "only_forwarder");
        assert!(rc.matches[0].tag.is_empty());
    }

    #[test]
    fn name_resolver_rejects_arguments_on_named_actions() {
        let mut resolver = NameResolver::default();
        resolver.add_exec("main");
        let ra: RuleArgs = serde_saphyr::from_str("do: main extra\n").unwrap();
        let mut rc = parse_rule_args(&ra).unwrap();
        assert!(resolver.resolve_rule(&mut rc).is_err());
    }

    #[test]
    fn function_calls_are_not_shadowed_by_named_plugins() {
        let mut resolver = NameResolver::default();
        resolver.add_exec("cache");
        let ra: RuleArgs = serde_saphyr::from_str("do: cache(4096)\n").unwrap();
        let mut rc = parse_rule_args(&ra).unwrap();
        resolver.resolve_rule(&mut rc).unwrap();
        assert!(rc.tag.is_empty());
        assert_eq!(rc.plugin_type, "cache");
        assert_eq!(rc.args, "4096");
    }

    #[test]
    fn bare_matcher_name_resolves_to_tag() {
        let mut resolver = NameResolver::default();
        resolver.add_domain_set("blocked");
        let ra: RuleArgs = serde_saphyr::from_str("when: blocked\ndo: reject\n").unwrap();
        let mut rc = parse_rule_args(&ra).unwrap();
        resolver.resolve_rule(&mut rc).unwrap();
        assert_eq!(rc.matches[0].tag, "blocked");
        assert!(rc.matches[0].match_type.is_empty());
    }

    #[test]
    fn parse_rule_args_when_do() {
        let ra: RuleArgs = serde_saphyr::from_str(
            r#"
when:
  qname: [cn, prefer_cn]
  qtype: [A, AAAA]
do: reject(NXDOMAIN)
on_response: accept
"#,
        )
        .unwrap();
        let rc = parse_rule_args(&ra).unwrap();
        assert_eq!(rc.matches.len(), 2);
        assert_eq!(rc.matches[0].match_type, "qname");
        assert_eq!(rc.matches[0].args, "cn prefer_cn");
        assert_eq!(rc.matches[1].match_type, "qtype");
        assert_eq!(rc.matches[1].args, "A AAAA");
        assert_eq!(rc.plugin_type, "reject");
        assert_eq!(rc.args, "NXDOMAIN");
        assert!(rc.accept_on_response);
    }

    #[test]
    fn parse_rule_args_when_bool_and_not() {
        let ra: RuleArgs = serde_saphyr::from_str(
            r#"
when:
  has_resp: true
  not:
    qname: blocked
do: accept()
"#,
        )
        .unwrap();
        let rc = parse_rule_args(&ra).unwrap();
        assert_eq!(rc.matches.len(), 2);
        assert_eq!(rc.matches[0].match_type, "has_resp");
        assert!(!rc.matches[0].reverse);
        assert_eq!(rc.matches[1].match_type, "qname");
        assert_eq!(rc.matches[1].args, "blocked");
        assert!(rc.matches[1].reverse);
        assert_eq!(rc.plugin_type, "accept");
    }

    #[test]
    fn parse_rule_args_run_and_drop() {
        let ra: RuleArgs = serde_saphyr::from_str("do: run(process_cache)\n").unwrap();
        let rc = parse_rule_args(&ra).unwrap();
        assert_eq!(rc.tag, "process_cache");

        let ra: RuleArgs = serde_saphyr::from_str("do: drop()\n").unwrap();
        let rc = parse_rule_args(&ra).unwrap();
        assert_eq!(rc.plugin_type, "drop_resp");

        let ra: RuleArgs = serde_saphyr::from_str("do: accept(None)\n").unwrap();
        let rc = parse_rule_args(&ra).unwrap();
        assert_eq!(rc.plugin_type, "accept");
        assert!(rc.args.is_empty());
    }

    #[test]
    fn parse_rule_args_rejects_mixed_forms() {
        let ra: RuleArgs = serde_saphyr::from_str(
            "matches: qname example.com\nexec: accept\nwhen: { has_resp: true }\n",
        )
        .unwrap();
        assert!(parse_rule_args(&ra).is_err());
    }

    #[test]
    fn parse_match_splits_on_tabs() {
        let mc = parse_match("qname\texample.com");
        assert_eq!(mc.match_type, "qname");
        assert_eq!(mc.args, "example.com");
    }

    #[test]
    fn parse_named_rcodes_and_types() {
        use hickory_proto::op::ResponseCode;
        use hickory_proto::rr::RecordType;

        assert_eq!(
            parse_rcode("NXDOMAIN").unwrap(),
            u16::from(ResponseCode::NXDomain)
        );
        assert_eq!(
            parse_rcode("server-failure").unwrap(),
            u16::from(ResponseCode::ServFail)
        );
        assert_eq!(parse_rcode("3").unwrap(), 3);
        assert!(parse_rcode("no-such-code").is_err());

        assert_eq!(
            parse_record_type("AAAA").unwrap(),
            u16::from(RecordType::AAAA)
        );
        assert_eq!(
            parse_record_type("aaaa").unwrap(),
            u16::from(RecordType::AAAA)
        );
        assert_eq!(parse_record_type("28").unwrap(), 28);
        assert!(parse_record_type("NOTATYPE").is_err());
    }

    #[test]
    fn parses_typed_sections() {
        let cfg: Config = serde_saphyr::from_str(
            r#"
forwarders:
  nova:
    concurrent: 3
    bootstrap: 223.5.5.5
    upstreams:
      - https://dns.example/dns-query
      - 1.1.1.1
domain_sets:
  blocked:
    - ads.example
    - tracker.example
  cn:
    files: /etc/redns/direct-list.txt
caches:
  process_cache:
    size: 4096
fallbacks:
  fallback:
    primary: main
    secondary: foreign
sequences:
  main:
    - when: { qname: blocked }
      do: reject(NXDOMAIN)
servers:
  - listen: ["0.0.0.0:53", "[::]:53"]
    entry: main
"#,
        )
        .unwrap();

        assert_eq!(cfg.forwarders.len(), 1);
        assert!(cfg.forwarders["nova"].0.contains("concurrent"));
        assert_eq!(cfg.domain_sets.len(), 2);
        assert!(cfg.domain_sets["blocked"].0.contains("ads.example"));
        assert_eq!(cfg.sequences["main"].len(), 1);
        assert_eq!(cfg.servers[0].addresses().len(), 2);
    }

    #[test]
    fn server_accepts_legacy_addr_and_listen() {
        let cfg: Config = serde_saphyr::from_str(
            "servers:\n  - addr: \"127.0.0.1:53\"\n    entry: main\n  - listen: \"0.0.0.0:53\"\n    entry: main\n",
        )
        .unwrap();
        assert_eq!(cfg.servers[0].addresses(), vec!["127.0.0.1:53"]);
        assert_eq!(cfg.servers[1].addresses(), vec!["0.0.0.0:53"]);
    }

    #[test]
    fn asn_db_accepts_single_path_and_list() {
        let cfg: Config = serde_saphyr::from_str("asn_db: /etc/redns/origin-asn.mmdb\n").unwrap();
        assert_eq!(cfg.asn_db, vec!["/etc/redns/origin-asn.mmdb".to_string()]);

        let cfg: Config = serde_saphyr::from_str("asn_db:\n  - a.mmdb\n  - b.mmdb\n").unwrap();
        assert_eq!(cfg.asn_db, vec!["a.mmdb".to_string(), "b.mmdb".to_string()]);
    }

    #[test]
    fn asn_db_defaults_to_empty() {
        let cfg: Config = serde_saphyr::from_str("log:\n  level: info\n").unwrap();
        assert!(cfg.asn_db.is_empty());
    }

    #[test]
    fn dashboard_config_persist_defaults_to_false() {
        let cfg: Config =
            serde_saphyr::from_str("dashboard:\n  http: \"127.0.0.1:9090\"\n").unwrap();
        assert!(!cfg.dashboard.persist, "persist should default to false");
    }

    #[test]
    fn dashboard_config_persist_explicitly_false() {
        let cfg: Config =
            serde_saphyr::from_str("dashboard:\n  http: \"127.0.0.1:9090\"\n  persist: false\n")
                .unwrap();
        assert!(!cfg.dashboard.persist);
    }

    #[test]
    fn dashboard_config_persist_explicitly_true() {
        let cfg: Config =
            serde_saphyr::from_str("dashboard:\n  http: \"127.0.0.1:9090\"\n  persist: true\n")
                .unwrap();
        assert!(cfg.dashboard.persist);
    }
}
