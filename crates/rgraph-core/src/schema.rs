//! Declarative graph schema: node labels, edge types, weights, degree penalties, and query profiles.
//!
//! Unlike hardcoded domain models, `rgraph` stores its schema alongside the snapshot:
//!
//! - Up to **255** named node labels (`LabelId = u8`, `0` reserved for `Unknown`).
//! - Up to **64** named edge types (`EdgeTypeId = u8`, bitmask `u64`).
//! - Configurable base weights (`> 0.0`), directedness, and optional logarithmic degree penalty
//!   `alpha * ln(1 + degree)` per label.
//! - Named query [`Profile`]s defining allowed edge types, hub thresholds, mass-node limits,
//!   traversal direction, hop limits, and default cost caps.
//!
//! The schema can be constructed programmatically in Rust, parsed from a `schema.toml` file
//! (without external dependencies in core), or embedded directly inside an `RGRAPH01` snapshot.

use std::collections::BTreeMap;
use std::io::{self, ErrorKind};

/// Compact node label index (`0` = unknown, `1..=255` = schema-defined labels).
pub type LabelId = u8;

/// Compact edge type index (`0..64`), matching bit position in a `u64` type mask.
pub type EdgeTypeId = u8;

/// Maximum number of edge types supported by the `u64` bitmask.
pub const MAX_EDGE_TYPES: usize = 64;

/// Maximum number of user-defined node labels (`1..=255`).
pub const MAX_LABELS: usize = 255;

/// Traversal direction mode for a query view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
#[repr(u8)]
pub enum Direction {
    /// Traverse edges in both directions regardless of stored orientation.
    #[default]
    Undirected = 0,
    /// Traverse only along stored edge direction (`u -> v`).
    Outgoing = 1,
    /// Traverse only against stored edge direction (`v -> u`).
    Incoming = 2,
    /// Respect each edge type's `directed` flag from the schema: directed edge types follow
    /// stored direction (`u -> v`), while undirected edge types (`directed = false`) traverse
    /// in both directions.
    Schema = 3,
    /// Exact reverse of [`Direction::Schema`] (directed edge types traversed incoming `v -> u`,
    /// undirected edge types traversed in both directions). Used by reverse A* and bidirectional BFS.
    SchemaReverse = 4,
}

impl Direction {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Undirected => "undirected",
            Self::Outgoing => "outgoing",
            Self::Incoming => "incoming",
            Self::Schema => "schema",
            Self::SchemaReverse => "schema_reverse",
        }
    }

    #[must_use]
    pub fn from_name(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "undirected" | "both" => Some(Self::Undirected),
            "outgoing" | "out" | "forward" => Some(Self::Outgoing),
            "incoming" | "in" | "reverse" => Some(Self::Incoming),
            "schema" | "mixed" => Some(Self::Schema),
            "schema_reverse" | "schema-reverse" => Some(Self::SchemaReverse),
            _ => None,
        }
    }

    #[must_use]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Undirected),
            1 => Some(Self::Outgoing),
            2 => Some(Self::Incoming),
            3 => Some(Self::Schema),
            4 => Some(Self::SchemaReverse),
            _ => None,
        }
    }

    /// Opposite traversal direction (used by reverse A* potential and bidirectional BFS).
    #[must_use]
    pub const fn reversed(self) -> Self {
        match self {
            Self::Undirected => Self::Undirected,
            Self::Outgoing => Self::Incoming,
            Self::Incoming => Self::Outgoing,
            Self::Schema => Self::SchemaReverse,
            Self::SchemaReverse => Self::Schema,
        }
    }
}

/// Definition of a node label in the schema.
#[derive(Debug, Clone, PartialEq)]
pub struct LabelSpec {
    pub id: LabelId,
    pub name: String,
    /// Whether nodes with this label incur a logarithmic degree penalty `alpha * ln(1 + degree)`.
    pub penalized: bool,
}

/// Per-edge-type override controlling which endpoints incur logarithmic degree penalty
/// `alpha * ln(1 + degree)` regardless of their node label's `penalized` flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum EndpointPenalty {
    /// Inherit degree penalties solely from each endpoint's [`LabelSpec::penalized`] flag.
    #[default]
    LabelDefault = 0,
    /// Also penalize the stored target endpoint of edges of this type.
    Target = 1,
    /// Also penalize both endpoints of edges of this type.
    Both = 2,
}

impl EndpointPenalty {
    #[must_use]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::LabelDefault),
            1 => Some(Self::Target),
            2 => Some(Self::Both),
            _ => None,
        }
    }

    #[must_use]
    pub fn from_str_name(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "label_default" | "default" => Some(Self::LabelDefault),
            "target" => Some(Self::Target),
            "both" => Some(Self::Both),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::LabelDefault => "label_default",
            Self::Target => "target",
            Self::Both => "both",
        }
    }
}

/// Definition of an edge type in the schema.
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeTypeSpec {
    pub id: EdgeTypeId,
    pub name: String,
    /// Base cost of traversing one edge of this type. Must be strictly positive (`> 0.0`).
    pub base_weight: f64,
    /// Whether the stored direction is semantically significant (e.g. `FOUNDER_OF`, `TRANSFER`).
    pub directed: bool,
    /// Optional reverse weight when traversing backward in `Undirected` mode.
    /// When `None`, the edge is symmetric (`reverse_weight == base_weight`).
    pub reverse_weight: Option<f64>,
    /// Per-edge-type endpoint degree-penalty mode (defaults to [`EndpointPenalty::LabelDefault`]).
    pub endpoint_penalty: EndpointPenalty,
}

/// Named query profile bundling traversal rules, edge-type mask, and mass-node limits.
#[derive(Debug, Clone, PartialEq)]
pub struct Profile {
    pub name: String,
    /// Bitmask of traversable edge types (bit `id` set => edge type `id` allowed).
    pub allowed_types: u64,
    /// Traversal direction.
    pub direction: Direction,
    /// Nodes with `degree > hub_threshold` may terminate a path (and be expanded if they are
    /// the query source) but are never traversed through as intermediate nodes.
    pub hub_threshold: u32,
    /// Default hop limit for searches under this profile.
    pub max_hops: u8,
    /// Default cost ceiling for weighted searches under this profile.
    pub default_cost_cap: f64,
    /// If `true`, the query's own source/target endpoints are exempt from `mass_limits`.
    pub exempt_endpoints: bool,
    /// Optional per-edge-type degree cap on the target (far end of stored edge) context node.
    /// For example, an edge `(Person)-[HAS_PHONE]->(Phone)` can cap `Phone` degree at `4`.
    pub mass_limits: BTreeMap<EdgeTypeId, u32>,
}

impl Profile {
    /// Look up the mass-node degree limit for an edge type, if configured.
    #[must_use]
    pub fn mass_limit(&self, edge_type: EdgeTypeId) -> Option<u32> {
        self.mass_limits.get(&edge_type).copied()
    }
}

/// Complete schema describing a graph snapshot and its weight/profile model.
#[derive(Debug, Clone, PartialEq)]
pub struct Schema {
    /// Coefficient `alpha` in `degree_penalty(n) = alpha * ln(1 + degree(n))`.
    /// Set to `0.0` to disable degree penalties globally.
    pub degree_penalty_alpha: f64,
    /// Deterministic tie-break increment `(edge_type_id + 1) * tie_break_eps`.
    /// Default is `1e-6`. Set to `0.0` to disable type-based tie-breaking.
    pub tie_break_eps: f64,
    /// Node labels (`id` matches `1..=labels.len()`).
    pub labels: Vec<LabelSpec>,
    /// Edge types (`id` matches `0..edge_types.len()`, at most 64).
    pub edge_types: Vec<EdgeTypeSpec>,
    /// Named query profiles. At least one (`default`) is always available via [`Schema::default_profile`].
    pub profiles: Vec<Profile>,
}

impl Default for Schema {
    fn default() -> Self {
        Self {
            degree_penalty_alpha: 0.5,
            tie_break_eps: 1e-6,
            labels: Vec::new(),
            edge_types: Vec::new(),
            profiles: Vec::new(),
        }
    }
}

impl Schema {
    /// Start building an empty schema with the given degree penalty coefficient (`alpha`).
    #[must_use]
    pub fn new(degree_penalty_alpha: f64) -> Self {
        Self { degree_penalty_alpha, ..Self::default() }
    }

    /// Add a node label and return its assigned [`LabelId`] (`1..=255`).
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidInput` if `name` is empty, already exists, or `MAX_LABELS` is reached.
    pub fn add_label(&mut self, name: impl Into<String>, penalized: bool) -> io::Result<LabelId> {
        let name = name.into();
        if name.is_empty() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "label name cannot be empty"));
        }
        if self.label_by_name(&name).is_some() {
            return Err(io::Error::new(ErrorKind::InvalidInput, format!("duplicate label name: {name}")));
        }
        if self.labels.len() >= MAX_LABELS {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("schema supports at most {MAX_LABELS} labels"),
            ));
        }
        let id = LabelId::try_from(self.labels.len() + 1).map_err(|_| {
            io::Error::new(ErrorKind::InvalidInput, format!("schema supports at most {MAX_LABELS} labels"))
        })?;
        self.labels.push(LabelSpec { id, name, penalized });
        Ok(id)
    }

    /// Add an edge type and return its assigned [`EdgeTypeId`] (`0..64`).
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidInput` if `name` is empty/duplicate, `base_weight` is invalid,
    /// or `MAX_EDGE_TYPES` is reached.
    pub fn add_edge_type(
        &mut self,
        name: impl Into<String>,
        base_weight: f64,
        directed: bool,
    ) -> io::Result<EdgeTypeId> {
        self.add_edge_type_with_reverse(name, base_weight, directed, None)
    }

    /// Add an edge type with an optional asymmetric reverse weight.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidInput` if `name` is empty/duplicate, weights are invalid,
    /// or `MAX_EDGE_TYPES` is reached.
    pub fn add_edge_type_with_reverse(
        &mut self,
        name: impl Into<String>,
        base_weight: f64,
        directed: bool,
        reverse_weight: Option<f64>,
    ) -> io::Result<EdgeTypeId> {
        let name = name.into();
        if name.is_empty() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "edge type name cannot be empty"));
        }
        if !base_weight.is_finite() || base_weight <= 0.0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("edge type {name}: base_weight must be finite and > 0.0, got {base_weight}"),
            ));
        }
        if let Some(rw) = reverse_weight
            && (!rw.is_finite() || rw <= 0.0)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("edge type {name}: reverse_weight must be finite and > 0.0, got {rw}"),
            ));
        }
        if self.edge_type_by_name(&name).is_some() {
            return Err(io::Error::new(ErrorKind::InvalidInput, format!("duplicate edge type name: {name}")));
        }
        if self.edge_types.len() >= MAX_EDGE_TYPES {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("schema supports at most {MAX_EDGE_TYPES} edge types"),
            ));
        }
        let id = EdgeTypeId::try_from(self.edge_types.len()).map_err(|_| {
            io::Error::new(ErrorKind::InvalidInput, format!("schema supports at most {MAX_EDGE_TYPES} edge types"))
        })?;
        self.edge_types.push(EdgeTypeSpec {
            id,
            name,
            base_weight,
            directed,
            reverse_weight,
            endpoint_penalty: EndpointPenalty::LabelDefault,
        });
        Ok(id)
    }

    /// Configure the [`EndpointPenalty`] mode for an existing edge type.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidInput` if `id` does not exist in this schema.
    pub fn set_edge_type_endpoint_penalty(&mut self, id: EdgeTypeId, penalty: EndpointPenalty) -> io::Result<()> {
        let spec = self
            .edge_types
            .get_mut(id as usize)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, format!("unknown edge type id {id}")))?;
        spec.endpoint_penalty = penalty;
        Ok(())
    }

    /// Register a named query profile.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidInput` if the profile name is empty/duplicate or bounds are invalid.
    pub fn add_profile(&mut self, profile: Profile) -> io::Result<()> {
        if profile.name.is_empty() {
            return Err(io::Error::new(ErrorKind::InvalidInput, "profile name cannot be empty"));
        }
        if profile.max_hops == 0 {
            return Err(io::Error::new(ErrorKind::InvalidInput, "profile max_hops must be >= 1"));
        }
        if !profile.default_cost_cap.is_finite() || profile.default_cost_cap <= 0.0 {
            return Err(io::Error::new(ErrorKind::InvalidInput, "profile default_cost_cap must be finite and > 0.0"));
        }
        if self.profile_by_name(&profile.name).is_some() {
            return Err(io::Error::new(ErrorKind::InvalidInput, format!("duplicate profile name: {}", profile.name)));
        }
        self.profiles.push(profile);
        Ok(())
    }

    /// Bitmask covering every edge type registered in this schema.
    #[must_use]
    pub fn all_edge_types_mask(&self) -> u64 {
        let n = self.edge_types.len();
        if n == 0 {
            0
        } else if n >= 64 {
            u64::MAX
        } else {
            (1u64 << n) - 1
        }
    }

    /// Smallest positive base weight across all edge types (or `1.0` if empty).
    #[must_use]
    pub fn min_base_weight(&self) -> f64 {
        self.edge_types
            .iter()
            .flat_map(|e| std::iter::once(e.base_weight).chain(e.reverse_weight))
            .fold(f64::INFINITY, f64::min)
            .min(if self.edge_types.is_empty() { 1.0 } else { f64::INFINITY })
    }

    /// Whether every edge type in this schema has symmetric forward/reverse weights.
    #[must_use]
    pub fn is_symmetric(&self) -> bool {
        self.edge_types.iter().all(|e| e.reverse_weight.is_none_or(|rw| (rw - e.base_weight).abs() < 1e-12))
    }

    #[must_use]
    pub fn label_by_name(&self, name: &str) -> Option<LabelId> {
        self.labels.iter().find(|l| l.name == name).map(|l| l.id)
    }

    #[must_use]
    pub fn label_name(&self, id: LabelId) -> &str {
        if id == 0 {
            return "Unknown";
        }
        self.labels.get((id - 1) as usize).map_or("Unknown", |l| l.name.as_str())
    }

    #[must_use]
    pub fn label_is_penalized(&self, id: LabelId) -> bool {
        if id == 0 {
            return false;
        }
        self.labels.get((id - 1) as usize).is_some_and(|l| l.penalized)
    }

    #[must_use]
    pub fn edge_type_by_name(&self, name: &str) -> Option<EdgeTypeId> {
        self.edge_types.iter().find(|e| e.name == name).map(|e| e.id)
    }

    #[must_use]
    pub fn edge_type_name(&self, id: EdgeTypeId) -> &str {
        self.edge_types.get(id as usize).map_or("UNKNOWN", |e| e.name.as_str())
    }

    #[must_use]
    #[inline]
    pub fn base_weight(&self, id: EdgeTypeId, forward: bool) -> f64 {
        match self.edge_types.get(id as usize) {
            Some(spec) => {
                if forward {
                    spec.base_weight
                } else {
                    spec.reverse_weight.unwrap_or(spec.base_weight)
                }
            }
            None => 1.0,
        }
    }

    #[must_use]
    pub fn profile_by_name(&self, name: &str) -> Option<&Profile> {
        self.profiles.iter().find(|p| p.name == name)
    }

    /// Return the profile named `"default"`, or the first registered profile, or a synthesized
    /// open profile allowing all edge types.
    #[must_use]
    pub fn default_profile(&self) -> Profile {
        if let Some(p) = self.profile_by_name("default").or_else(|| self.profiles.first()) {
            return p.clone();
        }
        Profile {
            name: "default".to_string(),
            allowed_types: self.all_edge_types_mask(),
            direction: Direction::Undirected,
            hub_threshold: 50_000,
            max_hops: 7,
            default_cost_cap: 18.0,
            exempt_endpoints: true,
            mass_limits: BTreeMap::new(),
        }
    }

    /// Validate internal schema invariants.
    ///
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if weights, IDs, counts, or profiles violate schema invariants.
    pub fn validate(&self) -> io::Result<()> {
        use std::collections::HashSet;

        if !self.degree_penalty_alpha.is_finite() || self.degree_penalty_alpha < 0.0 {
            return Err(io::Error::new(ErrorKind::InvalidData, "degree_penalty_alpha must be finite and >= 0.0"));
        }
        if !self.tie_break_eps.is_finite() || self.tie_break_eps < 0.0 {
            return Err(io::Error::new(ErrorKind::InvalidData, "tie_break_eps must be finite and >= 0.0"));
        }
        if self.labels.len() > MAX_LABELS {
            return Err(io::Error::new(ErrorKind::InvalidData, "too many labels in schema"));
        }
        if self.edge_types.len() > MAX_EDGE_TYPES {
            return Err(io::Error::new(ErrorKind::InvalidData, "too many edge types in schema"));
        }
        let mut seen_labels = HashSet::with_capacity(self.labels.len());
        for (i, l) in self.labels.iter().enumerate() {
            if l.name.is_empty() {
                return Err(io::Error::new(ErrorKind::InvalidData, "label name cannot be empty"));
            }
            if !seen_labels.insert(l.name.as_str()) {
                return Err(io::Error::new(ErrorKind::InvalidData, format!("duplicate label name: {}", l.name)));
            }
            if l.id as usize != i + 1 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("label {} has non-contiguous id {}", l.name, l.id),
                ));
            }
        }
        let mut seen_ets = HashSet::with_capacity(self.edge_types.len());
        for (i, e) in self.edge_types.iter().enumerate() {
            if e.name.is_empty() {
                return Err(io::Error::new(ErrorKind::InvalidData, "edge type name cannot be empty"));
            }
            if !seen_ets.insert(e.name.as_str()) {
                return Err(io::Error::new(ErrorKind::InvalidData, format!("duplicate edge type name: {}", e.name)));
            }
            if e.id as usize != i {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edge type {} has non-contiguous id {}", e.name, e.id),
                ));
            }
            if !e.base_weight.is_finite() || e.base_weight <= 0.0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edge type {} has invalid weight {}", e.name, e.base_weight),
                ));
            }
            if let Some(rw) = e.reverse_weight
                && (!rw.is_finite() || rw <= 0.0)
            {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("edge type {} has invalid reverse_weight {rw}", e.name),
                ));
            }
        }
        let valid_mask = self.all_edge_types_mask();
        let mut seen_profiles = HashSet::with_capacity(self.profiles.len());
        for p in &self.profiles {
            if p.name.is_empty() {
                return Err(io::Error::new(ErrorKind::InvalidData, "profile name cannot be empty"));
            }
            if !seen_profiles.insert(p.name.as_str()) {
                return Err(io::Error::new(ErrorKind::InvalidData, format!("duplicate profile name: {}", p.name)));
            }
            if p.max_hops == 0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("profile '{}' has invalid max_hops 0", p.name),
                ));
            }
            if !p.default_cost_cap.is_finite() || p.default_cost_cap <= 0.0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("profile '{}' has invalid default_cost_cap {}", p.name, p.default_cost_cap),
                ));
            }
            if (p.allowed_types & !valid_mask) != 0 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("profile '{}' references undefined edge type bits", p.name),
                ));
            }
            for &et in p.mass_limits.keys() {
                if (et as usize) >= self.edge_types.len() {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("profile '{}' mass_limits references unknown edge type id {et}", p.name),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Parse a declarative `schema.toml` document without external TOML dependencies.
    ///
    /// Supported sections:
    /// ```toml
    /// [model]
    /// degree_penalty_alpha = 0.5
    /// tie_break_eps = 1e-6
    ///
    /// [[labels]]
    /// name = "Account"
    /// penalized = true
    ///
    /// [[edge_types]]
    /// name = "TRANSFER"
    /// weight = 2.0
    /// directed = true
    /// reverse_weight = 4.0 # optional
    ///
    /// [[profiles]]
    /// name = "default"
    /// allowed_types = ["TRANSFER", "OWNS"] # or "*" for all
    /// direction = "undirected"             # undirected | outgoing | incoming
    /// hub_threshold = 50000
    /// max_hops = 7
    /// default_cost_cap = 18.0
    /// exempt_endpoints = true
    /// mass_limits = { OWNS = 10 }
    /// ```
    /// # Errors
    ///
    /// Returns `io::ErrorKind::InvalidData` if the TOML syntax, types, or schema constraints are invalid.
    #[expect(
        clippy::too_many_lines,
        reason = "multi-step routine kept inline for sequential readability and performance"
    )]
    pub fn from_toml_str(input: &str) -> io::Result<Self> {
        enum Section {
            Root,
            Model,
            Label(PendingLabel),
            EdgeType(PendingEdge),
            Profile(PendingProfile),
        }

        #[derive(Default)]
        struct PendingLabel {
            name: String,
            penalized: bool,
        }
        #[derive(Default)]
        struct PendingEdge {
            name: String,
            weight: Option<f64>,
            directed: bool,
            reverse_weight: Option<f64>,
            endpoint_penalty: EndpointPenalty,
        }
        struct PendingProfile {
            name: String,
            allowed_types: Option<Vec<String>>,
            direction: Direction,
            hub_threshold: u32,
            max_hops: u8,
            default_cost_cap: f64,
            exempt_endpoints: bool,
            mass_limits: Vec<(String, u32)>,
        }
        impl Default for PendingProfile {
            fn default() -> Self {
                Self {
                    name: String::new(),
                    allowed_types: None,
                    direction: Direction::Undirected,
                    hub_threshold: 50_000,
                    max_hops: 7,
                    default_cost_cap: 18.0,
                    exempt_endpoints: true,
                    mass_limits: Vec::new(),
                }
            }
        }

        let mut schema = Self::default();
        let mut raw_profiles: Vec<PendingProfile> = Vec::new();
        let mut section = Section::Root;

        let flush = |sec: Section, schema: &mut Self, profs: &mut Vec<PendingProfile>| -> io::Result<()> {
            match sec {
                Section::Root | Section::Model => Ok(()),
                Section::Label(l) => {
                    schema.add_label(l.name, l.penalized)?;
                    Ok(())
                }
                Section::EdgeType(e) => {
                    let w = e.weight.unwrap_or(1.0);
                    let id = schema.add_edge_type_with_reverse(e.name, w, e.directed, e.reverse_weight)?;
                    if e.endpoint_penalty != EndpointPenalty::LabelDefault {
                        schema.set_edge_type_endpoint_penalty(id, e.endpoint_penalty)?;
                    }
                    Ok(())
                }
                Section::Profile(p) => {
                    profs.push(p);
                    Ok(())
                }
            }
        };

        let logical_lines = coalesce_toml_lines(input)?;
        for (line_no, line) in logical_lines {
            let line = line.as_str();
            if line.starts_with("[[") && line.ends_with("]]") {
                flush(section, &mut schema, &mut raw_profiles)?;
                let header = line[2..line.len() - 2].trim();
                section = match header {
                    "labels" => Section::Label(PendingLabel::default()),
                    "edge_types" => Section::EdgeType(PendingEdge::default()),
                    "profiles" => Section::Profile(PendingProfile::default()),
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("schema line {line_no}: unknown array table [[{other}]]"),
                        ));
                    }
                };
                continue;
            }
            if line.starts_with('[') && line.ends_with(']') {
                flush(section, &mut schema, &mut raw_profiles)?;
                let header = line[1..line.len() - 1].trim();
                section = match header {
                    "model" => Section::Model,
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("schema line {line_no}: unknown table [{other}]"),
                        ));
                    }
                };
                continue;
            }
            let Some((k, v)) = line.split_once('=') else {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("schema line {line_no}: expected key = value"),
                ));
            };
            let key = k.trim();
            let val = v.trim();
            match &mut section {
                Section::Root | Section::Model => match key {
                    "degree_penalty_alpha" => {
                        schema.degree_penalty_alpha = parse_f64(val, line_no)?;
                    }
                    "tie_break_eps" => {
                        schema.tie_break_eps = parse_f64(val, line_no)?;
                    }
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("schema line {line_no}: unknown model key '{other}'"),
                        ));
                    }
                },
                Section::Label(l) => match key {
                    "name" => l.name = parse_toml_string(val, line_no)?,
                    "penalized" => l.penalized = parse_bool(val, line_no)?,
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("schema line {line_no}: unknown label key '{other}'"),
                        ));
                    }
                },
                Section::EdgeType(e) => match key {
                    "name" => e.name = parse_toml_string(val, line_no)?,
                    "weight" | "base_weight" => e.weight = Some(parse_f64(val, line_no)?),
                    "reverse_weight" => e.reverse_weight = Some(parse_f64(val, line_no)?),
                    "directed" => e.directed = parse_bool(val, line_no)?,
                    "endpoint_penalty" => {
                        let s = parse_toml_string(val, line_no)?;
                        e.endpoint_penalty = EndpointPenalty::from_str_name(&s).ok_or_else(|| {
                            io::Error::new(
                                ErrorKind::InvalidData,
                                format!("schema line {line_no}: invalid endpoint_penalty '{s}'"),
                            )
                        })?;
                    }
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("schema line {line_no}: unknown edge_type key '{other}'"),
                        ));
                    }
                },
                Section::Profile(p) => match key {
                    "name" => p.name = parse_toml_string(val, line_no)?,
                    "allowed_types" => p.allowed_types = Some(parse_string_list(val, line_no)?),
                    "direction" => {
                        let s = parse_toml_string(val, line_no)?;
                        p.direction = Direction::from_name(&s).ok_or_else(|| {
                            io::Error::new(
                                ErrorKind::InvalidData,
                                format!("schema line {line_no}: invalid direction '{s}'"),
                            )
                        })?;
                    }
                    "hub_threshold" => p.hub_threshold = parse_u32(val, line_no)?,
                    "max_hops" => p.max_hops = parse_u8(val, line_no)?,
                    "default_cost_cap" => p.default_cost_cap = parse_f64(val, line_no)?,
                    "exempt_endpoints" => p.exempt_endpoints = parse_bool(val, line_no)?,
                    "mass_limits" => p.mass_limits = parse_inline_u32_map(val, line_no)?,
                    other => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("schema line {line_no}: unknown profile key '{other}'"),
                        ));
                    }
                },
            }
        }
        flush(section, &mut schema, &mut raw_profiles)?;

        // Resolve profile edge-type names now that all edge types are known.
        for p in raw_profiles {
            let allowed_types = match p.allowed_types {
                None => schema.all_edge_types_mask(),
                Some(list) if list.len() == 1 && list[0] == "*" => schema.all_edge_types_mask(),
                Some(list) => {
                    let mut mask = 0u64;
                    for name in list {
                        let id = schema.edge_type_by_name(&name).ok_or_else(|| {
                            io::Error::new(
                                ErrorKind::InvalidData,
                                format!("profile '{}': unknown edge type '{name}'", p.name),
                            )
                        })?;
                        mask |= 1u64 << id;
                    }
                    mask
                }
            };
            let mut mass_limits = BTreeMap::new();
            for (ename, limit) in p.mass_limits {
                let id = schema.edge_type_by_name(&ename).ok_or_else(|| {
                    io::Error::new(
                        ErrorKind::InvalidData,
                        format!("profile '{}': unknown edge type '{ename}' in mass_limits", p.name),
                    )
                })?;
                mass_limits.insert(id, limit);
            }
            schema.add_profile(Profile {
                name: p.name,
                allowed_types,
                direction: p.direction,
                hub_threshold: p.hub_threshold,
                max_hops: p.max_hops,
                default_cost_cap: p.default_cost_cap,
                exempt_endpoints: p.exempt_endpoints,
                mass_limits,
            })?;
        }

        schema.validate()?;
        Ok(schema)
    }

    /// Serialize this schema into a declarative `schema.toml` document accepted by [`Schema::from_toml_str`].
    #[must_use]
    pub fn to_toml(&self) -> String {
        use std::fmt::Write as _;

        let mut out = String::new();
        let _ = writeln!(out, "[model]");
        let _ = writeln!(out, "degree_penalty_alpha = {}", self.degree_penalty_alpha);
        let _ = writeln!(out, "tie_break_eps = {}", self.tie_break_eps);

        for l in &self.labels {
            let _ = writeln!(out);
            let _ = writeln!(out, "[[labels]]");
            let _ = writeln!(out, "name = {}", format_toml_string(&l.name));
            let _ = writeln!(out, "penalized = {}", l.penalized);
        }

        for e in &self.edge_types {
            let _ = writeln!(out);
            let _ = writeln!(out, "[[edge_types]]");
            let _ = writeln!(out, "name = {}", format_toml_string(&e.name));
            let _ = writeln!(out, "weight = {}", e.base_weight);
            if let Some(rw) = e.reverse_weight {
                let _ = writeln!(out, "reverse_weight = {rw}");
            }
            let _ = writeln!(out, "directed = {}", e.directed);
            if e.endpoint_penalty != EndpointPenalty::LabelDefault {
                let _ = writeln!(out, "endpoint_penalty = \"{}\"", e.endpoint_penalty.as_str());
            }
        }

        let all_mask = self.all_edge_types_mask();
        for p in &self.profiles {
            let _ = writeln!(out);
            let _ = writeln!(out, "[[profiles]]");
            let _ = writeln!(out, "name = {}", format_toml_string(&p.name));
            if p.allowed_types == all_mask && !self.edge_types.is_empty() {
                let _ = writeln!(out, "allowed_types = \"*\"");
            } else {
                let names: Vec<String> = self
                    .edge_types
                    .iter()
                    .filter(|e| (p.allowed_types & (1u64 << e.id)) != 0)
                    .map(|e| format_toml_string(&e.name))
                    .collect();
                let _ = writeln!(out, "allowed_types = [{}]", names.join(", "));
            }
            let _ = writeln!(out, "direction = \"{}\"", p.direction.as_str());
            let _ = writeln!(out, "hub_threshold = {}", p.hub_threshold);
            let _ = writeln!(out, "max_hops = {}", p.max_hops);
            let _ = writeln!(out, "default_cost_cap = {}", p.default_cost_cap);
            let _ = writeln!(out, "exempt_endpoints = {}", p.exempt_endpoints);
            if !p.mass_limits.is_empty() {
                let entries: Vec<String> = p
                    .mass_limits
                    .iter()
                    .map(|(&et, &lim)| format!("{} = {lim}", format_toml_string(self.edge_type_name(et))))
                    .collect();
                let _ = writeln!(out, "mass_limits = {{ {} }}", entries.join(", "));
            }
        }
        out
    }

    /// Encode this schema into a deterministic little-endian binary blob for embedding in snapshots.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "schema tables (labels, edge types, profiles, mass limits) fit well within u32 length prefixes"
    )]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&1u32.to_le_bytes()); // schema codec version
        out.extend_from_slice(&self.degree_penalty_alpha.to_le_bytes());
        out.extend_from_slice(&self.tie_break_eps.to_le_bytes());

        out.extend_from_slice(&(self.labels.len() as u32).to_le_bytes());
        for l in &self.labels {
            out.push(l.id);
            out.push(u8::from(l.penalized));
            write_str(&mut out, &l.name);
        }

        out.extend_from_slice(&(self.edge_types.len() as u32).to_le_bytes());
        for e in &self.edge_types {
            out.push(e.id);
            out.push(u8::from(e.directed) | ((e.endpoint_penalty as u8) << 1));
            out.extend_from_slice(&e.base_weight.to_le_bytes());
            match e.reverse_weight {
                Some(rw) => {
                    out.push(1);
                    out.extend_from_slice(&rw.to_le_bytes());
                }
                None => out.push(0),
            }
            write_str(&mut out, &e.name);
        }

        out.extend_from_slice(&(self.profiles.len() as u32).to_le_bytes());
        for p in &self.profiles {
            write_str(&mut out, &p.name);
            out.extend_from_slice(&p.allowed_types.to_le_bytes());
            out.push(p.direction as u8);
            out.extend_from_slice(&p.hub_threshold.to_le_bytes());
            out.push(p.max_hops);
            out.extend_from_slice(&p.default_cost_cap.to_le_bytes());
            out.push(u8::from(p.exempt_endpoints));
            out.extend_from_slice(&(p.mass_limits.len() as u32).to_le_bytes());
            for (&et, &lim) in &p.mass_limits {
                out.push(et);
                out.extend_from_slice(&lim.to_le_bytes());
            }
        }
        out
    }

    /// Decode a schema from bytes produced by [`Schema::to_bytes`].
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the binary schema blob is truncated, unsupported, or fails validation.
    pub fn from_bytes(mut bytes: &[u8]) -> io::Result<Self> {
        let ver = read_u32(&mut bytes)?;
        if ver != 1 {
            return Err(io::Error::new(ErrorKind::InvalidData, format!("unsupported embedded schema version {ver}")));
        }
        let degree_penalty_alpha = read_f64(&mut bytes)?;
        let tie_break_eps = read_f64(&mut bytes)?;

        let label_count = read_u32(&mut bytes)? as usize;
        if label_count > MAX_LABELS {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("schema blob label_count {label_count} exceeds limit {MAX_LABELS}"),
            ));
        }
        let mut labels = Vec::with_capacity(label_count);
        for _ in 0..label_count {
            let id = read_u8(&mut bytes)?;
            let penalized = read_u8(&mut bytes)? != 0;
            let name = read_str(&mut bytes)?;
            labels.push(LabelSpec { id, name, penalized });
        }

        let et_count = read_u32(&mut bytes)? as usize;
        if et_count > MAX_EDGE_TYPES {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("schema blob edge_type count {et_count} exceeds limit {MAX_EDGE_TYPES}"),
            ));
        }
        let mut edge_types = Vec::with_capacity(et_count);
        for _ in 0..et_count {
            let id = read_u8(&mut bytes)?;
            let flags = read_u8(&mut bytes)?;
            let directed = (flags & 1) != 0;
            let endpoint_penalty = EndpointPenalty::from_u8(flags >> 1).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidData, format!("invalid endpoint_penalty flags byte {flags:#x}"))
            })?;
            let base_weight = read_f64(&mut bytes)?;
            let has_rev = read_u8(&mut bytes)? != 0;
            let reverse_weight = if has_rev { Some(read_f64(&mut bytes)?) } else { None };
            let name = read_str(&mut bytes)?;
            edge_types.push(EdgeTypeSpec { id, name, base_weight, directed, reverse_weight, endpoint_penalty });
        }

        let prof_count = read_u32(&mut bytes)? as usize;
        if prof_count > 1024 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("schema blob profile count {prof_count} exceeds limit 1024"),
            ));
        }
        let mut profiles = Vec::with_capacity(prof_count);
        for _ in 0..prof_count {
            let name = read_str(&mut bytes)?;
            let allowed_types = read_u64(&mut bytes)?;
            let dir_byte = read_u8(&mut bytes)?;
            let direction = Direction::from_u8(dir_byte)
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, format!("invalid direction byte {dir_byte}")))?;
            let hub_threshold = read_u32(&mut bytes)?;
            let max_hops = read_u8(&mut bytes)?;
            let default_cost_cap = read_f64(&mut bytes)?;
            let exempt_endpoints = read_u8(&mut bytes)? != 0;
            let ml_count = read_u32(&mut bytes)? as usize;
            if ml_count > MAX_EDGE_TYPES {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("schema blob mass_limits count {ml_count} exceeds limit {MAX_EDGE_TYPES}"),
                ));
            }
            let mut mass_limits = BTreeMap::new();
            for _ in 0..ml_count {
                let et = read_u8(&mut bytes)?;
                let lim = read_u32(&mut bytes)?;
                mass_limits.insert(et, lim);
            }
            profiles.push(Profile {
                name,
                allowed_types,
                direction,
                hub_threshold,
                max_hops,
                default_cost_cap,
                exempt_endpoints,
                mass_limits,
            });
        }

        if !bytes.is_empty() {
            return Err(io::Error::new(ErrorKind::InvalidData, "trailing bytes in embedded schema blob"));
        }

        let schema = Self { degree_penalty_alpha, tie_break_eps, labels, edge_types, profiles };
        schema.validate()?;
        Ok(schema)
    }
}

fn format_toml_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04X}", c as u32);
            }
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

#[expect(clippy::cast_possible_truncation, reason = "schema identifier strings fit in u32 wire length prefix")]
fn write_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn read_exact<'a>(buf: &mut &'a [u8], n: usize) -> io::Result<&'a [u8]> {
    if buf.len() < n {
        return Err(io::Error::new(ErrorKind::UnexpectedEof, "truncated schema blob"));
    }
    let (head, tail) = buf.split_at(n);
    *buf = tail;
    Ok(head)
}

fn read_u8(buf: &mut &[u8]) -> io::Result<u8> {
    Ok(read_exact(buf, 1)?[0])
}

fn read_u32(buf: &mut &[u8]) -> io::Result<u32> {
    let (&chunk, rest) = buf
        .split_first_chunk::<4>()
        .ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "truncated schema blob"))?;
    *buf = rest;
    Ok(u32::from_le_bytes(chunk))
}

fn read_u64(buf: &mut &[u8]) -> io::Result<u64> {
    let (&chunk, rest) = buf
        .split_first_chunk::<8>()
        .ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "truncated schema blob"))?;
    *buf = rest;
    Ok(u64::from_le_bytes(chunk))
}

fn read_f64(buf: &mut &[u8]) -> io::Result<f64> {
    let (&chunk, rest) = buf
        .split_first_chunk::<8>()
        .ok_or_else(|| io::Error::new(ErrorKind::UnexpectedEof, "truncated schema blob"))?;
    *buf = rest;
    Ok(f64::from_le_bytes(chunk))
}

fn read_str(buf: &mut &[u8]) -> io::Result<String> {
    let len = read_u32(buf)? as usize;
    let raw = read_exact(buf, len)?;
    String::from_utf8(raw.to_vec())
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("invalid UTF-8 in schema: {e}")))
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_double = false;
    let mut in_single = false;
    let mut escaped = false;
    for (i, ch) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_double => escaped = true,
            '"' if !in_single => in_double = !in_double,
            '\'' if !in_double => in_single = !in_single,
            '#' if !in_double && !in_single => return &line[..i],
            _ => {}
        }
    }
    line
}

/// Join multiline `[ ... ]` and `{ ... }` TOML values into logical lines with starting line numbers.
fn coalesce_toml_lines(input: &str) -> io::Result<Vec<(usize, String)>> {
    let input = input.strip_prefix('\u{feff}').unwrap_or(input);
    let mut out = Vec::new();
    let mut current = String::new();
    let mut start_line = 0usize;
    let mut bracket_depth: i32 = 0;
    let mut brace_depth: i32 = 0;

    for (idx, raw) in input.lines().enumerate() {
        let line_no = idx + 1;
        let stripped = strip_toml_comment(raw).trim();
        if stripped.is_empty() {
            continue;
        }
        if current.is_empty() {
            start_line = line_no;
            current.push_str(stripped);
        } else {
            current.push(' ');
            current.push_str(stripped);
        }
        // Only track open delimiters for value assignments (skip section headers like `[model]`).
        let is_header = current.starts_with('[') && !current.contains('=');
        if !is_header {
            let mut in_double = false;
            let mut in_single = false;
            let mut escaped = false;
            for ch in stripped.chars() {
                if escaped {
                    escaped = false;
                    continue;
                }
                match ch {
                    '\\' if in_double => escaped = true,
                    '"' if !in_single => in_double = !in_double,
                    '\'' if !in_double => in_single = !in_single,
                    '[' if !in_double && !in_single => bracket_depth += 1,
                    ']' if !in_double && !in_single => bracket_depth -= 1,
                    '{' if !in_double && !in_single => brace_depth += 1,
                    '}' if !in_double && !in_single => brace_depth -= 1,
                    _ => {}
                }
            }
        }
        if bracket_depth < 0 || brace_depth < 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("schema line {line_no}: unmatched closing delimiter"),
            ));
        }
        if bracket_depth == 0 && brace_depth == 0 {
            out.push((start_line, std::mem::take(&mut current)));
        }
    }
    if !current.is_empty() {
        return Err(io::Error::new(ErrorKind::InvalidData, format!("schema line {start_line}: unclosed '[' or '{{'")));
    }
    Ok(out)
}

/// Split comma-separated items while respecting single- and double-quoted strings.
fn split_toml_items(inner: &str) -> Vec<&str> {
    let mut items = Vec::new();
    let mut in_double = false;
    let mut in_single = false;
    let mut escaped = false;
    let mut start = 0usize;
    for (i, ch) in inner.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_double => escaped = true,
            '"' if !in_single => in_double = !in_double,
            '\'' if !in_double => in_single = !in_single,
            ',' if !in_double && !in_single => {
                items.push(&inner[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start <= inner.len() {
        items.push(&inner[start..]);
    }
    items
}

fn parse_toml_string(val: &str, line_no: usize) -> io::Result<String> {
    let val = val.trim();
    if val.len() >= 2 && val.starts_with('"') && val.ends_with('"') {
        let inner = &val[1..val.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some(other) => {
                        out.push('\\');
                        out.push(other);
                    }
                    None => {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("schema line {line_no}: trailing backslash"),
                        ));
                    }
                }
            } else {
                out.push(c);
            }
        }
        Ok(out)
    } else if val.len() >= 2 && val.starts_with('\'') && val.ends_with('\'') {
        Ok(val[1..val.len() - 1].to_string())
    } else {
        Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("schema line {line_no}: expected quoted string, got '{val}'"),
        ))
    }
}

fn parse_bool(val: &str, line_no: usize) -> io::Result<bool> {
    match val.trim() {
        "true" => Ok(true),
        "false" => Ok(false),
        other => {
            Err(io::Error::new(ErrorKind::InvalidData, format!("schema line {line_no}: expected bool, got '{other}'")))
        }
    }
}

fn parse_f64(val: &str, line_no: usize) -> io::Result<f64> {
    val.trim().replace('_', "").parse::<f64>().map_err(|e| {
        io::Error::new(ErrorKind::InvalidData, format!("schema line {line_no}: invalid float '{val}': {e}"))
    })
}

fn parse_u32(val: &str, line_no: usize) -> io::Result<u32> {
    val.trim().replace('_', "").parse::<u32>().map_err(|e| {
        io::Error::new(ErrorKind::InvalidData, format!("schema line {line_no}: invalid integer '{val}': {e}"))
    })
}

fn parse_u8(val: &str, line_no: usize) -> io::Result<u8> {
    val.trim()
        .replace('_', "")
        .parse::<u8>()
        .map_err(|e| io::Error::new(ErrorKind::InvalidData, format!("schema line {line_no}: invalid u8 '{val}': {e}")))
}

fn parse_string_list(val: &str, line_no: usize) -> io::Result<Vec<String>> {
    let val = val.trim();
    if val.starts_with('"') || val.starts_with('\'') {
        return Ok(vec![parse_toml_string(val, line_no)?]);
    }
    if !(val.starts_with('[') && val.ends_with(']')) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("schema line {line_no}: expected string array, got '{val}'"),
        ));
    }
    let inner = val[1..val.len() - 1].trim();
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for item in split_toml_items(inner) {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        out.push(parse_toml_string(item, line_no)?);
    }
    Ok(out)
}

fn parse_inline_u32_map(val: &str, line_no: usize) -> io::Result<Vec<(String, u32)>> {
    let val = val.trim();
    if !(val.starts_with('{') && val.ends_with('}')) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("schema line {line_no}: expected inline table {{ KEY = LIMIT }}, got '{val}'"),
        ));
    }
    let inner = val[1..val.len() - 1].trim();
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in split_toml_items(inner) {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((k, v)) = entry.split_once('=') else {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("schema line {line_no}: expected KEY = VALUE in mass_limits"),
            ));
        };
        let k = k.trim();
        let key =
            if k.starts_with('"') || k.starts_with('\'') { parse_toml_string(k, line_no)? } else { k.to_string() };
        let lim = parse_u32(v, line_no)?;
        out.push((key, lim));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_toml_and_binary_roundtrip() {
        let toml = r#"
[model]
degree_penalty_alpha = 0.5
tie_break_eps = 1e-6

[[labels]]
name = "Person"
penalized = false

[[labels]]
name = "Company"
penalized = true

[[labels]]
name = "Phone"
penalized = false

[[edge_types]]
name = "KNOWS"
weight = 1.0
directed = false

[[edge_types]]
name = "WORKS_AT"
weight = 3.5
directed = true

[[edge_types]]
name = "HAS_PHONE"
weight = 5.0
directed = true

[[edge_types]]
name = "TRANSFERS_TO"
weight = 2.0
reverse_weight = 6.0
directed = true

[[profiles]]
name = "default"
allowed_types = "*"
direction = "undirected"
hub_threshold = 50_000
max_hops = 7
default_cost_cap = 18.0
exempt_endpoints = true
mass_limits = { HAS_PHONE = 4, WORKS_AT = 5000 }

[[profiles]]
name = "cashflow"
allowed_types = ["TRANSFERS_TO"]
direction = "outgoing"
hub_threshold = 10_000
max_hops = 5
default_cost_cap = 20.0
exempt_endpoints = true
"#;
        let schema = Schema::from_toml_str(toml).expect("valid schema");
        assert_eq!(schema.labels.len(), 3);
        assert_eq!(schema.edge_types.len(), 4);
        assert_eq!(schema.profiles.len(), 2);
        assert!(!schema.is_symmetric());
        assert!((schema.base_weight(3, true) - 2.0).abs() < 1e-12);
        assert!((schema.base_weight(3, false) - 6.0).abs() < 1e-12);
        assert_eq!(schema.profiles[0].mass_limit(2), Some(4));
        assert_eq!(schema.profiles[1].direction, Direction::Outgoing);

        let bytes = schema.to_bytes();
        let decoded = Schema::from_bytes(&bytes).expect("decode schema");
        assert_eq!(schema, decoded);

        // `to_toml` roundtrip matches original schema.
        let toml_out = schema.to_toml();
        let reparsed = Schema::from_toml_str(&toml_out).expect("reparse to_toml output");
        assert_eq!(schema, reparsed);
    }

    #[test]
    fn endpoint_penalty_toml_binary_roundtrip_and_v1_compat() {
        assert_eq!(EndpointPenalty::from_u8(0), Some(EndpointPenalty::LabelDefault));
        assert_eq!(EndpointPenalty::from_u8(1), Some(EndpointPenalty::Target));
        assert_eq!(EndpointPenalty::from_u8(2), Some(EndpointPenalty::Both));
        assert_eq!(EndpointPenalty::from_u8(3), None);
        assert_eq!(EndpointPenalty::from_str_name("label_default"), Some(EndpointPenalty::LabelDefault));
        assert_eq!(EndpointPenalty::from_str_name("default"), Some(EndpointPenalty::LabelDefault));
        assert_eq!(EndpointPenalty::from_str_name("target"), Some(EndpointPenalty::Target));
        assert_eq!(EndpointPenalty::from_str_name("BOTH"), Some(EndpointPenalty::Both));
        assert_eq!(EndpointPenalty::from_str_name("invalid"), None);
        assert_eq!(EndpointPenalty::LabelDefault.as_str(), "label_default");
        assert_eq!(EndpointPenalty::Target.as_str(), "target");
        assert_eq!(EndpointPenalty::Both.as_str(), "both");

        let toml = r#"
[model]
degree_penalty_alpha = 0.5
tie_break_eps = 1e-6

[[labels]]
name = "Person"
penalized = false

[[labels]]
name = "Company"
penalized = true

[[edge_types]]
name = "KNOWS"
weight = 1.0
directed = false
endpoint_penalty = "default"

[[edge_types]]
name = "HAS_PHONE"
weight = 2.0
directed = true
endpoint_penalty = "target"

[[edge_types]]
name = "SHARES_ADDR"
weight = 1.5
directed = false
endpoint_penalty = "both"

[[edge_types]]
name = "WORKS_AT"
weight = 3.0
directed = true
"#;
        let schema = Schema::from_toml_str(toml).expect("parse endpoint_penalty schema");
        assert_eq!(schema.edge_types[0].endpoint_penalty, EndpointPenalty::LabelDefault);
        assert_eq!(schema.edge_types[1].endpoint_penalty, EndpointPenalty::Target);
        assert_eq!(schema.edge_types[2].endpoint_penalty, EndpointPenalty::Both);
        assert_eq!(schema.edge_types[3].endpoint_penalty, EndpointPenalty::LabelDefault);

        // Binary roundtrip preserves directed + endpoint_penalty packed in the flags byte.
        let bytes = schema.to_bytes();
        let decoded = Schema::from_bytes(&bytes).expect("binary decode");
        assert_eq!(schema, decoded);

        // TOML roundtrip preserves all three EndpointPenalty variants.
        let rendered = schema.to_toml();
        assert!(rendered.contains("endpoint_penalty = \"target\""));
        assert!(rendered.contains("endpoint_penalty = \"both\""));
        let reparsed = Schema::from_toml_str(&rendered).expect("reparse to_toml");
        assert_eq!(schema, reparsed);

        // Backward compatibility with v1 binary format: LabelDefault packs as 0 (undirected) or 1 (directed).
        let mut v1_schema = Schema::new(0.25);
        let l = v1_schema.add_label("Node", false).unwrap();
        assert_eq!(l, 1);
        let e0 = v1_schema.add_edge_type("U", 1.0, false).unwrap();
        let e1 = v1_schema.add_edge_type("D", 2.0, true).unwrap();
        let v1_bytes = v1_schema.to_bytes();

        // Manually construct exact v1 byte layout and assert bit-for-bit identity.
        let mut expected_v1 = Vec::new();
        expected_v1.extend_from_slice(&1u32.to_le_bytes());
        expected_v1.extend_from_slice(&0.25f64.to_le_bytes());
        expected_v1.extend_from_slice(&1e-6f64.to_le_bytes());
        expected_v1.extend_from_slice(&1u32.to_le_bytes());
        expected_v1.push(1u8);
        expected_v1.push(0u8);
        write_str(&mut expected_v1, "Node");
        expected_v1.extend_from_slice(&2u32.to_le_bytes());
        // edge type 0 (undirected)
        expected_v1.push(e0);
        expected_v1.push(0u8); // v1 directed=false
        expected_v1.extend_from_slice(&1.0f64.to_le_bytes());
        expected_v1.push(0u8); // no reverse_weight
        write_str(&mut expected_v1, "U");
        // edge type 1 (directed)
        expected_v1.push(e1);
        expected_v1.push(1u8); // v1 directed=true
        expected_v1.extend_from_slice(&2.0f64.to_le_bytes());
        expected_v1.push(0u8); // no reverse_weight
        write_str(&mut expected_v1, "D");
        expected_v1.extend_from_slice(&0u32.to_le_bytes()); // 0 profiles

        assert_eq!(v1_bytes, expected_v1, "LabelDefault binary output must be bit-for-bit identical to v1");
        let decoded_v1 = Schema::from_bytes(&expected_v1).expect("decode v1 bytes");
        assert_eq!(decoded_v1, v1_schema);

        // Mutating upper bits of flags byte to an invalid variant (3 << 1 = 6) must fail.
        let mut corrupt = v1_bytes;
        let e0_flags_offset = 4 + 8 + 8 + 4 + 1 + 1 + (4 + 4) + 4 + 1;
        assert_eq!(corrupt[e0_flags_offset], 0);
        corrupt[e0_flags_offset] = 3 << 1;
        assert!(Schema::from_bytes(&corrupt).is_err());

        // set_edge_type_endpoint_penalty works for valid ids and rejects unknown ids.
        v1_schema.set_edge_type_endpoint_penalty(e0, EndpointPenalty::Both).unwrap();
        v1_schema.set_edge_type_endpoint_penalty(e1, EndpointPenalty::Target).unwrap();
        assert_eq!(v1_schema.edge_types[0].endpoint_penalty, EndpointPenalty::Both);
        assert_eq!(v1_schema.edge_types[1].endpoint_penalty, EndpointPenalty::Target);
        assert!(v1_schema.set_edge_type_endpoint_penalty(99, EndpointPenalty::Target).is_err());
    }

    #[test]
    fn supports_64_edge_types() {
        let mut s = Schema::new(0.5);
        for i in 0..64 {
            let id = s.add_edge_type(format!("E{i}"), 1.0, false).unwrap();
            assert_eq!(id as usize, i);
        }
        assert_eq!(s.all_edge_types_mask(), u64::MAX);
        assert!(s.add_edge_type("E64", 1.0, false).is_err());
    }
}
