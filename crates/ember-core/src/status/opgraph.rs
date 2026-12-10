//! Port of `org.apache.spark.ui.scope.RDDOperationGraph`: the per-stage RDD DAG
//! shown in the job and stage pages ("DAG Visualization").

use std::collections::{HashMap, HashSet};

use crate::events::StageInfo;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct OpNode {
    pub id: i32,
    pub name: String,
    pub cached: bool,
    pub barrier: bool,
    pub callsite: String,
    pub deterministic_level: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct OpCluster {
    pub id: String,
    pub name: String,
    pub nodes: Vec<OpNode>,
    pub clusters: Vec<usize>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RddOperationGraph {
    pub edges: Vec<(i32, i32)>,
    pub outgoing: Vec<(i32, i32)>,
    pub incoming: Vec<(i32, i32)>,
    /// arena; index 0 is the root cluster
    pub clusters: Vec<OpCluster>,
}

#[derive(serde::Deserialize)]
struct Scope {
    id: String,
    name: String,
    parent: Option<Box<Scope>>,
}

fn all_scopes(s: Scope) -> Vec<(String, String)> {
    let mut chain = vec![];
    let mut cur = Some(Box::new(s));
    while let Some(c) = cur {
        chain.push((c.id.clone(), c.name.clone()));
        cur = c.parent;
    }
    chain.reverse();
    chain
}

pub fn make_operation_graph(stage: &StageInfo, retained_nodes: usize) -> RddOperationGraph {
    let mut edges = vec![];
    let mut nodes: HashMap<i32, OpNode> = HashMap::new();
    let mut clusters: Vec<OpCluster> = vec![];
    let mut cluster_index: HashMap<String, usize> = HashMap::new();
    let stage_name = if stage.attempt_id == 0 {
        format!("Stage {}", stage.stage_id)
    } else {
        format!("Stage {} (attempt {})", stage.stage_id, stage.attempt_id)
    };
    clusters.push(OpCluster { id: format!("stage_{}", stage.stage_id), name: stage_name, nodes: vec![], clusters: vec![] });

    let mut root_count = 0usize;
    let mut add_ids: HashSet<i32> = HashSet::new();
    let mut drop_ids: HashSet<i32> = HashSet::new();
    let mut rdds: Vec<_> = stage.rdd_infos.iter().collect();
    rdds.sort_by_key(|r| r.id);
    for rdd in rdds {
        let is_allowed = if rdd.parent_ids.is_empty() {
            root_count += 1;
            root_count <= retained_nodes
        } else {
            rdd.parent_ids.iter().any(|id| add_ids.contains(id) || !drop_ids.contains(id))
        };
        if is_allowed {
            add_ids.insert(rdd.id);
            for p in &rdd.parent_ids {
                if !drop_ids.contains(p) {
                    edges.push((*p, rdd.id));
                }
            }
        } else {
            drop_ids.insert(rdd.id);
        }
        let lvl = &rdd.storage_level;
        let node = nodes
            .entry(rdd.id)
            .or_insert_with(|| OpNode {
                id: rdd.id,
                name: rdd.name.clone(),
                cached: lvl.use_disk || lvl.use_memory || lvl.use_off_heap || lvl.deserialized || lvl.replication != 1,
                barrier: rdd.barrier,
                callsite: rdd.callsite.clone(),
                deterministic_level: rdd.deterministic_level.clone(),
            })
            .clone();
        match rdd.scope.as_ref().and_then(|s| serde_json::from_str::<Scope>(s).ok()) {
            None => {
                if is_allowed {
                    clusters[0].nodes.push(node);
                }
            }
            Some(scope) => {
                let chain = all_scopes(scope);
                let idxs: Vec<usize> = chain
                    .into_iter()
                    .map(|(id, name)| {
                        *cluster_index.entry(id.clone()).or_insert_with(|| {
                            clusters.push(OpCluster { id, name: name.replace('\n', "\\n"), nodes: vec![], clusters: vec![] });
                            clusters.len() - 1
                        })
                    })
                    .collect();
                for w in idxs.windows(2) {
                    clusters[w[0]].clusters.push(w[1]);
                }
                if let Some(first) = idxs.first() {
                    if !clusters[0].clusters.contains(first) {
                        clusters[0].clusters.push(*first);
                    }
                }
                if is_allowed {
                    if let Some(last) = idxs.last() {
                        clusters[*last].nodes.push(node);
                    }
                }
            }
        }
    }
    let mut internal = vec![];
    let mut outgoing = vec![];
    let mut incoming = vec![];
    for e in edges {
        match (nodes.contains_key(&e.0), nodes.contains_key(&e.1)) {
            (true, true) => internal.push(e),
            (true, false) => outgoing.push(e),
            (false, true) => incoming.push(e),
            _ => {}
        }
    }
    RddOperationGraph { edges: internal, outgoing, incoming, clusters }
}

/// commons-text `StringEscapeUtils.escapeJava`
pub fn escape_java(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\u{8}' => o.push_str("\\b"),
            '\n' => o.push_str("\\n"),
            '\t' => o.push_str("\\t"),
            '\u{c}' => o.push_str("\\f"),
            '\r' => o.push_str("\\r"),
            c if (c as u32) < 32 || (c as u32) > 0x7f => {
                let mut buf = [0u16; 2];
                for u in c.encode_utf16(&mut buf) {
                    o.push_str(&format!("\\u{:04X}", u));
                }
            }
            c => o.push(c),
        }
    }
    o
}

/// `scala.xml.Utility.escape`
pub fn xml_escape(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '<' => o.push_str("&lt;"),
            '>' => o.push_str("&gt;"),
            '&' => o.push_str("&amp;"),
            '"' => o.push_str("&quot;"),
            '\n' | '\r' | '\t' => o.push(c),
            c if (c as u32) < 0x20 => {}
            c => o.push(c),
        }
    }
    o
}

impl RddOperationGraph {
    pub fn root_name(&self) -> &str {
        &self.clusters[0].name
    }

    pub fn make_dot_file(&self) -> String {
        let mut dot = String::from("digraph G {\n");
        let graph_id = format!("graph_{}", self.clusters[0].id.replace("stage_", ""));
        dot.push_str(&format!("  id=\"{graph_id}\";\n"));
        self.subgraph(&mut dot, 0, "  ", "graph_");
        for (f, t) in &self.edges {
            dot.push_str(&format!("  {f}->{t};\n"));
        }
        dot.push('}');
        dot
    }

    fn dot_node(n: &OpNode) -> String {
        let cached = if n.cached { " [Cached]" } else { "" };
        let barrier = if n.barrier { " [Barrier]" } else { "" };
        let det = match n.deterministic_level.as_str() {
            "INDETERMINATE" => " [Indeterminate]",
            "UNORDERED" => " [Unordered]",
            _ => "",
        };
        let label = escape_java(&format!("{} [{}]{cached}{barrier}{det}<br>{}", n.name, n.id, xml_escape(&n.callsite)));
        format!("{} [id=\"node_{}\" labelType=\"html\" label=\"{label}}}\"]", n.id, n.id)
    }

    fn subgraph(&self, out: &mut String, idx: usize, indent: &str, prefix: &str) {
        let c = &self.clusters[idx];
        let cid = format!("{prefix}{}", c.id);
        out.push_str(&format!("{indent}subgraph {cid} {{\n"));
        out.push_str(&format!("{indent}  id=\"{cid}\";\n"));
        out.push_str(&format!("{indent}  isCluster=\"true\";\n"));
        out.push_str(&format!("{indent}  label=\"{}\";\n", escape_java(&c.name)));
        for n in &c.nodes {
            out.push_str(&format!("{indent}  {};\n", Self::dot_node(n)));
        }
        for ch in &c.clusters {
            self.subgraph(out, *ch, &format!("{indent}  "), "cluster_");
        }
        out.push_str(&format!("{indent}}}\n"));
    }

    pub fn cached_node_ids(&self) -> Vec<i32> {
        let mut v = vec![];
        self.collect(0, &mut |n: &OpNode| if n.cached { v.push(n.id) });
        v
    }

    pub fn indeterminate_node_ids(&self) -> Vec<i32> {
        let mut v = vec![];
        self.collect(0, &mut |n: &OpNode| if n.deterministic_level == "INDETERMINATE" { v.push(n.id) });
        v
    }

    fn collect(&self, idx: usize, f: &mut dyn FnMut(&OpNode)) {
        for n in &self.clusters[idx].nodes {
            f(n);
        }
        for c in &self.clusters[idx].clusters {
            self.collect(*c, f);
        }
    }
}
