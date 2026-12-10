use crate::{Connection, Error, Params, QueryResult, Result};

/// A node label and an optional Cypher predicate using the variable n.
#[derive(Clone, Copy, Debug)]
pub struct NodeProjection<'a> {
    pub label: &'a str,
    /// An empty string selects all nodes with the label.
    pub predicate: &'a str,
}

/// A directed relationship triplet and an optional predicate using r.
#[derive(Clone, Copy, Debug)]
pub struct RelationshipProjection<'a> {
    pub source: &'a str,
    pub label: &'a str,
    pub target: &'a str,
    /// An empty string selects all relationships with the triplet and visible endpoints.
    pub predicate: &'a str,
}

impl Connection<'_> {
    /// Creates a database-persisted namespace for the specified node and
    /// relationship predicates.
    pub fn project_graph(
        &mut self,
        name: &str,
        nodes: &[NodeProjection<'_>],
        relationships: &[RelationshipProjection<'_>],
    ) -> Result<()> {
        self.project_graph_with(name, nodes, relationships, &Params::new())
    }

    /// Creates a namespace with parameterized predicates. Supply their
    /// parameters again when querying or exporting the namespace.
    pub fn project_graph_with(
        &mut self,
        name: &str,
        nodes: &[NodeProjection<'_>],
        relationships: &[RelationshipProjection<'_>],
        params: &Params,
    ) -> Result<()> {
        validate_namespace(name)?;
        let nodes = cypher_map(nodes.iter().map(|node| Ok((node.label, node.predicate))))?;
        let edges = cypher_map(relationships.iter().map(|edge| {
            for part in [edge.source, edge.label, edge.target] {
                if part.is_empty() || part.contains(',') || part.trim() != part {
                    return Err(Error::InvalidInput(
                        "relationship triplet labels must be nonempty and contain no comma or surrounding whitespace",
                    ));
                }
            }
            Ok((
                format!("[{},{},{}]", edge.source, edge.label, edge.target),
                edge.predicate,
            ))
        }))?;
        let name = cypher_string(name)?;
        self.execute_with(
            &format!("CALL project_graph({name}, {nodes}, {edges})"),
            params,
        )
    }

    pub fn projected_graph_names(&mut self) -> Result<Vec<String>> {
        let result = self.query("CALL show_projected_graphs() RETURN name")?;
        result.rows()?.map(|row| row.get(0)).collect()
    }

    /// Returns the namespace's label and predicate columns.
    pub fn projected_graph_info(&mut self, name: &str) -> Result<QueryResult> {
        let name = cypher_string(name)?;
        self.query(&format!(
            "CALL projected_graph_info({name}) RETURN label, predicate"
        ))
    }

    /// Removes the namespace definition. The underlying graph data is retained.
    pub fn drop_projected_graph(&mut self, name: &str) -> Result<()> {
        let name = cypher_string(name)?;
        self.execute(&format!("CALL drop_projected_graph({name})"))
    }
}

pub(crate) fn validate_namespace(name: &str) -> Result<()> {
    if name.is_empty() || name.contains(['`', '\0']) {
        return Err(Error::InvalidInput(
            "namespace name must be nonempty and contain no backtick or NUL",
        ));
    }
    Ok(())
}

fn cypher_map<'a, K: AsRef<str>>(
    pairs: impl Iterator<Item = Result<(K, &'a str)>>,
) -> Result<String> {
    let fields = pairs
        .map(|pair| {
            let (key, predicate) = pair?;
            Ok(format!(
                "{}: {}",
                cypher_string(key.as_ref())?,
                cypher_string(predicate)?
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    if fields.is_empty() {
        // An untyped empty list cannot be bound as a procedure argument.
        Ok("CAST([], 'STRING[]')".to_owned())
    } else {
        Ok(format!("{{{}}}", fields.join(", ")))
    }
}

fn cypher_string(value: &str) -> Result<String> {
    if value.contains('\0') {
        return Err(Error::InvalidInput("projection text must contain no NUL"));
    }
    let mut quoted = String::from("'");
    for c in value.chars() {
        if matches!(c, '\'' | '\\') {
            quoted.push('\\');
        }
        quoted.push(c);
    }
    quoted.push('\'');
    Ok(quoted)
}
