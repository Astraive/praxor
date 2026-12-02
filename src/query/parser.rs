use crate::errors::{PraxisError, Result};
use crate::query::{Token, tokenize};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum QueryLanguage {
    Sql,
    Pql,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogicalPlan {
    pub language: QueryLanguage,
    pub operation: QueryOperation,
    pub collection: String,
    pub filter: Option<Predicate>,
    pub filter_expression: Option<BooleanExpression>,
    pub joins: Vec<JoinClause>,
    pub full_text: Option<FullTextClause>,
    pub vector: Option<VectorClause>,
    pub traversal: Option<TraversalClause>,
    pub rank_by: Option<String>,
    pub order_by: Option<OrderClause>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub distinct: bool,
    pub group_by: Option<Vec<String>>,
    pub having: Option<BooleanExpression>,
    pub as_of: Option<AsOfClause>,
    pub mutation: Option<MutationPlan>,
    pub ddl: Option<DdlPlan>,
    pub explain_analyze: bool,
    /// Common Table Expressions (WITH clause)
    pub ctes: Vec<CteDefinition>,
    /// Window functions in SELECT
    pub window_functions: Vec<WindowFunction>,
    /// Query parameters ($1, $2, :name, @name)
    pub params: QueryParams,
}

/// A Common Table Expression (CTE) definition.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CteDefinition {
    pub name: String,
    pub query: Box<LogicalPlan>,
    pub recursive: bool,
}

/// A window function in a SELECT clause.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WindowFunction {
    /// Function name: ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD, FIRST_VALUE, LAST_VALUE, SUM, COUNT, etc.
    pub function: String,
    /// Arguments to the function (e.g., column name for LAG/LEAD)
    pub args: Vec<String>,
    /// PARTITION BY columns
    pub partition_by: Vec<String>,
    /// ORDER BY columns (with direction)
    pub order_by: Vec<OrderClause>,
    /// Alias for the result column
    pub alias: String,
}

/// Query parameters for parameterized queries.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueryParams {
    /// Positional parameters ($1, $2, etc.)
    pub positional: Vec<String>,
    /// Named parameters (:name, @name)
    pub named: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum QueryOperation {
    Select,
    Insert,
    Update,
    Delete,
    Watch,
    Explain,
    CreateCollection,
    AlterCollection,
    DropCollection,
    ShowCollections,
    ListRoles,
    ListBranches,
    CreateBranch,
    DropBranch,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DdlPlan {
    CreateCollection {
        name: String,
        attributes: Vec<AttributeDdl>,
    },
    AlterCollection {
        name: String,
        actions: Vec<AlterAction>,
    },
    DropCollection {
        name: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttributeDdl {
    pub name: String,
    pub type_name: String,
    pub nullable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum AlterAction {
    AddAttribute {
        name: String,
        type_name: String,
        nullable: bool,
    },
    DropAttribute {
        name: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Predicate {
    pub attribute: String,
    pub operator: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum BooleanExpression {
    Predicate(Predicate),
    And(Box<BooleanExpression>, Box<BooleanExpression>),
    Or(Box<BooleanExpression>, Box<BooleanExpression>),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JoinClause {
    pub collection: String,
    pub left_attribute: String,
    pub right_attribute: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FullTextClause {
    pub attribute: String,
    pub query: String,
    pub top: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VectorClause {
    pub target: String,
    pub top: usize,
    pub threshold: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TraversalClause {
    pub target: String,
    pub hops: usize,
    pub edge_label: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OrderClause {
    pub attribute: String,
    pub descending: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum AsOfClause {
    Commit(String),
    Branch(String),
    Timestamp(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MutationPlan {
    Insert {
        key: String,
        attributes: BTreeMap<String, Value>,
    },
    Update {
        key: String,
        attributes: BTreeMap<String, Value>,
    },
    Delete {
        key: String,
    },
}

pub struct QueryParser;

impl QueryParser {
    pub fn parse(input: &str) -> Result<LogicalPlan> {
        Self::parse_with_params(input, &QueryParams::default())
    }

    /// Parse a query with bound parameters.
    pub fn parse_with_params(input: &str, params: &QueryParams) -> Result<LogicalPlan> {
        let trimmed = input.trim();
        let upper = trimmed.to_ascii_uppercase();

        // Handle WITH clause (CTEs)
        if upper.starts_with("WITH") {
            let mut plan = parse_cte(trimmed)?;
            plan.params = params.clone();
            return Ok(plan);
        }

        if upper.starts_with("EXPLAIN") {
            let rest = trimmed["EXPLAIN".len()..].trim();
            let (rest, explain_analyze) = if rest.to_ascii_uppercase().starts_with("ANALYZE") {
                (rest["ANALYZE".len()..].trim(), true)
            } else {
                (rest, false)
            };
            let plan = Self::parse(rest)?;
            Ok(LogicalPlan {
                operation: QueryOperation::Explain,
                explain_analyze,
                ..plan
            })
        } else if upper.starts_with("SELECT") {
            parse_sql(trimmed)
        } else if upper.starts_with("INSERT")
            || upper.starts_with("UPDATE")
            || upper.starts_with("DELETE")
        {
            parse_sql_mutation(trimmed)
        } else if upper.starts_with("CREATE") {
            parse_ddl_create(trimmed)
        } else if upper.starts_with("ALTER") {
            parse_ddl_alter(trimmed)
        } else if upper.starts_with("DROP") {
            parse_ddl_drop(trimmed)
        } else if upper.starts_with("FIND") || upper.starts_with("WATCH") {
            parse_pql(trimmed)
        } else if upper.starts_with("SHOW") {
            parse_show_command(trimmed)
        } else if upper.starts_with("LIST") {
            parse_list_command(trimmed)
        } else {
            Err(PraxisError::Query(
                "expected SQL SELECT, DDL, PQL FIND, SHOW, or LIST statement".into(),
            ))
        }
    }
}

fn parse_sql(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;

    // Support SELECT without FROM (e.g., SELECT 1, SELECT NOW())
    let from_index = tokens.iter().position(|token| token.is_word("FROM"));
    let collection = match from_index {
        Some(idx) => token_text(
            tokens
                .get(idx + 1)
                .ok_or_else(|| PraxisError::Query("SQL query missing collection".into()))?,
        ),
        None => "_scalar".to_string(),
    };
    let filter_expression = tokens
        .iter()
        .position(|token| token.is_word("WHERE"))
        .map(|index| parse_boolean_expression(&tokens[index + 1..]))
        .transpose()?;
    let filter = first_predicate(filter_expression.as_ref()).cloned();

    Ok(LogicalPlan {
        language: QueryLanguage::Sql,
        operation: QueryOperation::Select,
        collection,
        filter,
        filter_expression,
        joins: parse_joins(&tokens)?,
        full_text: parse_full_text(&tokens)?,
        vector: None,
        traversal: None,
        rank_by: None,
        order_by: parse_order_by(&tokens),
        limit: parse_limit(&tokens),
        offset: parse_offset(&tokens),
        distinct: tokens.iter().any(|t| t.is_word("DISTINCT")),
        group_by: parse_group_by(&tokens),
        having: None,
        as_of: None,
        mutation: None,
        ddl: None,
        explain_analyze: false,
        ctes: Vec::new(),
        window_functions: Vec::new(),
        params: QueryParams::default(),
    })
}

fn make_meta_plan(operation: QueryOperation, collection: &str) -> LogicalPlan {
    LogicalPlan {
        language: QueryLanguage::Sql,
        operation,
        collection: collection.to_string(),
        filter: None,
        filter_expression: None,
        joins: Vec::new(),
        full_text: None,
        vector: None,
        traversal: None,
        rank_by: None,
        order_by: None,
        limit: None,
        offset: None,
        distinct: false,
        group_by: None,
        having: None,
        as_of: None,
        mutation: None,
        ddl: None,
        explain_analyze: false,
        ctes: Vec::new(),
        window_functions: Vec::new(),
        params: QueryParams::default(),
    }
}

fn parse_show_command(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;
    let second = tokens.get(1).ok_or_else(|| {
        PraxisError::Query("SHOW requires a target (e.g. SHOW COLLECTIONS)".into())
    })?;
    if second.is_word("COLLECTIONS") {
        Ok(make_meta_plan(QueryOperation::ShowCollections, "_meta"))
    } else {
        Err(PraxisError::Query(format!(
            "unsupported SHOW target: {}",
            token_text(second)
        )))
    }
}

fn parse_list_command(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;
    let second = tokens.get(1).ok_or_else(|| {
        PraxisError::Query("LIST requires a target (e.g. LIST ROLES, LIST BRANCHES)".into())
    })?;
    if second.is_word("ROLES") {
        Ok(make_meta_plan(QueryOperation::ListRoles, "_meta"))
    } else if second.is_word("BRANCHES") {
        Ok(make_meta_plan(QueryOperation::ListBranches, "_meta"))
    } else {
        Err(PraxisError::Query(format!(
            "unsupported LIST target: {}",
            token_text(second)
        )))
    }
}

fn parse_sql_mutation(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;
    let command = tokens
        .first()
        .ok_or_else(|| PraxisError::Query("empty mutation".into()))?;
    if command.is_word("INSERT") {
        let collection = token_text(expect_token(&tokens, 2, "INSERT INTO missing collection")?);
        let third = expect_token(&tokens, 3, "INSERT INTO missing record key or SET")?;
        // If token 3 is SET, no explicit key was given — auto-generate one
        let (key, set_index) = if third.is_word("SET") {
            let ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            (format!("{ts:x}"), 3)
        } else {
            (token_text(third), find_token(&tokens, "SET")?)
        };
        let attributes = parse_assignments(&tokens[set_index + 1..])?;
        mutation_plan(
            QueryOperation::Insert,
            collection,
            MutationPlan::Insert { key, attributes },
        )
    } else if command.is_word("UPDATE") {
        let collection = token_text(expect_token(&tokens, 1, "UPDATE missing collection")?);
        let key = token_text(expect_token(&tokens, 2, "UPDATE missing record key")?);
        let set_index = find_token(&tokens, "SET")?;
        let attributes = parse_assignments(&tokens[set_index + 1..])?;
        mutation_plan(
            QueryOperation::Update,
            collection,
            MutationPlan::Update { key, attributes },
        )
    } else if command.is_word("DELETE") {
        let from_index = find_token(&tokens, "FROM")?;
        let collection = token_text(expect_token(
            &tokens,
            from_index + 1,
            "DELETE missing collection",
        )?);
        let key = if let Some(where_index) = tokens.iter().position(|token| token.is_word("WHERE"))
        {
            token_text(expect_token(
                &tokens,
                where_index + 3,
                "DELETE WHERE id = missing key",
            )?)
        } else {
            token_text(expect_token(
                &tokens,
                from_index + 2,
                "DELETE missing record key",
            )?)
        };
        mutation_plan(
            QueryOperation::Delete,
            collection,
            MutationPlan::Delete { key },
        )
    } else {
        Err(PraxisError::Query("unsupported SQL mutation".into()))
    }
}

fn parse_pql(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;
    if tokens
        .first()
        .map(|token| {
            token.is_word("SELECT")
                || token.is_word("INSERT")
                || token.is_word("UPDATE")
                || token.is_word("DELETE")
        })
        .unwrap_or(false)
    {
        return if tokens
            .first()
            .map(|token| token.is_word("SELECT"))
            .unwrap_or(false)
        {
            parse_sql(input)
        } else {
            parse_sql_mutation(input)
        };
    }
    let operation = if tokens
        .first()
        .map(|token| token.is_word("WATCH"))
        .unwrap_or(false)
    {
        QueryOperation::Watch
    } else {
        QueryOperation::Select
    };
    let collection = tokens
        .get(1)
        .map(token_text)
        .ok_or_else(|| PraxisError::Query("PQL FIND missing collection".into()))?;

    let vector = tokens
        .iter()
        .position(|token| token.is_word("SIMILAR"))
        .map(|index| VectorClause {
            target: tokens.get(index + 2).map(token_text).unwrap_or_default(),
            top: tokens
                .iter()
                .position(|token| token.is_word("TOP"))
                .and_then(|top_index| tokens.get(top_index + 1))
                .and_then(|value| token_text(value).parse().ok())
                .unwrap_or(10),
            threshold: tokens
                .iter()
                .position(|token| token.is_word("THRESHOLD"))
                .and_then(|threshold_index| tokens.get(threshold_index + 1))
                .map(token_text),
        });

    let traversal = tokens
        .iter()
        .position(|token| token.is_word("TRAVERSE"))
        .map(|index| TraversalClause {
            target: tokens.get(index + 1).map(token_text).unwrap_or_default(),
            hops: tokens
                .iter()
                .position(|token| token.is_word("HOPS"))
                .and_then(|hop_index| tokens.get(hop_index.saturating_sub(1)))
                .and_then(|value| token_text(value).parse().ok())
                .unwrap_or(1),
            edge_label: tokens
                .iter()
                .position(|token| token.is_word("VIA"))
                .and_then(|via_index| tokens.get(via_index + 1))
                .map(token_text),
        });

    let filter_expression = tokens
        .iter()
        .position(|token| token.is_word("WHERE"))
        .map(|index| parse_boolean_expression(&tokens[index + 1..]))
        .transpose()?;
    let filter = first_predicate(filter_expression.as_ref()).cloned();

    let rank_by = tokens
        .iter()
        .position(|token| token.is_word("RANK"))
        .and_then(|index| {
            let by_index = index + 2;
            tokens
                .get(by_index..)
                .map(|rest| collect_until(rest, &["AS", "LIMIT"]).join(" "))
        });

    let as_of = parse_as_of(&tokens);

    Ok(LogicalPlan {
        language: QueryLanguage::Pql,
        operation,
        collection,
        filter,
        filter_expression,
        joins: Vec::new(),
        full_text: parse_full_text(&tokens)?,
        vector,
        traversal,
        rank_by,
        order_by: parse_order_by(&tokens),
        limit: parse_limit(&tokens),
        offset: parse_offset(&tokens),
        distinct: false,
        group_by: None,
        having: None,
        as_of,
        mutation: None,
        ddl: None,
        explain_analyze: false,
        ctes: Vec::new(),
        window_functions: Vec::new(),
        params: QueryParams::default(),
    })
}

fn parse_as_of(tokens: &[Token]) -> Option<AsOfClause> {
    let as_index = tokens.iter().position(|token| token.is_word("AS"))?;
    let kind = tokens.get(as_index + 2)?;
    let value = token_text(tokens.get(as_index + 3)?);
    if kind.is_word("COMMIT") {
        Some(AsOfClause::Commit(value))
    } else if kind.is_word("BRANCH") {
        Some(AsOfClause::Branch(value))
    } else if kind.is_word("TIMESTAMP") {
        Some(AsOfClause::Timestamp(value))
    } else {
        None
    }
}

fn parse_order_by(tokens: &[Token]) -> Option<OrderClause> {
    let order_index = tokens.iter().position(|token| token.is_word("ORDER"))?;
    let attribute = token_text(tokens.get(order_index + 2)?);
    let descending = tokens
        .get(order_index + 3)
        .map(|direction| direction.is_word("DESC"))
        .unwrap_or(false);
    Some(OrderClause {
        attribute,
        descending,
    })
}

fn parse_limit(tokens: &[Token]) -> Option<usize> {
    tokens
        .iter()
        .position(|token| token.is_word("LIMIT"))
        .and_then(|index| tokens.get(index + 1))
        .and_then(|limit| token_text(limit).parse().ok())
}

fn parse_offset(tokens: &[Token]) -> Option<usize> {
    tokens
        .iter()
        .position(|token| token.is_word("OFFSET"))
        .and_then(|index| tokens.get(index + 1))
        .and_then(|val| token_text(val).parse().ok())
}

fn parse_group_by(tokens: &[Token]) -> Option<Vec<String>> {
    let gb_index = tokens.iter().position(|t| t.is_word("GROUP"))?;
    if !tokens.get(gb_index + 1).is_some_and(|t| t.is_word("BY")) {
        return None;
    }
    let mut attributes = Vec::new();
    let mut cursor = gb_index + 2;
    while cursor < tokens.len() {
        match &tokens[cursor] {
            Token::Word(word) => {
                let upper = word.to_ascii_uppercase();
                if matches!(
                    upper.as_str(),
                    "HAVING" | "ORDER" | "LIMIT" | "OFFSET" | "UNION" | "INTERSECT" | "EXCEPT"
                ) {
                    break;
                }
                attributes.push(word.clone());
                cursor += 1;
            }
            Token::Symbol(',') => {
                cursor += 1;
            }
            _ => break,
        }
    }
    if attributes.is_empty() {
        None
    } else {
        Some(attributes)
    }
}

fn collect_until(tokens: &[Token], stop_words: &[&str]) -> Vec<String> {
    let end = tokens
        .iter()
        .position(|token| stop_words.iter().any(|stop| token.is_word(stop)))
        .unwrap_or(tokens.len());
    tokens[..end].iter().map(token_text).collect()
}

fn mutation_plan(
    operation: QueryOperation,
    collection: String,
    mutation: MutationPlan,
) -> Result<LogicalPlan> {
    Ok(LogicalPlan {
        language: QueryLanguage::Sql,
        operation,
        collection,
        filter: None,
        filter_expression: None,
        joins: Vec::new(),
        full_text: None,
        vector: None,
        traversal: None,
        rank_by: None,
        order_by: None,
        limit: None,
        offset: None,
        distinct: false,
        group_by: None,
        having: None,
        as_of: None,
        mutation: Some(mutation),
        ddl: None,
        explain_analyze: false,
        ctes: Vec::new(),
        window_functions: Vec::new(),
        params: QueryParams::default(),
    })
}

fn ddl_plan(operation: QueryOperation, collection: String, ddl: DdlPlan) -> Result<LogicalPlan> {
    Ok(LogicalPlan {
        language: QueryLanguage::Sql,
        operation,
        collection,
        filter: None,
        filter_expression: None,
        joins: Vec::new(),
        full_text: None,
        vector: None,
        traversal: None,
        rank_by: None,
        order_by: None,
        limit: None,
        offset: None,
        distinct: false,
        group_by: None,
        having: None,
        as_of: None,
        mutation: None,
        ddl: Some(ddl),
        explain_analyze: false,
        ctes: Vec::new(),
        window_functions: Vec::new(),
        params: QueryParams::default(),
    })
}

fn parse_ddl_create(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;
    // Handle CREATE BRANCH <name>
    if tokens.iter().any(|t| t.is_word("BRANCH")) {
        let branch_index = tokens.iter().position(|t| t.is_word("BRANCH")).unwrap();
        let name = token_text(
            tokens
                .get(branch_index + 1)
                .ok_or_else(|| PraxisError::Query("CREATE BRANCH missing name".into()))?,
        );
        return Ok(LogicalPlan {
            language: QueryLanguage::Sql,
            operation: QueryOperation::CreateBranch,
            collection: name.clone(),
            filter: None,
            filter_expression: None,
            joins: Vec::new(),
            full_text: None,
            vector: None,
            traversal: None,
            rank_by: None,
            order_by: None,
            limit: None,
            offset: None,
            distinct: false,
            group_by: None,
            having: None,
            as_of: None,
            mutation: None,
            ddl: None,
            explain_analyze: false,
            ctes: Vec::new(),
            window_functions: Vec::new(),
            params: QueryParams::default(),
        });
    }
    let col_index = tokens
        .iter()
        .position(|t| t.is_word("COLLECTION"))
        .ok_or_else(|| PraxisError::Query("CREATE missing COLLECTION keyword".into()))?;
    let name = token_text(
        tokens
            .get(col_index + 1)
            .ok_or_else(|| PraxisError::Query("CREATE COLLECTION missing name".into()))?,
    );
    let attributes =
        if let Some(paren_index) = tokens.iter().position(|t| matches!(t, Token::Symbol('('))) {
            parse_attribute_defs(&tokens[paren_index + 1..])?
        } else {
            Vec::new()
        };
    ddl_plan(
        QueryOperation::CreateCollection,
        name.clone(),
        DdlPlan::CreateCollection { name, attributes },
    )
}

fn parse_ddl_alter(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;
    let col_index = tokens
        .iter()
        .position(|t| t.is_word("COLLECTION"))
        .ok_or_else(|| PraxisError::Query("ALTER missing COLLECTION keyword".into()))?;
    let name = token_text(
        tokens
            .get(col_index + 1)
            .ok_or_else(|| PraxisError::Query("ALTER COLLECTION missing name".into()))?,
    );
    let mut actions = Vec::new();
    let mut cursor = col_index + 2;
    while cursor < tokens.len() {
        if tokens[cursor].is_word("ADD") {
            cursor += 1;
            if cursor < tokens.len() && tokens[cursor].is_word("ATTRIBUTE") {
                cursor += 1;
            }
            let attr_name = token_text(
                tokens
                    .get(cursor)
                    .ok_or_else(|| PraxisError::Query("ADD missing attribute name".into()))?,
            );
            cursor += 1;
            let type_name = token_text(
                tokens
                    .get(cursor)
                    .ok_or_else(|| PraxisError::Query("ADD missing attribute type".into()))?,
            );
            cursor += 1;
            let nullable = if cursor < tokens.len() && tokens[cursor].is_word("NULLABLE") {
                cursor += 1;
                true
            } else {
                false
            };
            actions.push(AlterAction::AddAttribute {
                name: attr_name,
                type_name,
                nullable,
            });
        } else if tokens[cursor].is_word("DROP") {
            cursor += 1;
            if cursor < tokens.len() && tokens[cursor].is_word("ATTRIBUTE") {
                cursor += 1;
            }
            let attr_name = token_text(
                tokens
                    .get(cursor)
                    .ok_or_else(|| PraxisError::Query("DROP missing attribute name".into()))?,
            );
            cursor += 1;
            actions.push(AlterAction::DropAttribute { name: attr_name });
        } else {
            cursor += 1;
        }
    }
    ddl_plan(
        QueryOperation::AlterCollection,
        name.clone(),
        DdlPlan::AlterCollection { name, actions },
    )
}

fn parse_ddl_drop(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;
    // Handle DROP BRANCH <name>
    if tokens.iter().any(|t| t.is_word("BRANCH")) {
        let branch_index = tokens.iter().position(|t| t.is_word("BRANCH")).unwrap();
        let name = token_text(
            tokens
                .get(branch_index + 1)
                .ok_or_else(|| PraxisError::Query("DROP BRANCH missing name".into()))?,
        );
        return Ok(LogicalPlan {
            language: QueryLanguage::Sql,
            operation: QueryOperation::DropBranch,
            collection: name.clone(),
            filter: None,
            filter_expression: None,
            joins: Vec::new(),
            full_text: None,
            vector: None,
            traversal: None,
            rank_by: None,
            order_by: None,
            limit: None,
            offset: None,
            distinct: false,
            group_by: None,
            having: None,
            as_of: None,
            mutation: None,
            ddl: None,
            explain_analyze: false,
            ctes: Vec::new(),
            window_functions: Vec::new(),
            params: QueryParams::default(),
        });
    }
    let col_index = tokens
        .iter()
        .position(|t| t.is_word("COLLECTION"))
        .ok_or_else(|| PraxisError::Query("DROP missing COLLECTION keyword".into()))?;
    let name = token_text(
        tokens
            .get(col_index + 1)
            .ok_or_else(|| PraxisError::Query("DROP COLLECTION missing name".into()))?,
    );
    ddl_plan(
        QueryOperation::DropCollection,
        name.clone(),
        DdlPlan::DropCollection { name },
    )
}

fn parse_attribute_defs(tokens: &[Token]) -> Result<Vec<AttributeDdl>> {
    let mut attributes = Vec::new();
    let mut cursor = 0;
    while cursor < tokens.len() {
        if matches!(tokens[cursor], Token::Symbol(')')) {
            break;
        }
        let attr_name = token_text(&tokens[cursor]);
        cursor += 1;
        let type_name = if cursor < tokens.len() {
            token_text(&tokens[cursor])
        } else {
            "string".to_string()
        };
        cursor += 1;
        let nullable = if cursor < tokens.len() && tokens[cursor].is_word("NULLABLE") {
            cursor += 1;
            true
        } else {
            false
        };
        attributes.push(AttributeDdl {
            name: attr_name,
            type_name,
            nullable,
        });
        if cursor < tokens.len() && matches!(tokens[cursor], Token::Symbol(',')) {
            cursor += 1;
        }
    }
    Ok(attributes)
}

fn expect_token<'a>(tokens: &'a [Token], index: usize, message: &str) -> Result<&'a Token> {
    tokens
        .get(index)
        .ok_or_else(|| PraxisError::Query(message.into()))
}

fn find_token(tokens: &[Token], needle: &str) -> Result<usize> {
    tokens
        .iter()
        .position(|token| token.is_word(needle))
        .ok_or_else(|| PraxisError::Query(format!("missing {needle} clause")))
}

fn parse_assignments(tokens: &[Token]) -> Result<BTreeMap<String, Value>> {
    let joined = tokens.iter().map(token_text).collect::<Vec<_>>().join(" ");
    let mut attributes = BTreeMap::new();
    for assignment in joined
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
    {
        let Some((key, raw_value)) = assignment.split_once('=') else {
            return Err(PraxisError::Query(format!(
                "assignment '{assignment}' must use key=value"
            )));
        };
        attributes.insert(key.trim().into(), parse_literal(raw_value.trim()));
    }
    Ok(attributes)
}

/// Parse a literal value from a query string into a JSON value.
fn parse_literal(raw: &str) -> Value {
    let trimmed = raw.trim().trim_matches('\'').trim_matches('"');
    serde_json::from_str(raw).unwrap_or_else(|_| {
        trimmed
            .parse::<i64>()
            .map(Value::from)
            .or_else(|_| trimmed.parse::<f64>().map(Value::from))
            .or_else(|_| trimmed.parse::<bool>().map(Value::from))
            .unwrap_or_else(|_| Value::from(trimmed))
    })
}

fn token_text(token: &Token) -> String {
    token.text().trim_matches('`').to_string()
}

fn parse_boolean_expression(tokens: &[Token]) -> Result<BooleanExpression> {
    let mut parser = BooleanParser { tokens, cursor: 0 };
    parser.parse_or()
}

fn first_predicate(expression: Option<&BooleanExpression>) -> Option<&Predicate> {
    match expression? {
        BooleanExpression::Predicate(predicate) => Some(predicate),
        BooleanExpression::And(left, _) | BooleanExpression::Or(left, _) => {
            first_predicate(Some(left))
        }
    }
}

fn parse_joins(tokens: &[Token]) -> Result<Vec<JoinClause>> {
    let mut joins = Vec::new();
    let mut cursor = 0;
    while let Some(index) = tokens[cursor..]
        .iter()
        .position(|token| token.is_word("JOIN"))
    {
        let index = cursor + index;
        let collection = token_text(expect_token(tokens, index + 1, "JOIN missing collection")?);
        let on_index = tokens[index..]
            .iter()
            .position(|token| token.is_word("ON"))
            .map(|relative| index + relative)
            .ok_or_else(|| PraxisError::Query("JOIN missing ON".into()))?;
        joins.push(JoinClause {
            collection,
            left_attribute: token_text(expect_token(
                tokens,
                on_index + 1,
                "JOIN missing left side",
            )?),
            right_attribute: token_text(expect_token(
                tokens,
                on_index + 3,
                "JOIN missing right side",
            )?),
        });
        cursor = on_index + 4;
    }
    Ok(joins)
}

fn parse_full_text(tokens: &[Token]) -> Result<Option<FullTextClause>> {
    let Some(index) = tokens.iter().position(|token| token.is_word("MATCH")) else {
        return Ok(None);
    };
    Ok(Some(FullTextClause {
        attribute: token_text(expect_token(tokens, index + 1, "MATCH missing attribute")?),
        query: token_text(expect_token(tokens, index + 2, "MATCH missing query")?),
        top: tokens
            .iter()
            .position(|token| token.is_word("TOP"))
            .and_then(|top_index| tokens.get(top_index + 1))
            .and_then(|value| token_text(value).parse().ok()),
    }))
}

struct BooleanParser<'a> {
    tokens: &'a [Token],
    cursor: usize,
}

impl<'a> BooleanParser<'a> {
    fn parse_or(&mut self) -> Result<BooleanExpression> {
        let mut expression = self.parse_and()?;
        while self.consume_word("OR") {
            let right = self.parse_and()?;
            expression = BooleanExpression::Or(Box::new(expression), Box::new(right));
        }
        Ok(expression)
    }

    fn parse_and(&mut self) -> Result<BooleanExpression> {
        let mut expression = self.parse_primary()?;
        while self.consume_word("AND") {
            let right = self.parse_primary()?;
            expression = BooleanExpression::And(Box::new(expression), Box::new(right));
        }
        Ok(expression)
    }

    fn parse_primary(&mut self) -> Result<BooleanExpression> {
        if self.consume_symbol('(') {
            let expression = self.parse_or()?;
            self.expect_symbol(')')?;
            return Ok(expression);
        }
        let attribute = token_text(self.expect("WHERE predicate missing attribute")?);
        // Handle IS NULL / IS NOT NULL
        if self.consume_word("IS") {
            if self.consume_word("NOT") {
                self.expect("NULL")?;
                return Ok(BooleanExpression::Predicate(Predicate {
                    attribute,
                    operator: "is_not_null".to_string(),
                    value: String::new(),
                }));
            }
            self.expect("NULL")?;
            return Ok(BooleanExpression::Predicate(Predicate {
                attribute,
                operator: "is_null".to_string(),
                value: String::new(),
            }));
        }
        Ok(BooleanExpression::Predicate(Predicate {
            attribute,
            operator: token_text(self.expect("WHERE predicate missing operator")?),
            value: token_text(self.expect("WHERE predicate missing value")?),
        }))
    }

    fn consume_word(&mut self, expected: &str) -> bool {
        if self
            .peek()
            .map(|token| token.is_word(expected))
            .unwrap_or(false)
        {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn consume_symbol(&mut self, expected: char) -> bool {
        if matches!(self.peek(), Some(Token::Symbol(symbol)) if *symbol == expected) {
            self.cursor += 1;
            true
        } else {
            false
        }
    }

    fn expect_symbol(&mut self, expected: char) -> Result<()> {
        if self.consume_symbol(expected) {
            Ok(())
        } else {
            Err(PraxisError::Query(format!("expected '{expected}'")))
        }
    }

    fn expect(&mut self, message: &str) -> Result<&'a Token> {
        let token = self
            .tokens
            .get(self.cursor)
            .ok_or_else(|| PraxisError::Query(message.into()))?;
        self.cursor += 1;
        Ok(token)
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.cursor)
    }
}

/// Parse a WITH clause (Common Table Expressions).
///
/// Syntax: WITH [RECURSIVE] name AS (query) [, name2 AS (query2)] SELECT ...
fn parse_cte(input: &str) -> Result<LogicalPlan> {
    let tokens = tokenize(input)?;
    let mut cursor = 0;

    // Skip WITH
    cursor += 1;

    // Check for RECURSIVE
    let recursive = tokens
        .get(cursor)
        .map(|t| t.is_word("RECURSIVE"))
        .unwrap_or(false);
    if recursive {
        cursor += 1;
    }

    // Parse CTE definitions
    let mut ctes = Vec::new();
    loop {
        // CTE name
        let name = token_text(
            tokens
                .get(cursor)
                .ok_or_else(|| PraxisError::Query("CTE missing name".into()))?,
        );
        cursor += 1;

        // AS keyword
        if !tokens.get(cursor).map(|t| t.is_word("AS")).unwrap_or(false) {
            return Err(PraxisError::Query("CTE missing AS keyword".into()));
        }
        cursor += 1;

        // Opening paren
        if !matches!(tokens.get(cursor), Some(Token::Symbol('('))) {
            return Err(PraxisError::Query("CTE missing opening parenthesis".into()));
        }
        cursor += 1;

        // Find matching closing paren
        let mut depth = 1;
        let query_start = cursor;
        while cursor < tokens.len() && depth > 0 {
            match &tokens[cursor] {
                Token::Symbol('(') => depth += 1,
                Token::Symbol(')') => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                _ => {}
            }
            cursor += 1;
        }

        // Parse the inner query
        let query_tokens = &tokens[query_start..cursor];
        let query_str = query_tokens
            .iter()
            .map(token_text)
            .collect::<Vec<_>>()
            .join(" ");
        let inner_query = QueryParser::parse(&query_str)?;

        ctes.push(CteDefinition {
            name,
            query: Box::new(inner_query),
            recursive,
        });

        cursor += 1; // skip closing paren

        // Check for comma (more CTEs) or break
        if matches!(tokens.get(cursor), Some(Token::Symbol(','))) {
            cursor += 1;
        } else {
            break;
        }
    }

    // Parse the main query (everything after the CTEs)
    let main_query_str = tokens[cursor..]
        .iter()
        .map(token_text)
        .collect::<Vec<_>>()
        .join(" ");
    let mut main_plan = QueryParser::parse(&main_query_str)?;
    main_plan.ctes = ctes;

    Ok(main_plan)
}

/// Parse window functions from SELECT tokens.
/// Looks for patterns like: function(args) OVER (PARTITION BY ... ORDER BY ...) AS alias
pub fn parse_window_functions(tokens: &[Token]) -> Vec<WindowFunction> {
    let mut windows = Vec::new();
    let mut cursor = 0;

    while cursor < tokens.len() {
        // Look for OVER keyword
        if tokens[cursor].is_word("OVER") {
            // Walk backwards to find the function call
            let func_end = cursor;
            let mut func_start = cursor;

            // Find function name (before the opening paren)
            if func_start > 0 {
                func_start -= 1;
                // Check if there's a closing paren before OVER
                if matches!(tokens.get(func_start), Some(Token::Symbol(')'))) {
                    // Find matching opening paren
                    let mut depth = 1;
                    func_start -= 1;
                    while func_start > 0 && depth > 0 {
                        match &tokens[func_start] {
                            Token::Symbol(')') => depth += 1,
                            Token::Symbol('(') => depth -= 1,
                            _ => {}
                        }
                        if depth > 0 {
                            func_start -= 1;
                        }
                    }
                    func_start = func_start.saturating_sub(1); // include function name
                }
            }

            let func_name = token_text(&tokens[func_start]);

            // Parse args (between parens)
            let args_start = func_start + 2; // skip func name and '('
            let args_end = func_end - 1; // before ')'
            let args: Vec<String> = tokens[args_start..args_end]
                .iter()
                .filter(|t| !matches!(t, Token::Symbol(',')))
                .map(token_text)
                .collect();

            cursor += 1; // skip OVER

            // Parse (PARTITION BY ... ORDER BY ...)
            let mut partition_by = Vec::new();
            let mut order_by = Vec::new();

            if matches!(tokens.get(cursor), Some(Token::Symbol('('))) {
                cursor += 1; // skip '('

                while cursor < tokens.len() {
                    if matches!(tokens.get(cursor), Some(Token::Symbol(')'))) {
                        cursor += 1;
                        break;
                    }

                    if tokens[cursor].is_word("PARTITION") {
                        cursor += 2; // skip PARTITION BY
                        while cursor < tokens.len()
                            && !tokens[cursor].is_word("ORDER")
                            && !matches!(tokens.get(cursor), Some(Token::Symbol(')')))
                        {
                            if !matches!(tokens.get(cursor), Some(Token::Symbol(','))) {
                                partition_by.push(token_text(&tokens[cursor]));
                            }
                            cursor += 1;
                        }
                    } else if tokens[cursor].is_word("ORDER") {
                        cursor += 2; // skip ORDER BY
                        while cursor < tokens.len()
                            && !matches!(tokens.get(cursor), Some(Token::Symbol(')')))
                        {
                            if !matches!(tokens.get(cursor), Some(Token::Symbol(','))) {
                                let attr = token_text(&tokens[cursor]);
                                let desc = tokens
                                    .get(cursor + 1)
                                    .map(|t| t.is_word("DESC"))
                                    .unwrap_or(false);
                                order_by.push(OrderClause {
                                    attribute: attr,
                                    descending: desc,
                                });
                                if desc {
                                    cursor += 1;
                                }
                            }
                            cursor += 1;
                        }
                    } else {
                        cursor += 1;
                    }
                }
            }

            // Parse optional AS alias
            let alias = if tokens.get(cursor).map(|t| t.is_word("AS")).unwrap_or(false) {
                cursor += 1;
                token_text(tokens.get(cursor).unwrap_or(&Token::Word(String::new())))
            } else {
                func_name.clone()
            };

            windows.push(WindowFunction {
                function: func_name,
                args,
                partition_by,
                order_by,
                alias,
            });
        } else {
            cursor += 1;
        }
    }

    windows
}

/// Substitute parameters in a query string.
///
/// Supports:
/// - Positional: `$1`, `$2`, etc., using the longest digit run
/// - Named: `:name`, `@name`, where names are `[A-Za-z_][A-Za-z0-9_]*`
///
/// Only placeholders in code context are replaced. Single-quoted strings,
/// double-quoted identifiers, line comments and block comments are preserved
/// verbatim, and unknown placeholders are left unchanged. Values that are
/// already SQL `NULL`/boolean/numeric literals pass through; every other value
/// is emitted as a single-quoted string with embedded quotes doubled.
pub fn substitute_params(query: &str, params: &QueryParams) -> String {
    let bytes = query.as_bytes();
    let mut result = String::with_capacity(query.len());
    let mut copied_from = 0;
    let mut cursor = 0;

    while cursor < bytes.len() {
        match bytes[cursor] {
            b'\'' | b'"' => {
                let end = quoted_end(bytes, cursor);
                result.push_str(&query[copied_from..end]);
                copied_from = end;
                cursor = end;
            }
            b'-' if cursor + 1 < bytes.len() && bytes[cursor + 1] == b'-' => {
                let end = line_comment_end(bytes, cursor);
                result.push_str(&query[copied_from..end]);
                copied_from = end;
                cursor = end;
            }
            b'/' if cursor + 1 < bytes.len() && bytes[cursor + 1] == b'*' => {
                let end = block_comment_end(bytes, cursor);
                result.push_str(&query[copied_from..end]);
                copied_from = end;
                cursor = end;
            }
            b'$' if cursor + 1 < bytes.len() && bytes[cursor + 1].is_ascii_digit() => {
                let mut end = cursor + 1;
                while end < bytes.len() && bytes[end].is_ascii_digit() {
                    end += 1;
                }
                let value = query[cursor + 1..end]
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| index.checked_sub(1))
                    .and_then(|index| params.positional.get(index));
                result.push_str(&query[copied_from..cursor]);
                match value {
                    Some(value) => result.push_str(&encode_param_value(value)),
                    None => result.push_str(&query[cursor..end]),
                }
                copied_from = end;
                cursor = end;
            }
            b':' | b'@' => {
                if bytes[cursor] == b':' && cursor + 1 < bytes.len() && bytes[cursor + 1] == b':' {
                    // Preserve casts such as `:id::text`.
                    cursor += 2;
                } else if cursor + 1 < bytes.len() && is_param_name_start(bytes[cursor + 1]) {
                    let mut end = cursor + 2;
                    while end < bytes.len() && is_param_name_continue(bytes[end]) {
                        end += 1;
                    }
                    let name = &query[cursor + 1..end];
                    result.push_str(&query[copied_from..cursor]);
                    match params.named.get(name) {
                        Some(value) => result.push_str(&encode_param_value(value)),
                        None => result.push_str(&query[cursor..end]),
                    }
                    copied_from = end;
                    cursor = end;
                } else {
                    cursor += 1;
                }
            }
            _ => cursor += 1,
        }
    }

    result.push_str(&query[copied_from..]);
    result
}

fn quoted_end(bytes: &[u8], start: usize) -> usize {
    let quote = bytes[start];
    let mut cursor = start + 1;
    while cursor < bytes.len() {
        if bytes[cursor] == quote {
            if cursor + 1 < bytes.len() && bytes[cursor + 1] == quote {
                cursor += 2;
                continue;
            }
            return cursor + 1;
        }
        cursor += 1;
    }
    bytes.len()
}

fn line_comment_end(bytes: &[u8], start: usize) -> usize {
    bytes[start..]
        .iter()
        .position(|byte| *byte == b'\n')
        .map(|offset| start + offset + 1)
        .unwrap_or(bytes.len())
}

fn block_comment_end(bytes: &[u8], start: usize) -> usize {
    let mut cursor = start + 2;
    while cursor + 1 < bytes.len() {
        if bytes[cursor] == b'*' && bytes[cursor + 1] == b'/' {
            return cursor + 2;
        }
        cursor += 1;
    }
    bytes.len()
}

fn is_param_name_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_param_name_continue(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn encode_param_value(value: &str) -> String {
    let literal = value.trim();
    if is_sql_literal(literal) {
        literal.to_string()
    } else {
        format!("'{}'", value.replace('\'', "''"))
    }
}

fn is_sql_literal(value: &str) -> bool {
    value.eq_ignore_ascii_case("NULL")
        || value.eq_ignore_ascii_case("TRUE")
        || value.eq_ignore_ascii_case("FALSE")
        || is_sql_numeric_literal(value)
}

fn is_sql_numeric_literal(value: &str) -> bool {
    let bytes = value.as_bytes();
    let mut cursor = 0;
    if cursor < bytes.len() && (bytes[cursor] == b'+' || bytes[cursor] == b'-') {
        cursor += 1;
    }
    let integer_start = cursor;
    while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
        cursor += 1;
    }
    let mut digits = cursor - integer_start;
    if cursor < bytes.len() && bytes[cursor] == b'.' {
        cursor += 1;
        let fraction_start = cursor;
        while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
            cursor += 1;
        }
        digits += cursor - fraction_start;
    }
    if digits == 0 {
        return false;
    }
    if cursor < bytes.len() && (bytes[cursor] == b'e' || bytes[cursor] == b'E') {
        cursor += 1;
        if cursor < bytes.len() && (bytes[cursor] == b'+' || bytes[cursor] == b'-') {
            cursor += 1;
        }
        let exponent_start = cursor;
        while cursor < bytes.len() && bytes[cursor].is_ascii_digit() {
            cursor += 1;
        }
        if cursor == exponent_start {
            return false;
        }
    }
    cursor == bytes.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_simple_cte() {
        let sql =
            "WITH active AS (SELECT * FROM users WHERE status = 'active') SELECT * FROM active";
        let plan = QueryParser::parse(sql).unwrap();
        assert_eq!(plan.ctes.len(), 1);
        assert_eq!(plan.ctes[0].name, "active");
        assert_eq!(plan.collection, "active");
    }

    #[test]
    fn test_parse_multiple_ctes() {
        let sql = "WITH a AS (SELECT * FROM users), b AS (SELECT * FROM orders) SELECT * FROM a";
        let plan = QueryParser::parse(sql).unwrap();
        assert_eq!(plan.ctes.len(), 2);
        assert_eq!(plan.ctes[0].name, "a");
        assert_eq!(plan.ctes[1].name, "b");
    }

    #[test]
    fn test_parse_recursive_cte() {
        let sql = "WITH RECURSIVE tree AS (SELECT * FROM nodes WHERE parent IS NULL UNION ALL SELECT n.* FROM nodes n JOIN tree t ON n.parent = t.id) SELECT * FROM tree";
        let plan = QueryParser::parse(sql).unwrap();
        assert_eq!(plan.ctes.len(), 1);
        assert!(plan.ctes[0].recursive);
    }

    #[test]
    fn test_substitute_params_positional() {
        let query = "SELECT * FROM users WHERE id = $1 AND name = $2";
        let mut params = QueryParams::default();
        params.positional.push("42".to_string());
        params.positional.push("Alice".to_string());
        let result = substitute_params(query, &params);
        assert_eq!(
            result,
            "SELECT * FROM users WHERE id = 42 AND name = 'Alice'"
        );
    }

    #[test]
    fn test_substitute_params_named() {
        let query = "SELECT * FROM users WHERE id = :user_id";
        let mut params = QueryParams::default();
        params.named.insert("user_id".to_string(), "42".to_string());
        let result = substitute_params(query, &params);
        assert_eq!(result, "SELECT * FROM users WHERE id = 42");
    }

    #[test]
    fn test_substitute_params_ignores_strings_identifiers_and_comments() {
        let query = concat!(
            "SELECT '$1', \":x\", :x, @x, 'it''s $1 -- :x', \"a\"\"b $1\" ",
            "-- $1 :x @x\n",
            "FROM users /* $1 :x @x */ WHERE id = $1"
        );
        let params = QueryParams {
            positional: vec!["7".to_string()],
            named: BTreeMap::from([("x".to_string(), "9".to_string())]),
        };
        assert_eq!(
            substitute_params(query, &params),
            concat!(
                "SELECT '$1', \":x\", 9, 9, 'it''s $1 -- :x', \"a\"\"b $1\" ",
                "-- $1 :x @x\n",
                "FROM users /* $1 :x @x */ WHERE id = 7"
            )
        );
        assert_eq!(
            substitute_params("SELECT $1 -- $1", &params),
            "SELECT 7 -- $1"
        );
        assert_eq!(
            substitute_params("SELECT $1 /* $1", &params),
            "SELECT 7 /* $1"
        );
    }

    #[test]
    fn test_substitute_params_respects_token_boundaries() {
        let params = QueryParams {
            positional: (1..=10).map(|value| value.to_string()).collect(),
            named: BTreeMap::from([
                ("id".to_string(), "11".to_string()),
                ("id2".to_string(), "12".to_string()),
                ("_under".to_string(), "13".to_string()),
            ]),
        };
        assert_eq!(
            substitute_params(
                "SELECT $1, $10, $2, $0, :id, :id2, @id, @id2, :_under, ::id, :missing, $11",
                &params
            ),
            "SELECT 1, 10, 2, $0, 11, 12, 11, 12, 13, ::id, :missing, $11"
        );
    }

    #[test]
    fn test_substitute_params_passes_through_sql_literals() {
        let literals = [
            "NULL", "null", "TRUE", "false", "0", "-42", "+7", "3.14", ".5", "5.", "6.02e23",
            "1E-9",
        ];
        let query = (1..=literals.len())
            .map(|index| format!("${index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let params = QueryParams {
            positional: literals.iter().map(|value| value.to_string()).collect(),
            named: BTreeMap::new(),
        };
        assert_eq!(substitute_params(&query, &params), literals.join(", "));

        let near_literals = QueryParams {
            positional: ["1e", "1abc", "NaN", ""]
                .into_iter()
                .map(str::to_string)
                .collect(),
            named: BTreeMap::new(),
        };
        assert_eq!(
            substitute_params("$1, $2, $3, $4", &near_literals),
            "'1e', '1abc', 'NaN', ''"
        );
    }

    #[test]
    fn test_substitute_params_quotes_and_escapes_values() {
        let params = QueryParams {
            positional: ["O'Brien", "'", "a''b"]
                .into_iter()
                .map(str::to_string)
                .collect(),
            named: BTreeMap::new(),
        };
        assert_eq!(
            substitute_params("$1, $2, $3", &params),
            "'O''Brien', '''', 'a''''b'"
        );
    }
}
