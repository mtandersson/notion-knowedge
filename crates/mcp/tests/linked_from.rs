//! Contract tests for #858: `knowledge_search` `filters.linked_from` narrows
//! candidates to authorized one-hop link neighbors without changing ranking.
use notion_knowledge_core::{
    backend::PageId,
    discovery::ExclusionRules,
    graph::{GraphEdge, GraphEdgeStore, GraphTarget},
    inventory::{InventoryEntry, InventoryParent},
    lifecycle::LifecycleScope,
    root_scope::{Membership, ScopeError},
    search::*,
    sync_state::SyncStateError,
};
use notion_knowledge_mcp::KnowledgeServer;
use rmcp::{ServerHandler, ServiceExt};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const ROOT: &str = "11111111-1111-1111-1111-111111111111";
const ANCHOR: &str = "22222222-2222-2222-2222-222222222222";
const LINKED_OUT: &str = "33333333-3333-3333-3333-333333333333";
const LINKED_IN: &str = "44444444-4444-4444-4444-444444444444";
const RELATED_ONLY: &str = "55555555-5555-5555-5555-555555555555";
const OUT_OF_SCOPE: &str = "66666666-6666-6666-6666-666666666666";
const UNLINKED: &str = "77777777-7777-7777-7777-777777777777";
/// Anchor with more stored edges than one traversal may read.
const WIDE: &str = "88888888-8888-8888-8888-888888888888";
/// Anchor whose committed graph read fails closed.
const BROKEN: &str = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
const WORKSPACE: &str = "99999999-9999-9999-9999-999999999999";

/// Every page sits directly under `ROOT` except `OUT_OF_SCOPE`, which was
/// never reached by the inventory walk.
struct Inventory;
fn entry(id: &str, parent: InventoryParent) -> InventoryEntry {
    InventoryEntry {
        page_id: id.into(),
        parent,
        root_id: ROOT.into(),
        last_edited_time: "2026-11-30T00:00:00Z".into(),
        in_trash: false,
    }
}
impl Membership for Inventory {
    fn parent_chain(&self, page: &str) -> Result<Option<Vec<InventoryEntry>>, ScopeError> {
        if page == OUT_OF_SCOPE {
            return Ok(None);
        }
        let root = entry(ROOT, InventoryParent::Root);
        Ok(Some(if page == ROOT {
            vec![root]
        } else {
            vec![entry(page, InventoryParent::Page(ROOT.into())), root]
        }))
    }
}
fn scope() -> LifecycleScope {
    LifecycleScope {
        workspace_id: WORKSPACE.into(),
        generation: 1,
        roots: vec![PageId(ROOT.into())],
        exclusions: ExclusionRules::default(),
    }
}

fn edge(source: &str, target: &str, relation: &str, provenance: &str) -> GraphEdge {
    GraphEdge::new(
        source.into(),
        GraphTarget::Page {
            page_id: target.into(),
        },
        relation.into(),
        provenance.into(),
    )
    .unwrap()
}

/// `ANCHOR` links out to `LINKED_OUT` and `OUT_OF_SCOPE`, is linked from
/// `LINKED_IN`, and has a relation-property edge (not a link) to `RELATED_ONLY`.
struct Graph;
impl Graph {
    fn outgoing(page: &str) -> Vec<GraphEdge> {
        if page != ANCHOR {
            return vec![];
        }
        vec![
            edge(ANCHOR, LINKED_OUT, "link:page", "block:a"),
            edge(ANCHOR, OUT_OF_SCOPE, "link:page", "block:b"),
            edge(ANCHOR, RELATED_ONLY, "relation:friend", "property:friend"),
        ]
    }
    fn incoming(page: &str) -> Vec<GraphEdge> {
        if page != ANCHOR {
            return vec![];
        }
        vec![edge(LINKED_IN, ANCHOR, "link:mention", "block:c")]
    }
}
impl GraphEdgeStore for Graph {
    fn replace_page_edges(&self, _: &str, _: &[GraphEdge]) -> Result<(), SyncStateError> {
        Err(SyncStateError::Unavailable)
    }
    fn replace_page_relation_edges(&self, _: &str, _: &[GraphEdge]) -> Result<(), SyncStateError> {
        Err(SyncStateError::Unavailable)
    }
    fn replace_page_link_edges(&self, _: &str, _: &[GraphEdge]) -> Result<(), SyncStateError> {
        Err(SyncStateError::Unavailable)
    }
    fn edges_from(&self, page: &str) -> Result<Vec<GraphEdge>, SyncStateError> {
        self.edges_from_bounded(page, usize::MAX - 1)
    }
    fn edges_to(&self, page: &str) -> Result<Vec<GraphEdge>, SyncStateError> {
        Ok(Self::incoming(page))
    }
    fn edges_from_bounded(
        &self,
        page: &str,
        limit: usize,
    ) -> Result<Vec<GraphEdge>, SyncStateError> {
        if page == BROKEN {
            return Err(SyncStateError::Unavailable);
        }
        if page == WIDE {
            return Ok((0..=limit)
                .map(|i| edge(WIDE, LINKED_OUT, "link:page", &format!("block:{i}")))
                .collect());
        }
        Ok(Self::outgoing(page).into_iter().take(limit + 1).collect())
    }
    fn edges_to_bounded(&self, page: &str, limit: usize) -> Result<Vec<GraphEdge>, SyncStateError> {
        Ok(Self::incoming(page).into_iter().take(limit + 1).collect())
    }
}

#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<LexicalQuery>>,
}
impl LexicalSearch for Recorder {
    fn search(&self, query: LexicalQuery) -> SearchFuture<'_> {
        self.calls.lock().unwrap().push(query);
        Box::pin(async move {
            Ok(vec![SearchHit {
                lexical_matches: Vec::new(),
                semantic_span: None,
                matched_paths: Vec::new(),
                text: "Linked source".into(),
                score: 1.0,
                source: SearchSource {
                    last_edited_time: "2026-11-30T00:00:00Z".into(),
                    page_id: LINKED_OUT.into(),
                    chunk_id: "chunk".into(),
                    url: "https://example.invalid/linked".into(),
                    title: "Linked".into(),
                    heading_path: vec![],
                    block_id: None,
                },
            }])
        })
    }
}

impl SemanticSearch for Recorder {
    fn search(&self, query: SemanticQuery) -> SearchFuture<'_> {
        LexicalSearch::search(self, query.into())
    }
}

fn server(recorder: Arc<Recorder>, with_graph: bool) -> KnowledgeServer {
    let server = KnowledgeServer::with_lexical_search(recorder)
        .and_authoritative_scope(Arc::new(Inventory), scope())
        .unwrap();
    if with_graph {
        server.and_related_graph(Arc::new(Graph)).unwrap()
    } else {
        server
    }
}

async fn search(handler: KnowledgeServer, filters: Value) -> Value {
    search_in(handler, "lexical", filters).await
}

async fn search_in(handler: KnowledgeServer, mode: &str, filters: Value) -> Value {
    let (client, server) = tokio::io::duplex(65536);
    let task = tokio::spawn(async move {
        handler
            .serve(server)
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let (read, mut write) = tokio::io::split(client);
    let mut reader = BufReader::new(read);
    let mut arguments = json!({"query":"linked","limit":5,"mode":mode});
    if !filters.is_null() {
        arguments["filters"] = filters;
    }
    for call in [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"linked-from-test","version":"1"}}}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
            "name":"knowledge_search","arguments":arguments}}),
    ] {
        write
            .write_all(format!("{call}\n").as_bytes())
            .await
            .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        if call["id"] == 2 {
            task.abort();
            return serde_json::from_str(&line).unwrap();
        }
        write
            .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
            .await
            .unwrap();
    }
    unreachable!()
}

fn tool_error(response: &Value) -> String {
    assert_eq!(response["result"]["isError"], true, "{response}");
    response["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn linked_from_searches_only_authorized_pages_linked_one_hop_in_either_direction() {
    let recorder = Arc::new(Recorder::default());
    let response = search(
        server(recorder.clone(), true),
        json!({"linked_from": ANCHOR}),
    )
    .await;

    assert_eq!(response["result"]["isError"], false, "{response}");
    assert_eq!(
        response["result"]["structuredContent"]["results"][0]["source"]["page_id"],
        LINKED_OUT
    );
    let calls = recorder.calls.lock().unwrap();
    assert_eq!(
        calls[0].page_ids,
        Some(vec![LINKED_OUT.to_owned(), LINKED_IN.to_owned()]),
        "relation-property and out-of-scope neighbors are never candidates"
    );
}

#[tokio::test]
async fn linked_from_composes_with_explicit_page_ids_as_an_intersection() {
    let recorder = Arc::new(Recorder::default());
    let response = search(
        server(recorder.clone(), true),
        json!({"linked_from": ANCHOR, "page_ids": [LINKED_IN, UNLINKED]}),
    )
    .await;

    assert_eq!(response["result"]["isError"], false, "{response}");
    assert_eq!(
        recorder.calls.lock().unwrap()[0].page_ids,
        Some(vec![LINKED_IN.to_owned()])
    );
}

#[tokio::test]
async fn anchor_without_authorized_links_returns_no_results_without_searching() {
    let recorder = Arc::new(Recorder::default());
    let response = search(
        server(recorder.clone(), true),
        json!({"linked_from": UNLINKED}),
    )
    .await;

    assert_eq!(
        response["result"]["structuredContent"],
        json!({"results": []})
    );
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unknown_or_unauthorized_anchor_is_an_explicit_error_not_an_empty_result() {
    let recorder = Arc::new(Recorder::default());
    let response = search(
        server(recorder.clone(), true),
        json!({"linked_from": OUT_OF_SCOPE}),
    )
    .await;

    assert!(tool_error(&response).starts_with("source_not_accessible"));
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn anchor_outside_requested_roots_is_rejected_even_when_server_scope_allows_it() {
    let recorder = Arc::new(Recorder::default());
    let response = search(
        server(recorder.clone(), true),
        json!({"linked_from": ANCHOR, "root_page_ids": [UNLINKED]}),
    )
    .await;

    assert!(tool_error(&response).starts_with("source_not_accessible"));
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn linked_from_without_a_graph_adapter_fails_without_searching() {
    let recorder = Arc::new(Recorder::default());
    let response = search(
        server(recorder.clone(), false),
        json!({"linked_from": ANCHOR}),
    )
    .await;

    assert!(tool_error(&response).starts_with("graph_unavailable"));
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn malformed_anchor_is_rejected_as_invalid_arguments() {
    let recorder = Arc::new(Recorder::default());
    let response = search(
        server(recorder.clone(), true),
        json!({"linked_from": "ANCHOR"}),
    )
    .await;

    assert!(response.get("error").is_some(), "{response}");
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn search_without_linked_from_is_unchanged() {
    let recorder = Arc::new(Recorder::default());
    let response = search(server(recorder.clone(), true), Value::Null).await;

    assert_eq!(response["result"]["isError"], false, "{response}");
    assert_eq!(recorder.calls.lock().unwrap()[0].page_ids, None);
}

#[test]
fn search_schema_declares_linked_from_as_an_optional_canonical_id() {
    let tool = server(Arc::new(Recorder::default()), true)
        .get_tool("knowledge_search")
        .unwrap();
    let wire = serde_json::to_value(tool).unwrap();
    let field = &wire["inputSchema"]["properties"]["filters"]["properties"]["linked_from"];
    assert_eq!(field["minLength"], 36);
    assert_eq!(field["maxLength"], 36);
}

#[tokio::test]
async fn anchor_with_too_many_edges_is_too_broad_rather_than_truncated() {
    let recorder = Arc::new(Recorder::default());
    let response = search(server(recorder.clone(), true), json!({"linked_from": WIDE})).await;

    assert!(tool_error(&response).starts_with("linked_from_too_broad"));
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn failed_graph_read_fails_closed_without_searching() {
    let recorder = Arc::new(Recorder::default());
    let response = search(
        server(recorder.clone(), true),
        json!({"linked_from": BROKEN}),
    )
    .await;

    assert!(tool_error(&response).starts_with("graph_unavailable"));
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn requested_roots_outside_server_roots_reject_the_anchor_explicitly() {
    let recorder = Arc::new(Recorder::default());
    let handler = server(recorder.clone(), true)
        .with_root_page_ids(vec![ROOT.to_owned()])
        .unwrap();
    let response = search(
        handler,
        json!({"linked_from": ANCHOR, "root_page_ids": [UNLINKED]}),
    )
    .await;

    assert!(tool_error(&response).starts_with("source_not_accessible"));
    assert!(recorder.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn semantic_mode_receives_the_same_narrowed_page_filter() {
    let recorder = Arc::new(Recorder::default());
    let handler = KnowledgeServer::with_search(recorder.clone())
        .and_authoritative_scope(Arc::new(Inventory), scope())
        .unwrap()
        .and_related_graph(Arc::new(Graph))
        .unwrap();
    let response = search_in(handler, "semantic", json!({"linked_from": ANCHOR})).await;

    assert_eq!(response["result"]["isError"], false, "{response}");
    assert_eq!(
        recorder.calls.lock().unwrap()[0].page_ids,
        Some(vec![LINKED_OUT.to_owned(), LINKED_IN.to_owned()])
    );
}
