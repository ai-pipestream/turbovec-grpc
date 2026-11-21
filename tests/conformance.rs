//! Contract tests between the in-process `turbovec` API and its gRPC facade.
//!
//! The facade is allowed to add network failure semantics, but a successful
//! create/add/search sequence must keep the local engine's score bits and
//! winning rows. The same corpus is checked through a direct index, one gRPC
//! node, a one-shard coordinator, and a coordinator after an encoded-row split.

use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};
use turbovec::{SearchOptions, TurboQuantIndex};
use turbovec_grpc::proto::coordinator_client::CoordinatorClient;
use turbovec_grpc::proto::turbo_vec_client::TurboVecClient;
use turbovec_grpc::proto::{
    AddRequest, CollectionSearchRequest, CreateIndexRequest, IndexKind, SearchRequest,
    SetCalibrationRequest, ShardRef, SplitRequest,
};
use turbovec_grpc::{CoordinatorService, IndexStore, NodeTable, ShardConfig, TurboVecService};

const DIM: usize = 64;
const SMALL_ROWS: usize = 257;
const SMALL_K: usize = 17;
/// Exceeds `turbovec`'s 32,768-row bit-plane threshold so hosts with plane
/// kernels exercise both exact `SearchOptions::with_exhaustive(true)` on nodes
/// and multi-bit `StreamSearch` slicing on the coordinator.
const PLANES_CONFORMANCE_ROWS: usize = 32_773;
const PLANES_CONFORMANCE_K: usize = 100;
const ADD_FRAME_ROWS: usize = 4_096;

type Ranking = Vec<(u32, u64)>;

/// Parameters for one end-to-end conformance scenario across direct `turbovec`,
/// a single gRPC node, a one-shard coordinator, and a split coordinator.
struct ConformanceSpec<'a> {
    bit_width: usize,
    rows: usize,
    k: usize,
    query_count: usize,
    split_first_rows: usize,
    allowlist: &'a [u64],
}

struct Lcg(u32);

impl Lcg {
    fn next_f32(&mut self) -> f32 {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        ((self.0 >> 8) as f32 / 8_388_608.0) - 1.0
    }

    fn vectors(&mut self, rows: usize) -> Vec<f32> {
        (0..rows * DIM).map(|_| self.next_f32()).collect()
    }
}

async fn connect(address: &str) -> Channel {
    Endpoint::from_shared(address.to_string())
        .unwrap()
        .connect()
        .await
        .expect("server accepted the connection")
}

async fn start_node() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = TurboVecService::new(IndexStore::new());
    let compatibility = service.clone().into_server();
    let query = service.clone().into_query_server();
    let admin = service.into_admin_server();
    tokio::spawn(async move {
        Server::builder()
            .add_service(compatibility)
            .add_service(query)
            .add_service(admin)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    format!("http://{address}")
}

async fn node_client(address: &str) -> TurboVecClient<Channel> {
    TurboVecClient::new(connect(address).await)
}

async fn start_coordinator(table: NodeTable) -> CoordinatorClient<Channel> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = CoordinatorService::new(table).into_server();
    tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    CoordinatorClient::new(connect(&format!("http://{address}")).await)
}

fn fit_pair(bit_width: usize) -> (Vec<f32>, Vec<f32>) {
    let sample = Lcg(7).vectors(turbovec::MIN_CALIBRATION_ROWS.max(512));
    let mut fitted = TurboQuantIndex::new(DIM, bit_width).unwrap();
    fitted.calibrate_2d(&sample, DIM).unwrap();
    (
        fitted.tqplus_shift().to_vec(),
        fitted.tqplus_scale().to_vec(),
    )
}

fn direct_rankings(
    spec: &ConformanceSpec<'_>,
    corpus: &[f32],
    queries: &[f32],
    pair: &(Vec<f32>, Vec<f32>),
    allowlist: &[u64],
) -> Vec<Ranking> {
    let mut index = TurboQuantIndex::from_parts(
        Some(DIM),
        spec.bit_width,
        0,
        Vec::new(),
        Vec::new(),
        pair.0.clone(),
        pair.1.clone(),
    )
    .unwrap();
    index.add(corpus);
    let mask = (!allowlist.is_empty()).then(|| {
        let mut mask = vec![false; spec.rows];
        for &slot in allowlist {
            mask[slot as usize] = true;
        }
        mask
    });
    let mut options = SearchOptions::new().with_exhaustive(true);
    if let Some(mask) = mask.as_deref() {
        options = options.with_mask(mask);
    }
    let results = index.search_with_options(queries, spec.k, options);
    (0..results.nq)
        .map(|query| {
            results
                .scores_for_query(query)
                .iter()
                .zip(results.indices_for_query(query))
                .map(|(score, slot)| (score.to_bits(), *slot as u64))
                .collect()
        })
        .collect()
}

async fn node_rankings(
    client: &mut TurboVecClient<Channel>,
    index_id: &str,
    queries: &[f32],
    k: usize,
    allowlist: &[u64],
) -> Vec<Ranking> {
    client
        .search(SearchRequest {
            index_id: index_id.to_string(),
            queries: queries.to_vec(),
            k: k as u32,
            allowlist: allowlist.to_vec(),
        })
        .await
        .unwrap()
        .into_inner()
        .results
        .into_iter()
        .map(|result| {
            result
                .scores
                .iter()
                .zip(result.ids)
                .map(|(score, slot)| (score.to_bits(), slot))
                .collect()
        })
        .collect()
}

async fn collection_rankings(
    client: &mut CoordinatorClient<Channel>,
    queries: &[f32],
    k: usize,
) -> Vec<Ranking> {
    client
        .search(CollectionSearchRequest {
            queries: queries.to_vec(),
            k: k as u32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .results
        .into_iter()
        .map(|result| {
            result
                .neighbours
                .into_iter()
                .map(|hit| (hit.score.to_bits(), hit.label.unwrap_or(hit.slot)))
                .collect()
        })
        .collect()
}

fn assert_equivalent(expected: &[Ranking], actual: &[Ranking], surface: &str) {
    assert_eq!(expected.len(), actual.len(), "{surface}: query count");
    for (query, (expected, actual)) in expected.iter().zip(actual).enumerate() {
        assert_eq!(
            expected.iter().map(|entry| entry.0).collect::<Vec<_>>(),
            actual.iter().map(|entry| entry.0).collect::<Vec<_>>(),
            "{surface}: query {query} score bits"
        );
        let mut expected_rows = expected.iter().map(|entry| entry.1).collect::<Vec<_>>();
        let mut actual_rows = actual.iter().map(|entry| entry.1).collect::<Vec<_>>();
        expected_rows.sort_unstable();
        actual_rows.sort_unstable();
        assert_eq!(
            expected_rows, actual_rows,
            "{surface}: query {query} winning rows"
        );
    }
}

async fn assert_surface_conformance(spec: &ConformanceSpec<'_>) {
    let corpus = Lcg(99).vectors(spec.rows);
    let queries = Lcg(4_242).vectors(spec.query_count);
    let pair = fit_pair(spec.bit_width);
    let expected = direct_rankings(spec, &corpus, &queries, &pair, &[]);

    let nodes = [start_node().await, start_node().await];
    let mut node = node_client(&nodes[0]).await;
    let index_id = node
        .create_index(CreateIndexRequest {
            dim: DIM as u32,
            bit_width: spec.bit_width as u32,
            kind: IndexKind::Positional as i32,
            lazy: false,
        })
        .await
        .unwrap()
        .into_inner()
        .index_id;
    node.set_calibration(SetCalibrationRequest {
        index_id: index_id.clone(),
        tqplus_shift: pair.0.clone(),
        tqplus_scale: pair.1.clone(),
    })
    .await
    .unwrap();
    let frames: Vec<AddRequest> = corpus
        .chunks(ADD_FRAME_ROWS * DIM)
        .map(|chunk| AddRequest {
            index_id: index_id.clone(),
            dim: DIM as u32,
            vectors: chunk.to_vec(),
            ids: Vec::new(),
            ..Default::default()
        })
        .collect();
    node.add(tokio_stream::iter(frames)).await.unwrap();

    assert_equivalent(
        &expected,
        &node_rankings(&mut node, &index_id, &queries, spec.k, &[]).await,
        "one gRPC node",
    );
    if !spec.allowlist.is_empty() {
        let expected_filtered = direct_rankings(spec, &corpus, &queries, &pair, spec.allowlist);
        assert_equivalent(
            &expected_filtered,
            &node_rankings(&mut node, &index_id, &queries, spec.k, spec.allowlist).await,
            "one gRPC node with an allowlist",
        );
    }

    let table = NodeTable::new(vec![ShardConfig::with_index(&nodes[0], &index_id)]);
    let mut coordinator = start_coordinator(table).await;
    assert_equivalent(
        &expected,
        &collection_rankings(&mut coordinator, &queries, spec.k).await,
        "one-shard coordinator",
    );

    coordinator
        .split(SplitRequest {
            source: Some(ShardRef {
                address: nodes[0].clone(),
                index_id,
            }),
            targets: nodes.to_vec(),
            row_counts: vec![
                spec.split_first_rows as u64,
                (spec.rows - spec.split_first_rows) as u64,
            ],
        })
        .await
        .unwrap();
    assert_equivalent(
        &expected,
        &collection_rankings(&mut coordinator, &queries, spec.k).await,
        "two-shard coordinator",
    );
}

#[tokio::test]
async fn local_node_and_sharded_coordinator_share_one_search_contract() {
    assert_surface_conformance(&ConformanceSpec {
        bit_width: 4,
        rows: SMALL_ROWS,
        k: SMALL_K,
        query_count: 5,
        split_first_rows: 103,
        allowlist: &[1, 3, 8, 13, 21, 34, 55, 89, 144, 233],
    })
    .await;
}

#[tokio::test]
async fn planes_threshold_node_and_coordinator_share_exact_contract() {
    let allowlist: Vec<u64> = (0..200).map(|step| step * 163).collect();
    for bit_width in [4, 2] {
        assert_surface_conformance(&ConformanceSpec {
            bit_width,
            rows: PLANES_CONFORMANCE_ROWS,
            k: PLANES_CONFORMANCE_K,
            query_count: 3,
            split_first_rows: 16_500,
            allowlist: &allowlist,
        })
        .await;
    }
}
