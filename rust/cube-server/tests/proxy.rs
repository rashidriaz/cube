use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    http::{HeaderMap, StatusCode, Uri},
    Router,
};

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

/// Mock Node server: counts hits, answers slowly, echoes what it received.
async fn setup() -> (String, Arc<AtomicUsize>, reqwest::Client) {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = hits.clone();
    let upstream = serve(Router::new().fallback(
        move |uri: Uri, headers: HeaderMap, body: String| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(300)).await;
                let auth = headers
                    .get("authorization")
                    .map_or("", |v| v.to_str().unwrap());
                (
                    StatusCode::CREATED,
                    [("x-upstream", "yes")],
                    format!("{uri}|{auth}|{body}"),
                )
            }
        },
    ))
    .await;
    let front = serve(cube_server::app(&upstream)).await;
    (front, hits, reqwest::Client::new())
}

async fn load_many(
    client: &reqwest::Client,
    front: &str,
    requests: impl Iterator<Item = (String, String)>,
) -> Vec<String> {
    let calls = requests.enumerate().map(|(i, (auth, body))| {
        let req = client
            .post(format!("{front}/cubejs-api/v1/load"))
            .header("authorization", auth)
            .header("x-request-id", i.to_string())
            .body(body);
        async move { req.send().await.unwrap().text().await.unwrap() }
    });
    futures::future::join_all(calls).await
}

#[tokio::test]
async fn identical_loads_share_one_upstream_call_but_nothing_is_cached() {
    let (front, hits, client) = setup().await;
    let same = || std::iter::repeat_n(("t".to_string(), "q".to_string()), 20);

    let bodies = load_many(&client, &front, same()).await;
    assert!(bodies.iter().all(|b| b == "/cubejs-api/v1/load|t|q"));
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    load_many(&client, &front, same()).await;
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn different_token_or_query_is_never_shared() {
    let (front, hits, client) = setup().await;
    let requests = [("a", "q1"), ("b", "q1"), ("a", "q2")];

    let bodies = load_many(
        &client,
        &front,
        requests.iter().map(|(a, b)| (a.to_string(), b.to_string())),
    )
    .await;

    for (body, (auth, query)) in bodies.iter().zip(requests) {
        assert_eq!(body, &format!("/cubejs-api/v1/load|{auth}|{query}"));
    }
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn other_routes_pass_through_uncoalesced() {
    let (front, hits, client) = setup().await;
    let get = || async {
        let res = client
            .get(format!("{front}/cubejs-api/v1/meta?x=1"))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 201);
        assert_eq!(res.headers()["x-upstream"], "yes");
        res.text().await.unwrap()
    };
    let (a, b) = tokio::join!(get(), get());
    assert_eq!(a, "/cubejs-api/v1/meta?x=1||");
    assert_eq!(a, b);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn unreachable_upstream_is_bad_gateway() {
    let front = serve(cube_server::app("http://127.0.0.1:1")).await;
    let client = reqwest::Client::new();
    for path in ["/livez", "/cubejs-api/v1/load"] {
        let res = client.get(format!("{front}{path}")).send().await.unwrap();
        assert_eq!(res.status(), 502);
    }
}
