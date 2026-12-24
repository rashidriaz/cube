use std::env;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listen = env::var("CUBE_SERVER_LISTEN").unwrap_or_else(|_| "0.0.0.0:4001".into());
    let upstream =
        env::var("CUBE_SERVER_UPSTREAM").unwrap_or_else(|_| "http://127.0.0.1:4000".into());

    let listener = tokio::net::TcpListener::bind(&listen).await?;
    println!("cube-server listening on {listen}, upstream {upstream}");
    axum::serve(listener, cube_server::app(&upstream))
        .with_graceful_shutdown(shutdown())
        .await
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
