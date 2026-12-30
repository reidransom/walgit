//! Ordinary buffered pushes may fall back only before delivery. Guarded
//! discovery and writes must reach the broker or fail.
mod harness;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::middleware::{Next, from_fn};
use axum::response::{IntoResponse, Redirect, Response};
use harness::{Server, TestRepo, git_in};
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, OnceCell};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn require_empty_authenticates_both_hops_and_preserves_principal() -> anyhow::Result<()> {
    let token = |principal: &str, value: &str| walgit_config::StaticToken {
        principal: principal.into(),
        token: value.into(),
        token_env: None,
        write: true,
        admin: false,
    };
    let writer = Server::start_with_tweak(|cfg| {
        cfg.server.auth.mode = walgit_config::AuthMode::Token;
        cfg.server.auth.tokens = vec![token("proxy", "hop")];
        cfg.server.auth.trusted_forwarders = vec!["proxy".into()];
    })
    .await?;
    writer
        .state
        .registry
        .create(
            &walgit_git::RepoId::new("o", "auth")?,
            walgit_git::ObjectFormat::Sha1,
        )
        .await?;
    let front = Server::start_with_tweak(|cfg| {
        cfg.server.auth.mode = walgit_config::AuthMode::Token;
        cfg.server.auth.tokens = vec![token("developer", "client")];
        cfg.wal.push_broker_url = Some(writer.base_url.clone());
        cfg.wal.push_broker_token = Some("hop".into());
    })
    .await?;
    let src = TestRepo::synthetic(1, 1)?;
    git_in(
        &src,
        &[
            "-c",
            "http.extraHeader=Authorization: Bearer client",
            "push",
            "--atomic",
            "-o",
            "walgit.require-empty=1",
            &format!("{}/require-empty", front.repo_url("o", "auth")),
            "main",
        ],
    )?;
    let log = writer.read_log("o", "auth").await?;
    let [entry] = log.as_slice() else {
        anyhow::bail!("expected one broker publication");
    };
    assert_eq!(
        entry.meta.get("principal").map(String::as_str),
        Some("developer")
    );
    Ok(())
}

/// Model a previous writer: only the ordinary POST exists, and its stock
/// receive-pack accepts arbitrary push options without enforcing them.
async fn old_writer(req: Request, bare: &std::path::Path) -> anyhow::Result<Response> {
    if !req.uri().path().ends_with(".git/git-receive-pack") {
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    let packet = to_bytes(req.into_body(), 65536).await?;
    let mut child = tokio::process::Command::new("git")
        .current_dir(bare)
        .args(["receive-pack", "--stateless-rpc", "."])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&packet).await?;
    }
    let output = child.wait_with_output().await?;
    anyhow::ensure!(output.status.success(), "stock receive-pack failed");
    Ok((
        [(header::CONTENT_TYPE, "application/x-git-receive-pack-result")],
        output.stdout,
    )
        .into_response())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn require_empty_broker_downgrade_redirect_and_lost_ack_never_replay() -> anyhow::Result<()> {
    let writer = Server::start_with_tweak(|_| {}).await?;
    let bare = Arc::new(tempfile::tempdir()?);
    git_in(bare.path(), &["init", "-q", "--bare"])?;
    git_in(bare.path(), &["config", "receive.advertisePushOptions", "true"])?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::new(OnceCell::new());
    let faults = {
        let seen = seen.clone();
        let bare = bare.clone();
        let captured = captured.clone();
        move |req: Request, next: Next| {
            let seen = seen.clone();
            let bare = bare.clone();
            let captured = captured.clone();
            async move {
                let post = req.method() == Method::POST;
                let path = req.uri().path();
                seen.lock().await.push(format!("{} {}", req.method(), req.uri()));
                if path.starts_with("/o/redirect-get.git/")
                    || (post && path.starts_with("/o/redirect-post.git/"))
                {
                    return Redirect::temporary(if post {
                        "/o/old.git/git-receive-pack"
                    } else {
                        "/o/old.git/info/refs?service=git-receive-pack"
                    })
                    .into_response();
                }
                if post && path.starts_with("/o/downgrade.git/") {
                    let (parts, body) = req.into_parts();
                    let bytes = to_bytes(body, 65536).await.unwrap();
                    captured.set(bytes.clone()).unwrap();
                    return old_writer(Request::from_parts(parts, Body::from(bytes)), bare.path())
                        .await
                        .unwrap();
                }
                if path.starts_with("/o/old.git/") && (post || path.contains("/require-empty/")) {
                    return old_writer(req, bare.path()).await.unwrap();
                }
                if post && path.starts_with("/o/lost.git/") {
                    // Consume the real writer's final report (CAS committed)
                    // before severing the response stream to the frontend.
                    let response = next.run(req).await;
                    let _ = to_bytes(response.into_body(), 65536).await.unwrap();
                    return Response::new(Body::from_stream(futures::stream::once(async {
                        Err::<Bytes, _>(std::io::Error::other("lost acknowledgement"))
                    })));
                }
                next.run(req).await
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let broker = format!("http://{}", listener.local_addr()?);
    let app = walgit_server::router(writer.state.clone()).layer(from_fn(faults));
    let task = tokio::spawn(async move { axum::serve(listener, app).await });
    // Separate stores make an accidental local replay observable even if the
    // broker already committed the identical transaction.
    let front =
        Server::start_with_tweak(|cfg| cfg.wal.push_broker_url = Some(broker.clone())).await?;
    let src = TestRepo::synthetic(2, 1)?;
    git_in(&src, &["branch", "topic", "HEAD~"])?;
    let push = |url: &str| {
        git_in(
            &src,
            &[
                "push",
                "--atomic",
                "-o",
                "walgit.require-empty=1",
                url,
                "main",
                "topic",
            ],
        )
    };
    for repo in ["old", "redirect-get", "downgrade", "redirect-post", "lost"] {
        writer.put_repo("o", repo).await?;
        front.put_repo("o", repo).await?;
        let url = format!("{}/require-empty", front.repo_url("o", repo));
        assert!(push(&url).is_err(), "{repo} unexpectedly succeeded");
        let mut expected = vec![format!(
            "GET /o/{repo}.git/require-empty/info/refs?service=git-receive-pack"
        )];
        if !matches!(repo, "old" | "redirect-get") {
            expected.push(format!("POST /o/{repo}.git/require-empty/git-receive-pack"));
        }
        assert_eq!(std::mem::take(&mut *seen.lock().await), expected);
        assert!(front.read_log("o", repo).await?.is_empty());
        assert!(front.ls_remote("o", repo).await?.is_empty());
        let refs = writer.ls_remote("o", repo).await?;
        let history = writer.read_log("o", repo).await?;
        if repo == "lost" {
            assert_eq!(history.len(), 1);
            assert!(refs.contains("refs/heads/main") && refs.contains("refs/heads/topic"));
        } else {
            assert!(history.is_empty() && refs.is_empty());
        }
    }
    assert!(git_in(bare.path(), &["for-each-ref"])?.is_empty());
    // The same option on the old writer's ordinary route really would commit.
    push(&format!("{broker}/o/old.git"))?;
    assert_eq!(
        git_in(bare.path(), &["rev-parse", "refs/heads/main"])?,
        git_in(&src, &["rev-parse", "main"])?
    );

    // With the broker offline, even a buffered, valid POST cannot fall back.
    task.abort();
    let _ = task.await;
    let guarded = format!("{}/require-empty", front.repo_url("o", "downgrade"));
    let client = reqwest::Client::new();
    let advert = client
        .get(format!("{guarded}/info/refs?service=git-receive-pack"))
        .send()
        .await?;
    assert_eq!(advert.status(), 503);
    assert!(!advert.text().await?.contains("walgit-require-empty"));
    for forwarded in [false, true] {
        let mut request = client
            .post(format!("{guarded}/git-receive-pack"))
            .header(header::CONTENT_TYPE, "application/x-git-receive-pack-request")
            .body(captured.get().unwrap().clone());
        if forwarded {
            request = request.header("x-walgit-forwarded", "1");
        }
        let response = request.send().await?;
        assert!(response.status().is_server_error());
    }
    assert!(front.read_log("o", "downgrade").await?.is_empty());
    assert!(front.ls_remote("o", "downgrade").await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ambiguous_delivery_and_gateway_responses_never_publish_locally() -> anyhow::Result<()> {
    let writer = Server::start().await?;
    writer.put_repo("o", "forward").await?;
    let source = TestRepo::synthetic(1, 1)?;
    git_in(
        &source,
        &["push", "-q", &writer.repo_url("o", "forward"), "main"],
    )?;
    let tip = git_in(&source, &["rev-parse", "HEAD"])?;
    let initial_log = writer.read_log("o", "forward").await?;
    for (name, reply, expected) in [
        ("lost", "", 502),
        (
            "gateway",
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            503,
        ),
        (
            "redirect",
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:1/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            307,
        ),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let broker = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let mut received = Vec::new();
            loop {
                received.push(stream.read_u8().await?);
                // The forwarding stream uses HTTP/1 chunked transfer. Wait for
                // the entire body before dropping or rejecting the response.
                if received.ends_with(b"\r\n0\r\n\r\n") {
                    break;
                }
                anyhow::ensure!(received.len() < 16384, "unexpected forwarding body");
            }
            stream.write_all(reply.as_bytes()).await?;
            stream.shutdown().await?;
            Ok::<_, anyhow::Error>(received)
        });
        let front = writer
            .start_sibling_with(|cfg| {
                cfg.wal.push_broker_url = Some(format!("http://{address}"));
            })
            .await?;
        let command = format!(
            "{} {} refs/heads/{name}\0report-status\n",
            "0".repeat(40),
            tip.trim()
        );
        let body = format!("{:04x}{command}0000", command.len() + 4);
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            reqwest::Client::new()
                .post(format!(
                    "{}/git-receive-pack",
                    front.repo_url("o", "forward")
                ))
                .header("content-type", "application/x-git-receive-pack-request")
                .body(body)
                .send(),
        )
        .await??;
        assert_eq!(response.status().as_u16(), expected);
        let received = broker.await??;
        assert!(String::from_utf8_lossy(&received).contains(&format!("refs/heads/{name}")));
        assert_eq!(writer.read_log("o", "forward").await?, initial_log);
        assert!(
            !writer
                .ls_remote("o", "forward")
                .await?
                .contains(&format!("refs/heads/{name}"))
        );
    }
    Ok(())
}
