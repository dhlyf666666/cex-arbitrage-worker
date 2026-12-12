use super::*;
use crate::execution::live::UpdateCredentialsPayload;
use tokio::net::TcpListener;
use tokio::time::{advance, pause};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::{accept_async, accept_hdr_async};

/// 本地回环测试使用固定占位凭证和独立目录。
fn test_feed() -> Arc<AstralxFeed> {
    let vault = CredentialVault::default();
    vault.update(UpdateCredentialsPayload {
        astralx_key: Some("test-placeholder".into()),
        ..Default::default()
    });
    Arc::new(AstralxFeed::new(
        MarketStore::new(),
        Some(vault),
        Some(InstrumentCatalog::new()),
    ))
}

/// 为单次本地握手构造现货通道，跨代复用传入的行情状态。
fn spot_channel(listener: &TcpListener, feed: Arc<AstralxFeed>) -> AstralxChannel {
    AstralxChannel {
        feed,
        instrument: InstrumentType::Spot,
        symbols: vec!["BTC/USDT".into()],
        url: format!("ws://{}/", listener.local_addr().unwrap()),
        backoff: INITIAL_BACKOFF,
    }
}

/// 现货收到 429 后，重建的永续任务仍必须等到服务端指定的重试时间。
#[tokio::test]
async fn cooldown_survives_task_replacement_and_applies_to_both_markets() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let feed = test_feed();
    let mut spot = spot_channel(&listener, feed.clone());
    let url = spot.url.clone();
    let reject = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let result = accept_hdr_async(tcp, |_: &Request, _: Response| {
            let response = Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .header("Retry-After", "120")
                .body(None)
                .unwrap();
            Err(response)
        })
        .await;
        assert!(result.is_err());
    };
    let (result, ()) = tokio::join!(spot.run_session(), reject);
    assert!(result.unwrap_err().to_string().contains("429"));
    drop(spot);
    pause();
    let next = *feed.next_handshake.lock().await;
    assert!(next.duration_since(Instant::now()) >= Duration::from_secs(119));
    let retry = feed.connect(&url, InstrumentType::Perp);
    tokio::pin!(retry);
    assert!(timeout(Duration::from_secs(100), &mut retry).await.is_err());
    assert!(timeout(Duration::from_secs(1), listener.accept())
        .await
        .is_err());
    advance(next.duration_since(Instant::now())).await;
    tokio::time::resume();
    let accept = async {
        let (tcp, _) = listener.accept().await.unwrap();
        accept_async(tcp).await.unwrap()
    };
    let (result, _ws) = tokio::join!(retry, accept);
    assert!(result.is_ok());
}

/// 缺失、过短和非法的重试时间沿用本地退避，HTTP 日期也可延长冷却。
#[test]
fn retry_after_respects_the_local_minimum() {
    for value in [
        None,
        Some("1"),
        Some("invalid"),
        Some("18446744073709551615"),
    ] {
        let wait = rate_limit_cooldown(value);
        assert!((75..=90).contains(&wait.as_secs()));
    }
    let future = Utc::now() + chrono::Duration::seconds(180);
    let date = future.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
    assert!(rate_limit_cooldown(Some(&date)) >= Duration::from_secs(178));
}

/// 收到通用关闭帧时保留原币对，重连后只回心跳也必须触发盘口超时。
#[tokio::test]
async fn close_does_not_delist_and_pong_does_not_keep_depth_alive() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut spot = spot_channel(&listener, test_feed());
    let close = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.close(None).await.unwrap();
    };
    let (result, ()) = tokio::join!(spot.run_session(), close);
    assert!(result.is_err());
    assert_eq!(spot.symbols, ["BTC/USDT"]);

    let mut session = tokio::spawn(async move { spot.run_session().await });
    let (tcp, _) = listener.accept().await.unwrap();
    let mut ws = accept_async(tcp).await.unwrap();
    ws.next().await.unwrap().unwrap();
    let ack = json!({"event":"sub","id":"depth_BTCUSDT","code":0});
    ws.send(Message::Text(ack.to_string())).await.unwrap();
    ws.send(Message::Text(json!({"ping":123}).to_string()))
        .await
        .unwrap();
    let reply = ws.next().await.unwrap().unwrap();
    assert_eq!(reply, Message::Text(json!({"pong":123}).to_string()));
    pause();
    advance(DEPTH_TIMEOUT + PING_INTERVAL).await;
    let result = timeout(PING_INTERVAL, &mut session).await.unwrap().unwrap();
    assert!(result.unwrap_err().to_string().contains("盘口持续未刷新"));
}

/// 重连后第一笔深度必须替换旧时间和买一，不能按迟到的深档数据回填。
#[tokio::test]
async fn new_session_replaces_old_top_of_book() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let feed = test_feed();
    for (bid, count) in [(100, 2), (101, 1)] {
        let mut spot = spot_channel(&listener, feed.clone());
        let publish = async {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(tcp).await.unwrap();
            ws.next().await.unwrap().unwrap();
            let depth = json!({
                "topic":"depth_full","symbol":"BTCUSDT",
                "data":{"b":[[bid,1]],"a":[[105,2]],"t":bid}
            });
            for _ in 0..count {
                ws.send(Message::Text(depth.to_string())).await.unwrap();
            }
            ws.close(None).await.unwrap();
        };
        let (result, ()) = tokio::join!(spot.run_session(), publish);
        assert!(result.is_err());
    }
    let book = feed
        .store
        .get_book(ExchangeId::Astralx, "BTC/USDT", InstrumentType::Spot)
        .unwrap();
    assert_eq!(book.sequence, 3);
    assert_eq!(book.timestamp_ms, 101);
    assert_eq!(book.bids[0].price, Decimal::from(101));
}

/// 迟到的其他订阅错误不能让当前币对被标为未上架。
#[test]
fn invalid_symbol_is_scoped_to_the_subscription() {
    let inspect = |text| inspect_sub_ack_frame(text, "depth_BTCUSDT", "BTCUSDT");
    assert_eq!(
        inspect(r#"{"code":500015}"#),
        Some(Subscription::UnidentifiedRejection)
    );
    assert_eq!(inspect(r#"{"topic":"feeRate","code":500015}"#), None);
    assert_eq!(inspect(r#"{"id":"depth_ETHUSDT","code":500015}"#), None);
    assert_eq!(inspect(r#"{"symbol":"ETHUSDT","code":"500015"}"#), None);
    assert_eq!(inspect(r#"{"id":"fundRate_BTCUSDT","code":500015}"#), None);
    assert_eq!(
        inspect(r#"{"id":"depth_BTCUSDT","code":500015}"#),
        Some(Subscription::Rejected)
    );
}

/// 在真实重连循环中验证 500015 只移除明确拒绝的现货币对，其余订阅能够继续接收新盘口。
#[tokio::test]
async fn confirmed_rejection_keeps_remaining_pairs_and_other_market() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let feed = test_feed();
    let mut cfg = crate::config::SystemConfig::default().exchanges.astralx;
    cfg.spot_ws_url = format!("ws://{}/", listener.local_addr().unwrap());
    let (stop, shutdown) = watch::channel(false);
    let task = tokio::spawn(run_astralx_feed(
        cfg,
        vec!["ABC/USDT".into(), "BTC/USDT".into()],
        InstrumentType::Spot,
        feed.clone(),
        shutdown,
    ));

    let serve = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        let request = ws.next().await.unwrap().unwrap();
        assert!(request.to_text().unwrap().contains("depth_ABCUSDT"));
        let rejection = json!({"id":"depth_ABCUSDT","code":"500015"});
        ws.send(Message::Text(rejection.to_string())).await.unwrap();

        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        let request = ws.next().await.unwrap().unwrap();
        assert!(request.to_text().unwrap().contains("depth_BTCUSDT"));
        let depth =
            json!({"topic":"depth_full","symbol":"BTCUSDT","data":{"b":[[100,1]],"a":[[105,2]]}});
        ws.send(Message::Text(depth.to_string())).await.unwrap();
        ws.send(Message::Text(json!({"ping":456}).to_string()))
            .await
            .unwrap();
        let reply = ws.next().await.unwrap().unwrap();
        assert_eq!(reply, Message::Text(json!({"pong":456}).to_string()));
    };
    timeout(HANDSHAKE_TIMEOUT, serve).await.unwrap();
    stop.send(true).unwrap();
    timeout(PING_INTERVAL, task).await.unwrap().unwrap();
    let catalog = feed.catalog.as_ref().unwrap();
    let ex = ExchangeId::Astralx;
    assert!(!catalog.is_pair_listed(ex, "ABC/USDT", InstrumentType::Spot));
    assert!(catalog.is_pair_listed(ex, "ABC/USDT", InstrumentType::Perp));
    assert!(feed
        .store
        .has_fresh_live_book(ex, "BTC/USDT", InstrumentType::Spot, 12_000));
}
