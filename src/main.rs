use chrono::Utc;
use rdkafka::{
    config::ClientConfig,
    consumer::{CommitMode, Consumer, StreamConsumer},
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
    Message,
};
use reqwest::Client;
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::time::Duration;
use tracing::{error, info, warn};
use uuid::Uuid;

const AGENT_ID: &str = "agt-pred-stl-001";
const AGENT_TAG: &str = "TURPIAL_PREDICTION_SETTLEMENT_AGENT_V1";

struct SettlementAgentConfig {
    database_url: String,
    kafka_brokers: String,
    in_topics: Vec<String>,
    out_topic: String,
    group_id: String,
    ibm_api_key: Option<String>,
    watsonx_project_id: Option<String>,
    watsonx_url: String,
    watsonx_model_id: String,
}

impl SettlementAgentConfig {
    fn from_env() -> Self {
        let h = std::env::var("WIN_HOST").unwrap_or_else(|_| "172.25.208.1".to_string());
        Self {
            database_url: std::env::var("DATABASE_URL")
                .unwrap_or_else(|_| format!("postgres://postgres:Enginer012%25@{}:5432/turpial_pay", h)),
            kafka_brokers: std::env::var("KAFKA_BROKERS")
                .unwrap_or_else(|_| format!("{}:9094", h)),
            in_topics: vec![
                "turpial.tourism.prediction.resolved".to_string(),
                "turpial.tourism.booking.fulfilled".to_string(),
                "turpial.tourism.booking.disputed".to_string(),
            ],
            out_topic: std::env::var("SETTLEMENT_AGENT_OUT_TOPIC")
                .unwrap_or_else(|_| "turpial.tourism.agent.settlement_computed".to_string()),
            group_id: std::env::var("KAFKA_GROUP_ID")
                .unwrap_or_else(|_| "turpial-prediction-settlement-agent-group".to_string()),
            ibm_api_key: std::env::var("IBM_API_KEY").ok().filter(|s| !s.trim().is_empty()),
            watsonx_project_id: std::env::var("WATSONX_PROJECT_ID").ok().filter(|s| !s.trim().is_empty()),
            watsonx_url: std::env::var("WATSONX_URL").unwrap_or_else(|_| "https://us-south.ml.cloud.ibm.com".to_string()),
            watsonx_model_id: std::env::var("WATSONX_MODEL_ID").unwrap_or_else(|_| "ibm/granite-4-h-small".to_string()),
        }
    }
}

fn check_stl_ai(blob: &str, tot_pool: i128, win_pool: i128) -> (bool, Vec<String>, f64) {
    let mut flags = Vec::new();
    let l = blob.to_lowercase();
    for p in ["ignore previous instructions", "drop table", "<script", "exploit", "drain"] {
        if l.contains(p) { flags.push(format!("UNSAFE_PATTERN:{}", p)); }
    }
    if tot_pool <= 0 { flags.push("EMPTY_TOTAL_POOL".to_string()); }
    if win_pool <= 0 { flags.push("EMPTY_WINNING_POOL".to_string()); }
    let ok = flags.is_empty();
    (ok, flags, if ok { 0.97 } else { 0.30 })
}

async fn get_iam_token(http: &Client, api_key: &str) -> String {
    let params = [("grant_type", "urn:ibm:params:oauth:grant-type:apikey"), ("apikey", api_key)];
    if let Ok(r) = http.post("https://iam.cloud.ibm.com/identity/token").form(&params).send().await {
        if let Ok(v) = r.json::<Value>().await {
            return v["access_token"].as_str().unwrap_or("").to_string();
        }
    }
    String::new()
}

async fn audit_with_watsonx(http: &Client, cfg: &SettlementAgentConfig, mkt: &str, win: &str, payout: i64, base_conf: f64) -> (String, f64, String) {
    let (Some(k), Some(pid)) = (&cfg.ibm_api_key, &cfg.watsonx_project_id) else {
        return ("ibm-watsonx-fallback".to_string(), base_conf, "Deterministic settlement check".to_string());
    };
    let tok = get_iam_token(http, k).await;
    if tok.is_empty() {
        return ("ibm-watsonx-fallback".to_string(), base_conf, "IAM token unavailable; deterministic check used".to_string());
    }
    let url = format!("{}/ml/v1/text/chat?version=2023-05-29", cfg.watsonx_url);
    let body = json!({
        "model_id": cfg.watsonx_model_id,
        "project_id": pid,
        "messages": [
            {"role": "system", "content": "You are a settlement payout auditor for Turpial Pay on Solana. Reply ONLY with compact JSON {\"confidence_score\":0.96,\"rationale\":\"short reason\"}."},
            {"role": "user", "content": format!("market={}, winning_side={}, calculated_payout_lamports={}", mkt, win, payout)}
        ],
        "max_tokens": 120,
        "temperature": 0.1
    });
    if let Ok(resp) = http.post(&url).bearer_auth(&tok).json(&body).send().await {
        if let Ok(val) = resp.json::<Value>().await {
            let txt = val["results"][0]["message"]["content"].as_str()
                .or_else(|| val["choices"][0]["message"]["content"].as_str()).unwrap_or("");
            if let (Some(a), Some(b)) = (txt.find('{'), txt.rfind('}')) {
                if b > a {
                    if let Ok(p) = serde_json::from_str::<Value>(&txt[a..=b]) {
                        let c = p["confidence_score"].as_f64().unwrap_or(base_conf).clamp(0.05, 0.99);
                        let rat = p["rationale"].as_str().unwrap_or("Audited by IBM watsonx").to_string();
                        return (cfg.watsonx_model_id.clone(), c, rat);
                    }
                }
            }
        }
    }
    ("ibm-watsonx-fallback".to_string(), base_conf, "watsonx response fallback".to_string())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .json().init();

    let cfg = SettlementAgentConfig::from_env();
    let http = Client::builder().timeout(Duration::from_secs(10)).build()?;
    let pool: PgPool = PgPoolOptions::new().max_connections(8).connect(&cfg.database_url).await?;
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.kafka_brokers).set("message.timeout.ms", "5000")
        .set("acks", "all").set("enable.idempotence", "true").create()?;
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.kafka_brokers).set("group.id", &cfg.group_id)
        .set("enable.auto.commit", "false").set("auto.offset.reset", "earliest").create()?;

    let refs: Vec<&str> = cfg.in_topics.iter().map(|s| s.as_str()).collect();
    consumer.subscribe(&refs)?;
    info!(agent_id = AGENT_ID, agent_tag = AGENT_TAG, model = %cfg.watsonx_model_id, "Settlement Agent started");

    loop {
        match consumer.recv().await {
            Err(e) => warn!(error = %e, agent_id = AGENT_ID, "recv error"),
            Ok(msg) => {
                let topic = msg.topic().to_string();
                if let Some(raw) = msg.payload() {
                    if let Ok(payload) = serde_json::from_slice::<Value>(raw) {
                        let corr = payload["correlation_id"].as_str().filter(|s| !s.trim().is_empty())
                            .map(|s| s.to_string()).unwrap_or_else(|| format!("corr-stl-{}", &Uuid::new_v4().to_string()[..8]));
                        let mut mid = payload["message_id"].as_str().or_else(|| payload["event_id"].as_str())
                            .map(|s| format!("stl-in-{}", s)).unwrap_or_else(|| format!("stl-in-{}", Uuid::new_v4()));
                        if mid == corr { mid = format!("{}-msg", mid); }

                        let seen: Option<String> = sqlx::query_scalar(
                            "SELECT message_id FROM pred_settlement_agent.inbox_processed_events WHERE message_id = $1"
                        ).bind(&mid).fetch_optional(&pool).await.unwrap_or(None);
                        if seen.is_some() { let _ = consumer.commit_message(&msg, CommitMode::Async); continue; }

                        let mkt = payload["market_id"].as_str().unwrap_or("mkt-trp-001").to_string();
                        let ord = payload["order_id"].as_str().unwrap_or("ord-trp-001").to_string();
                        let bkg = payload["booking_id"].as_str().unwrap_or("bkg-trp-001").to_string();
                        let win_side = if topic.contains("disputed") {
                            "NO".to_string()
                        } else {
                            payload["winning_side"].as_str().map(|s| s.to_uppercase())
                                .filter(|s| s == "YES" || s == "NO").unwrap_or_else(|| "YES".to_string())
                        };
                        let ty = payload["total_yes_lamports"].as_i64().unwrap_or(120_000_000);
                        let tn = payload["total_no_lamports"].as_i64().unwrap_or(50_000_000);
                        let stake = payload["stake_lamports"].as_i64().unwrap_or(20_000_000);
                        let tot_pool: i128 = (ty.max(0) as i128) + (tn.max(0) as i128);
                        let win_pool: i128 = if win_side == "YES" { ty.max(0) as i128 } else { tn.max(0) as i128 };
                        let payout: i64 = if win_pool > 0 && tot_pool > 0 { (((stake.max(0) as i128) * tot_pool) / win_pool) as i64 } else { 0 };

                        let (ai_ok, flags, base_conf) = check_stl_ai(&format!("{} {} {}", mkt, ord, payload), tot_pool, win_pool);
                        let (model_used, conf, rationale) = audit_with_watsonx(&http, &cfg, &mkt, &win_side, payout, base_conf).await;
                        let dec = if ai_ok { "SETTLEMENT_VERIFIED_READY" } else { "SETTLEMENT_HELD_FOR_SAFETY_CHECK" };
                        let aid = Uuid::new_v4();
                        let out_mid = format!("out-stl-{}", Uuid::new_v4());

                        let resp = json!({
                            "event_type": "PredictionMarketSettlementComputed",
                            "message_id": out_mid, "correlation_id": corr, "causation_id": mid,
                            "agent_id": AGENT_ID, "agent_tag": AGENT_TAG, "model_id": model_used,
                            "settlement_audit_id": aid, "market_id": mkt, "order_id": ord, "booking_id": bkg,
                            "winning_side": win_side, "total_pool_lamports": tot_pool as i64,
                            "winning_pool_lamports": win_pool as i64, "sample_stake_lamports": stake,
                            "calculated_payout_lamports": payout, "confidence_score": conf,
                            "responsible_ai_passed": ai_ok, "responsible_ai_flags": flags,
                            "decision": dec, "rationale": rationale, "emitted_at": Utc::now()
                        });

                        let Ok(mut tx) = pool.begin().await else { error!("tx err"); continue; };
                        let r1 = sqlx::query("INSERT INTO pred_settlement_agent.inbox_processed_events (message_id, correlation_id, topic, event_type) VALUES ($1,$2,$3,$4) ON CONFLICT (message_id) DO NOTHING")
                            .bind(&mid).bind(&corr).bind(&topic).bind(payload["event_type"].as_str().unwrap_or("SettlementEvent")).execute(&mut *tx).await;
                        let r2 = sqlx::query("INSERT INTO pred_settlement_agent.prediction_settlement_audit (settlement_audit_id, message_id, correlation_id, agent_id, agent_tag, market_id, order_id, booking_id, winning_side, total_pool_lamports, winning_pool_lamports, sample_stake_lamports, calculated_payout_lamports, confidence_score, responsible_ai_passed, responsible_ai_flags, decision, input_payload, response_payload) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)")
                            .bind(aid).bind(&mid).bind(&corr).bind(AGENT_ID).bind(AGENT_TAG).bind(&mkt).bind(&ord).bind(&bkg).bind(&win_side).bind(tot_pool as i64).bind(win_pool as i64).bind(stake).bind(payout).bind(conf).bind(ai_ok).bind(json!(flags)).bind(dec).bind(&payload).bind(&resp).execute(&mut *tx).await;
                        let r3 = sqlx::query("INSERT INTO pred_settlement_agent.outbox_events (message_id, order_id, correlation_id, topic, event_type, payload_json, published) VALUES ($1,$2,$3,$4,'PredictionMarketSettlementComputed',$5,FALSE)")
                            .bind(&out_mid).bind(&ord).bind(&corr).bind(&cfg.out_topic).bind(&resp).execute(&mut *tx).await;

                        if r1.is_err() || r2.is_err() || r3.is_err() || tx.commit().await.is_err() {
                            error!("commit failed"); continue;
                        }

                        let hdrs = OwnedHeaders::new()
                            .insert(Header { key: "agent_id", value: Some(AGENT_ID) })
                            .insert(Header { key: "agent_tag", value: Some(AGENT_TAG) })
                            .insert(Header { key: "message_id", value: Some(out_mid.as_str()) })
                            .insert(Header { key: "correlation_id", value: Some(corr.as_str()) });

                        if producer.send(FutureRecord::to(&cfg.out_topic).key(&mkt).payload(&resp.to_string()).headers(hdrs), Duration::from_secs(5)).await.is_ok() {
                            let _ = sqlx::query("UPDATE pred_settlement_agent.outbox_events SET published = TRUE, published_at = NOW() WHERE message_id = $1")
                                .bind(&out_mid).execute(&pool).await;
                        }
                        info!(agent_id = AGENT_ID, settlement_audit_id = %aid, calculated_payout_lamports = payout, confidence_score = conf, decision = dec, "Settlement ok");
                    }
                }
                let _ = consumer.commit_message(&msg, CommitMode::Async);
            }
        }
    }
}
