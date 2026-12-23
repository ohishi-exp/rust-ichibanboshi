//! Supabase (勤怠スキーマ `kintai.*`) に書く 2 本の口 (Refs #322)。
//!
//! - `POST /api/kintai/timecard` — 打刻の差分の日だけを反映する (元は Cloud Run 版の `kintai_timecard::receive`)
//! - `POST /api/kintai/wage-snapshot` — 賃金確定値の 1 か月ぶんを置き換え保存する (元は `wage_snapshot::put_wage_snapshot`)
//! - `POST /api/dtako/autoload` — csvdata.zip を社内 CakePHP の取り込み口へ中継する (認可の後は [`crate::cakephp`])
//! - `POST /api/dtako/cars` — 車両マスタ (`dtako_cars`) を theearth の CSV で入れ替えさせる
//! - `POST /api/dtako/autoload-pending` — zip を付けずに取り込み口を叩き、そこに残っている CSV を取り込ませる
//!
//! 検査の順は **認可 → 入力 → テナント → DB**:
//! `X-Kintai-Write-Token` を Secrets Store の `KINTAI_WRITE_TOKEN` と照合 (無い・違う = 403、binding が無い・読めない = 503) →
//! 本文 (axum の `Json` と同じ 415 / 413 / 400 / 422 と、元の 400) → binding (503) → テナント ([`Tenants`]、503 / 許可外は 403) →
//! connect (502) → `kintai_pg` (1 transaction) → 応答 (200、元と同じ JSON)。
//!
//! - 入力の検査・応答・認可の判定は kintai-logic (`timecard_write`・`wage_write`・`write_auth`)、DB との往復は kintai-pg
//! - **テナントは既定が設定 pin。`X-Tenant-ID` は読まない** (元の timecard は `X-Tenant-ID` を読み pin と食い違えば 403・
//!   無ければ 400 だった。Worker では pin と、呼び手が `X-Kintai-Tenant-Id` で名指しした許可リストの中だけで決める)。
//!   autoload は社内 CakePHP なので既定テナントでしか呼べない (関門は lib.rs の fetch)
//! - 502 の本文は元の文言の頭 + kit の `kind`。DB の message・接続先は出さない

use alc_worker_db::kind;
use kintai_logic::common::{db_fail, Fail};
use kintai_logic::write_auth::{authorize, WRITE_TOKEN_BINDING, WRITE_TOKEN_HEADER};
use kintai_logic::{timecard_write, wage_write};
use kintai_pg::ApplyError;
use worker::{Env, Request};

use crate::probe::Write;
use crate::reads::{open_db, Tenants};

/// 口ごとに書いて応答の JSON を返す。
pub(crate) async fn serve(
    write: Write,
    req: &mut Request,
    env: &Env,
    tenants: &Tenants,
) -> Result<serde_json::Value, Fail> {
    let token = req.headers().get(WRITE_TOKEN_HEADER).ok().flatten();
    authorize(load_token(env).await.as_deref(), token.as_deref())?;
    match write {
        Write::Timecard => {
            let (content_type, body) = read_body(req).await?;
            timecard(content_type.as_deref(), &body, env, tenants).await
        }
        Write::WageSnapshot => {
            let (content_type, body) = read_body(req).await?;
            wage_snapshot(content_type.as_deref(), &body, env, tenants).await
        }
        // 本文は zip (JSON ではない)。入力の検査と段取りは CakePHP の中継の側
        Write::DtakoAutoload => crate::cakephp::autoload(req, env).await,
        // 本文も Query も読まない (取り込み口に残っている CSV を取り込む)
        Write::DtakoAutoloadPending => crate::cakephp::autoload_pending(env).await,
        // 本文は JSON (`{"ids":[…]}`)。検査は CakePHP の中継の側
        Write::DtakoMakecsv => crate::cakephp::makecsv(req, env).await,
        Write::DtakoCars => crate::cakephp::dtako_cars(req, env).await,
    }
}

/// 本文の Content-Type とバイト列。読めない (途中で切れた等) のは axum の `Failed to buffer the request body` (400) と同じ扱い。
pub(crate) async fn read_body(req: &mut Request) -> Result<(Option<String>, Vec<u8>), Fail> {
    let content_type = req.headers().get("content-type").ok().flatten();
    let body = req
        .bytes()
        .await
        .map_err(|_| Fail::new(400, "Failed to buffer the request body"))?;
    Ok((content_type, body))
}

/// 共有 secret を読む。binding が無い・secret が未投入は `None` (中身はどこにも出さない)。
pub(crate) async fn load_token(env: &Env) -> Option<String> {
    let store = env.secret_store(WRITE_TOKEN_BINDING).ok()?;
    store.get().await.ok().flatten()
}

async fn timecard(
    content_type: Option<&str>,
    body: &[u8],
    env: &Env,
    tenants: &Tenants,
) -> Result<serde_json::Value, Fail> {
    use timecard_write::{batch_respond, parse_batch, DB_WHAT};
    let batch = parse_batch(content_type, body)?;
    let (mut pg, tenancy) = open_db(env, tenants, DB_WHAT, true).await?;
    let tenant = tenancy.tenant;
    let result = kintai_pg::apply_timecard_batch(&mut pg, tenant, &batch)
        .await
        .map_err(|e| match e {
            // 元の `KintaiPushError::NotConfigured` (503)。月は先に検査済みなので通常は起きない
            ApplyError::BadMonth(m) => Fail::new(503, m),
            ApplyError::Db(e) => db_fail(DB_WHAT, &kind(&e)),
        })?;
    Ok(batch_respond(&result))
}

async fn wage_snapshot(
    content_type: Option<&str>,
    body: &[u8],
    env: &Env,
    tenants: &Tenants,
) -> Result<serde_json::Value, Fail> {
    use wage_write::{parse_snapshot, DB_WHAT};
    let (valid, synced_at) = parse_snapshot(content_type, body)?;
    let (mut pg, tenancy) = open_db(env, tenants, DB_WHAT, true).await?;
    let tenant = tenancy.tenant;
    kintai_pg::put_wage_snapshot(&mut pg, tenant, valid, synced_at)
        .await
        .map_err(|e| db_fail(DB_WHAT, &kind(&e)))
}
