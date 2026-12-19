//! `POST /api/uriage/jisha?month=YYYY-MM` — 自社の車の運行 (uriage-logic の `jisha`) を SQL Server から読み、R2 に置く。
//!
//! 検査の順は **認可 (403 / 503) → Query・month (400) → binding (503 `binding:<名前>`) → I/O**。SQL Server の失敗 = 502
//! `sqlserver:<段>:<種類>`、R2 の失敗 = 502 `r2:<段>` (前の物は残る)。D1 は使わない。

use std::collections::HashMap;

use uriage_logic::jisha::{jisha_ndjson, jisha_response, JishaQuery};
use uriage_logic::recalc::{timestamp, R2_BINDING};
use uriage_logic::routes::Reply;
use worker::{Date, Env, Request};

use crate::recalc::{authorize_request, put_gz};
use crate::sql;
use crate::{parse_query, query_string};

pub(crate) async fn serve(req: &Request, env: &Env) -> Reply {
    if let Err(reply) = authorize_request(req, env).await {
        return reply;
    }
    let q: JishaQuery = match parse_query(&query_string(req)) {
        Ok(q) => q,
        Err(reply) => return reply,
    };
    let Some((from, to)) = q.range() else {
        return Reply::bare(400);
    };
    let Ok(r2) = env.bucket(R2_BINDING) else {
        return Reply::missing(R2_BINDING);
    };
    if let Err(reply) = sql::require(env) {
        return reply;
    }
    let mut conn = match sql::connect(env).await {
        Ok(c) => c,
        Err(e) => return Reply::upstream("sqlserver", &sql::label(&e)),
    };
    let rows = sql::jisha_rows(&mut conn, &from, &to).await;
    let _ = conn.close().await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(e) => return Reply::upstream("sqlserver", &sql::label(&e)),
    };
    let at = timestamp(Date::now().as_millis());
    let meta = HashMap::from([("computed_at".to_string(), at)]);
    match put_gz(&r2, &q.key(), &jisha_ndjson(&rows), meta).await {
        Ok(()) => Reply::ok(jisha_response(&q, rows.len())),
        Err(stage) => Reply::upstream("r2", stage),
    }
}
