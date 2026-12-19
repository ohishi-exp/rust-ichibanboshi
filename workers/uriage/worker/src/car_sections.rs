//! 車の運行課の履歴 (uriage-logic の `car_sections`)。一覧 (GET) は認可なし、sync・edit (POST) は token 必須。
//!
//! 検査の順は **認可 (403 / 503) → Query (400) → binding (503) → I/O**。CakePHP の失敗 = 502 `cakephp:<種類>`、D1 の失敗 = 500。

use uriage_logic::cakephp::CAKEPHP_VPC_BINDING;
use uriage_logic::car_sections::{
    edit_statement, list_response, sync_statements, EditQuery, SyncQuery, LIST_SQL, SEEN_SQL,
};
use uriage_logic::d1::Stmt;
use uriage_logic::recalc::timestamp;
use uriage_logic::routes::Reply;
use worker::{D1Database, Date, Env, Request};

use crate::recalc::{authorize_request, batch, write};
use crate::{binding, cakephp, parse_query, query_string, run};

pub(crate) async fn list(env: &Env) -> Reply {
    let db = match binding(env) {
        Ok(db) => db,
        Err(reply) => return reply,
    };
    let mut found = Vec::with_capacity(LIST_SQL.len());
    for sql in LIST_SQL {
        match read(&db, sql).await {
            Ok(rows) => found.push(rows),
            Err(reply) => return reply,
        }
    }
    list_response(&found[0], &found[1], &found[2])
}

pub(crate) async fn sync(req: &Request, env: &Env) -> Reply {
    if let Err(reply) = authorize_request(req, env).await {
        return reply;
    }
    let q: SyncQuery = match parse_query(&query_string(req)) {
        Ok(q) => q,
        Err(reply) => return reply,
    };
    let db = match binding(env) {
        Ok(db) => db,
        Err(reply) => return reply,
    };
    let Some(vpc) = cakephp::fetcher(env) else {
        return Reply::missing(CAKEPHP_VPC_BINDING);
    };
    let now = match cakephp::cars(&vpc).await {
        Ok(now) => now,
        Err(e) => return Reply::upstream("cakephp", &e.label()),
    };
    let seen = match read(&db, SEEN_SQL).await {
        Ok(rows) => rows,
        Err(reply) => return reply,
    };
    let at = timestamp(Date::now().as_millis());
    let (stmts, changed) = match sync_statements(&q, &now, &seen, &at) {
        Ok(x) => x,
        Err(reply) => return reply,
    };
    match batch(&db, &stmts).await {
        Ok(()) => Reply::ok(format!(r#"{{"changed":{changed}}}"#)),
        Err(_) => Reply::d1_failed("batch"),
    }
}

pub(crate) async fn edit(req: &Request, env: &Env) -> Reply {
    if let Err(reply) = authorize_request(req, env).await {
        return reply;
    }
    let q: EditQuery = match parse_query(&query_string(req)) {
        Ok(q) => q,
        Err(reply) => return reply,
    };
    let stmt = match edit_statement(&q, &timestamp(Date::now().as_millis())) {
        Ok(s) => s,
        Err(reply) => return reply,
    };
    let db = match binding(env) {
        Ok(db) => db,
        Err(reply) => return reply,
    };
    match write(&db, &stmt).await {
        Ok(()) => Reply::ok(r#"{"ok":true}"#.to_string()),
        Err(_) => Reply::d1_failed("write"),
    }
}

async fn read(db: &D1Database, sql: &'static str) -> Result<Vec<Vec<serde_json::Value>>, Reply> {
    run(db, &Stmt { sql, binds: vec![] }).await
}
