//! 車の運行課の履歴: 一覧の比べ方・人の直しが残ること・入力の検査を、native の SQLite (D1 と同じ) に流して見る。

use rusqlite::types::{Value as SqlValue, ValueRef};
use rusqlite::{params_from_iter, Connection};
use serde_json::{json, Value};
use uriage_logic::car_sections::{
    edit_statement, list_response, sync_statements, CarsResponse, EditQuery, SyncQuery,
    CAR_SECTIONS_SCHEMA, LIST_SQL, SEEN_SQL,
};
use uriage_logic::d1::{Bind, Stmt};
use uriage_logic::routes::{route, Route};

fn db() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(CAR_SECTIONS_SCHEMA).unwrap();
    conn
}

fn exec(conn: &Connection, s: &Stmt) {
    let binds = s.binds.iter().map(|b| match b {
        Bind::Text(t) => SqlValue::Text(t.clone()),
        Bind::Int(i) => SqlValue::Integer(*i),
        Bind::Null => SqlValue::Null,
    });
    conn.execute(s.sql, params_from_iter(binds)).unwrap();
}

fn read(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut st = conn.prepare(sql).unwrap();
    let n = st.column_count();
    let rows = st.query_map([], |r| {
        (0..n)
            .map(|i| {
                Ok(match r.get_ref(i)? {
                    ValueRef::Null => Value::Null,
                    // D1 の raw() は JS の number で返す
                    ValueRef::Integer(v) => json!(v as f64),
                    v => json!(v.as_str().unwrap()),
                })
            })
            .collect()
    });
    rows.unwrap().map(Result::unwrap).collect()
}

fn cars(list: &[(&str, i64, Option<bool>)]) -> CarsResponse {
    let cars: Vec<_> = list
        .iter()
        .map(|(c, s, o)| json!({"car_id": c, "uriage_code_id": s, "show_only": o}))
        .collect();
    let codes = json!([{"id": 2, "name": "第１運行課", "display_order": 1}, {"id": 1, "name": "第２運行課", "display_order": 2}]);
    serde_json::from_value(json!({"codes": codes, "cars": cars, "changes": []})).unwrap()
}

fn sync(conn: &Connection, date: &str, list: &[(&str, i64, Option<bool>)]) -> usize {
    let q = SyncQuery {
        date: date.to_string(),
    };
    let (stmts, n) = sync_statements(&q, &cars(list), &read(conn, SEEN_SQL), "t").unwrap();
    stmts.iter().for_each(|s| exec(conn, s));
    n
}

fn listed(conn: &Connection) -> Value {
    let [a, b, c] = LIST_SQL.map(|s| read(conn, s));
    let reply = list_response(&a, &b, &c);
    assert_eq!(reply.status, 200);
    serde_json::from_str(&reply.body).unwrap()
}

/// 車・部署・表示のみ・いつから・いつまで
fn rows(conn: &Connection) -> Vec<Value> {
    let list = listed(conn);
    let pick = |r: &Value| json!([r["car"], r["section"], r["show_only"], r["from"], r["to"]]);
    list["rows"].as_array().unwrap().iter().map(pick).collect()
}

#[test]
fn only_the_cars_that_moved_get_a_new_row() {
    let conn = db();
    let a = ("425200", 2, Some(false));
    // 最初の一覧は「記録を始める前から」。変わった数には入れない
    assert_eq!(sync(&conn, "2026-12-19", &[a, ("245700", 1, None)]), 0);
    assert_eq!(sync(&conn, "2026-12-20", &[a, ("245700", 1, None)]), 0);
    // 245700 が第2 から第1 へ移り、999900 が増えた
    let next = [a, ("245700", 2, None), ("999900", 1, None)];
    assert_eq!(sync(&conn, "2027-01-01", &next), 3);
    assert_eq!(
        rows(&conn),
        [
            json!(["245700", 1, false, "", "2026-12-31"]),
            json!(["245700", 2, false, "2027-01-01", null]),
            json!(["425200", 2, false, "", null]),
            json!(["999900", 1, false, "2027-01-01", null]),
        ]
    );
    let list = listed(&conn);
    assert_eq!(list["since"], "2026-12-19");
    assert_eq!(
        list["sections"][0],
        json!({"id": 2.0, "name": "第１運行課"})
    );
}

#[test]
fn show_only_is_kept_and_its_change_is_a_move() {
    let conn = db();
    // 同じ部署に 2 行あれば、数える方を取る
    let twice = [("327400", 2, Some(true)), ("327400", 2, Some(false))];
    sync(&conn, "2026-12-19", &twice);
    assert_eq!(sync(&conn, "2026-12-21", &[("327400", 2, Some(true))]), 1);
    assert_eq!(
        rows(&conn),
        [
            json!(["327400", 2, false, "", "2026-12-20"]),
            json!(["327400", 2, true, "2026-12-21", null]),
        ]
    );
}

#[test]
fn a_hand_edit_survives_the_next_morning() {
    let conn = db();
    sync(&conn, "2026-12-19", &[("245700", 1, None)]);
    let id = listed(&conn)["rows"][0]["id"].as_i64().unwrap();
    let edit = |q: EditQuery| exec(&conn, &edit_statement(&q, "t2").unwrap());
    let row = |id, section, from: &str, to: &str| EditQuery {
        id,
        car: "245700".to_string(),
        section,
        from: from.to_string(),
        to: to.to_string(),
        by: "a@example.com".to_string(),
        ..EditQuery::default()
    };
    edit(row(Some(id), 1, "", "2026-12-10"));
    edit(row(None, 2, "2026-12-11", ""));
    sync(&conn, "2026-12-20", &[("245700", 1, None)]);
    assert_eq!(
        rows(&conn),
        [
            json!(["245700", 1, false, "", "2026-12-10"]),
            json!(["245700", 2, false, "2026-12-11", null]),
        ]
    );
    assert_eq!(listed(&conn)["rows"][0]["by"], "a@example.com");
    edit(EditQuery {
        id: Some(id),
        delete: true,
        ..EditQuery::default()
    });
    assert_eq!(rows(&conn).len(), 1);
}

#[test]
fn bad_input_is_refused() {
    let ok = || EditQuery {
        car: "245700".to_string(),
        section: 1,
        by: "a".to_string(),
        ..EditQuery::default()
    };
    assert!(edit_statement(&ok(), "t").is_ok());
    let bad = [
        EditQuery {
            car: "2457".to_string(),
            ..ok()
        },
        EditQuery {
            car: "24570a".to_string(),
            ..ok()
        },
        EditQuery { section: 0, ..ok() },
        EditQuery {
            by: String::new(),
            ..ok()
        },
        EditQuery {
            from: "2026-2-1".to_string(),
            ..ok()
        },
        EditQuery {
            to: "x".to_string(),
            ..ok()
        },
        EditQuery {
            from: "2026-12-02".to_string(),
            to: "2026-12-01".to_string(),
            ..ok()
        },
        EditQuery {
            delete: true,
            ..ok()
        },
    ];
    for q in bad {
        assert_eq!(edit_statement(&q, "t").unwrap_err().status, 400, "{q:?}");
    }
    let status = |date: &str, now: CarsResponse, seen: &[Vec<Value>]| {
        let q = SyncQuery {
            date: date.to_string(),
        };
        sync_statements(&q, &now, seen, "t").unwrap_err().status
    };
    let one = || cars(&[("245700", 1, None)]);
    assert_eq!(status("12/19", one(), &[]), 400);
    // 空の一覧で全部の車を抜けたことにしない
    assert_eq!(status("2026-12-19", cars(&[]), &[]), 502);
    assert_eq!(status("2026-12-19", one(), &[vec![json!(1)]]), 500);
    assert_eq!(list_response(&[vec![json!("x")]], &[], &[]).status, 500);
}

#[test]
fn routes() {
    let base = "/api/uriage/car-sections";
    assert_eq!(route("GET", base), Route::CarSections);
    assert_eq!(
        route("POST", &format!("{base}/sync")),
        Route::CarSectionsSync
    );
    assert_eq!(
        route("POST", &format!("{base}/edit")),
        Route::CarSectionsEdit
    );
    assert_eq!(
        route("GET", &format!("{base}/edit")),
        Route::MethodNotAllowed
    );
}
