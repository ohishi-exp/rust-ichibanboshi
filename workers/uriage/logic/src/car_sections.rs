//! 車がどの部署 (第１運行課など) に、いつからいつまで居たか。
//!
//! - `POST /api/uriage/car-sections/sync?date=YYYY-MM-DD` — CakePHP の今の一覧 (`cars-json`) を前に見た一覧と比べ、変わった車だけを残す
//! - `GET /api/uriage/car-sections` — 履歴・部署・記録を始めた日
//! - `POST /api/uriage/car-sections/edit?…` — 人が 1 行を足す・直す・消す
//!
//! 比べる相手は履歴でなく「前に見た一覧」(`car_section_seen`)。人が履歴の日付や部署を直しても、次の朝に元へ戻らない。

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::d1::{Bind, Stmt};
use crate::routes::Reply;

/// CakePHP の path。
pub const CARS_PATH: &str = "/uriage-orders/cars-json";

/// D1 の表の定義。
pub const CAR_SECTIONS_SCHEMA: &str = include_str!("../../worker/migrations/0002_car_sections.sql");

pub const ROWS_SQL: &str = "SELECT id, car, section, show_only, from_date, to_date, updated_by, updated_at FROM car_sections ORDER BY car, from_date, id";
pub const SEEN_SQL: &str = "SELECT car, section, show_only FROM car_section_seen";
pub const NAMES_SQL: &str = "SELECT id, name FROM car_section_names ORDER BY ord, id";
pub const STATE_SQL: &str = "SELECT since, checked_at FROM car_section_state WHERE id = 1";

const OPEN_SQL: &str = "INSERT INTO car_sections (car, section, show_only, from_date, to_date, updated_at) VALUES (?1, ?2, ?3, ?4, NULL, ?5)";
const CLOSE_SQL: &str = "UPDATE car_sections SET to_date = ?3, updated_at = ?4 WHERE car = ?1 AND section = ?2 AND to_date IS NULL";
const SEEN_PUT_SQL: &str = "INSERT INTO car_section_seen (car, section, show_only) VALUES (?1, ?2, ?3) ON CONFLICT (car, section) DO UPDATE SET show_only = excluded.show_only";
const SEEN_DELETE_SQL: &str = "DELETE FROM car_section_seen WHERE car = ?1 AND section = ?2";
const NAMES_DELETE_SQL: &str = "DELETE FROM car_section_names";
const NAME_SQL: &str = "INSERT INTO car_section_names (id, name, ord) VALUES (?1, ?2, ?3)";
const STATE_PUT_SQL: &str = "INSERT INTO car_section_state (id, since, checked_at) VALUES (1, ?1, ?2) ON CONFLICT (id) DO UPDATE SET checked_at = excluded.checked_at";
const ADD_SQL: &str = "INSERT INTO car_sections (car, section, show_only, from_date, to_date, updated_by, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";
const UPDATE_SQL: &str = "UPDATE car_sections SET car = ?1, section = ?2, show_only = ?3, from_date = ?4, to_date = ?5, updated_by = ?6, updated_at = ?7 WHERE id = ?8";
const DELETE_SQL: &str = "DELETE FROM car_sections WHERE id = ?1";

/// `cars-json` の応答。
#[derive(Debug, Deserialize)]
pub struct CarsResponse {
    pub codes: Vec<SectionCode>,
    pub cars: Vec<ListedCar>,
}

#[derive(Debug, Deserialize)]
pub struct SectionCode {
    pub id: i64,
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub struct ListedCar {
    pub car_id: String,
    pub uriage_code_id: i64,
    /// 空欄 (NULL) は「表示のみ」でない
    #[serde(default)]
    pub show_only: Option<bool>,
}

type List = BTreeMap<(String, i64), bool>;

#[derive(Debug, Deserialize)]
pub struct SyncQuery {
    /// 一覧を見た日 (日本時間)。新しく入った車はこの日から、抜けた車は前の日まで
    pub date: String,
}

fn parse_date(s: &str) -> Option<chrono::NaiveDate> {
    let d = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?;
    (d.format("%Y-%m-%d").to_string() == s).then_some(d)
}

/// [`SEEN_SQL`] の結果 → 前に見た一覧。読めない行があれば `None`。
fn seen_list(rows: &[Vec<Value>]) -> Option<List> {
    let one = |r: &Vec<Value>| {
        let car = r.first()?.as_str()?.to_string();
        Some(((car, int(r.get(1)?)?), int(r.get(2)?)? != 0))
    };
    rows.iter().map(one).collect()
}

/// D1 の整数は JS の number で返る。
fn int(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_f64().map(|f| f as i64))
}

/// sync の 1 batch と変わった数。一覧が空なら (CakePHP の側の異常なので) 全部を抜けたことにせず 502。
pub fn sync_statements(
    q: &SyncQuery,
    now: &CarsResponse,
    seen: &[Vec<Value>],
    at: &str,
) -> Result<(Vec<Stmt>, usize), Reply> {
    let day = parse_date(&q.date).ok_or_else(|| Reply::bare(400))?;
    if now.cars.is_empty() || now.codes.is_empty() {
        return Err(Reply::upstream("cakephp", "empty"));
    }
    let seen = seen_list(seen).ok_or_else(|| Reply::failure(500, "rows", "malformed"))?;
    // 同じ車が同じ部署に 2 行あれば、どちらかが「表示のみ」でなければ数える
    let mut list = List::new();
    for c in &now.cars {
        let show = c.show_only.unwrap_or(false);
        let e = list.entry((c.car_id.clone(), c.uriage_code_id));
        e.and_modify(|s| *s &= show).or_insert(show);
    }
    let first = seen.is_empty();
    let from = if first { "" } else { q.date.as_str() };
    let before = (day - chrono::Days::new(1)).format("%Y-%m-%d").to_string();
    let text = |s: &str| Bind::Text(s.to_string());
    let key = |(car, section): &(String, i64)| vec![text(car), Bind::Int(*section)];

    let mut out = Vec::new();
    let mut changed = 0;
    for (k, _) in seen.iter().filter(|(k, show)| list.get(*k) != Some(*show)) {
        changed += 1;
        let mut binds = key(k);
        binds.extend([text(&before), text(at)]);
        out.push(Stmt {
            sql: CLOSE_SQL,
            binds,
        });
        if !list.contains_key(k) {
            out.push(Stmt {
                sql: SEEN_DELETE_SQL,
                binds: key(k),
            });
        }
    }
    for (k, show) in list.iter().filter(|(k, show)| seen.get(*k) != Some(*show)) {
        changed += usize::from(!seen.contains_key(k));
        let mut binds = key(k);
        binds.push(Bind::Int(i64::from(*show)));
        out.push(Stmt {
            sql: SEEN_PUT_SQL,
            binds: binds.clone(),
        });
        binds.extend([text(from), text(at)]);
        out.push(Stmt {
            sql: OPEN_SQL,
            binds,
        });
    }
    out.push(Stmt {
        sql: NAMES_DELETE_SQL,
        binds: vec![],
    });
    for (i, c) in now.codes.iter().enumerate() {
        let binds = vec![Bind::Int(c.id), text(&c.name), Bind::Int(i as i64)];
        out.push(Stmt {
            sql: NAME_SQL,
            binds,
        });
    }
    out.push(Stmt {
        sql: STATE_PUT_SQL,
        binds: vec![text(&q.date), text(at)],
    });
    Ok((out, if first { 0 } else { changed }))
}

/// 1 行。
#[derive(Debug, PartialEq, Serialize)]
pub struct CarSection {
    pub id: i64,
    pub car: String,
    pub section: i64,
    pub show_only: bool,
    /// 空は記録を始める前から
    pub from: String,
    /// `None` は今も
    pub to: Option<String>,
    pub by: Option<String>,
    pub at: String,
}

fn car_section(r: &[Value]) -> Option<CarSection> {
    let text = |i: usize| r.get(i).and_then(Value::as_str).map(str::to_string);
    Some(CarSection {
        id: int(r.first()?)?,
        car: text(1)?,
        section: int(r.get(2)?)?,
        show_only: int(r.get(3)?)? != 0,
        from: text(4)?,
        to: text(5),
        by: text(6),
        at: text(7)?,
    })
}

/// 一覧の 3 文 ([`list_response`] に同じ順で渡す)。
pub const LIST_SQL: [&str; 3] = [ROWS_SQL, NAMES_SQL, STATE_SQL];

/// `GET /api/uriage/car-sections` の応答。
pub fn list_response(rows: &[Vec<Value>], names: &[Vec<Value>], state: &[Vec<Value>]) -> Reply {
    let Some(rows) = rows
        .iter()
        .map(|r| car_section(r))
        .collect::<Option<Vec<_>>>()
    else {
        return Reply::failure(500, "rows", "malformed");
    };
    let sections: Vec<_> = names
        .iter()
        .map(|n| serde_json::json!({"id": n[0], "name": n[1]}))
        .collect();
    let state = state.first();
    let body = serde_json::json!({
        "rows": rows,
        "sections": sections,
        "since": state.map(|s| &s[0]),
        "checked_at": state.map(|s| &s[1]),
    });
    Reply::ok(body.to_string())
}

/// 1 行を足す (`id` 無し)・直す (`id` あり)・消す (`id` と `delete=true`)。
#[derive(Debug, Default, Deserialize)]
pub struct EditQuery {
    pub id: Option<i64>,
    #[serde(default)]
    pub delete: bool,
    #[serde(default)]
    pub car: String,
    #[serde(default)]
    pub section: i64,
    #[serde(default)]
    pub show_only: bool,
    /// 空は記録を始める前から
    #[serde(default)]
    pub from: String,
    /// 空は今も
    #[serde(default)]
    pub to: String,
    /// 直した人
    pub by: String,
}

/// edit の 1 文。車番 (6 桁)・日付・前後が不正なら本文なしの 400。
pub fn edit_statement(q: &EditQuery, at: &str) -> Result<Stmt, Reply> {
    if let (Some(id), true) = (q.id, q.delete) {
        return Ok(Stmt {
            sql: DELETE_SQL,
            binds: vec![Bind::Int(id)],
        });
    }
    let date_ok = |s: &str| s.is_empty() || parse_date(s).is_some();
    let car_ok = q.car.len() == 6 && q.car.bytes().all(|b| b.is_ascii_digit());
    let order_ok = q.to.is_empty() || q.from <= q.to;
    if q.delete
        || q.by.is_empty()
        || !car_ok
        || q.section <= 0
        || !order_ok
        || !date_ok(&q.from)
        || !date_ok(&q.to)
    {
        return Err(Reply::bare(400));
    }
    let text = |s: &str| Bind::Text(s.to_string());
    let mut binds = vec![
        text(&q.car),
        Bind::Int(q.section),
        Bind::Int(i64::from(q.show_only)),
        text(&q.from),
        if q.to.is_empty() {
            Bind::Null
        } else {
            text(&q.to)
        },
        text(&q.by),
        text(at),
    ];
    Ok(match q.id {
        None => Stmt {
            sql: ADD_SQL,
            binds,
        },
        Some(id) => {
            binds.push(Bind::Int(id));
            Stmt {
                sql: UPDATE_SQL,
                binds,
            }
        }
    })
}
