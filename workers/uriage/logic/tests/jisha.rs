//! 自社の車の運行 (`jisha`): 数える行の条件・列の並び・運賃の式・R2 に置く形。

use uriage_logic::jisha::{jisha_ndjson, jisha_response, jisha_row, JishaQuery, JISHA_SQL};
use uriage_logic::routes::{route, Route};
use uriage_logic::sqlserver::Cells;

struct Fake;

impl Cells for Fake {
    fn text(&self, idx: usize) -> String {
        format!("c{idx}")
    }
    fn int(&self, idx: usize) -> i32 {
        idx as i32
    }
    fn money(&self, idx: usize) -> i64 {
        [1000, 30, 200, 55][idx - 6]
    }
}

#[test]
fn the_fare_leaves_out_the_expenses() {
    let row = jisha_row(&Fake);
    assert_eq!(
        String::from_utf8(jisha_ndjson(&[row])).unwrap(),
        "{\"id\":\"c0\",\"d\":\"c1\",\"v\":\"c2\",\"t\":\"c3\",\"w\":\"c4\",\"k\":5,\"a\":1170,\"j\":55,\"s\":\"c10\",\"b1\":\"c11\",\"b2\":\"c12\",\"cn\":\"c13\",\"i\":\"c14\",\"f\":\"c15\",\"g\":\"c16\",\"p\":\"c17\",\"u\":\"c18\",\"b\":\"c19\"}\n"
    );
}

#[test]
fn the_rows_follow_the_sales_sheet() {
    for cond in [
        "t.[配車K] <> '1'",
        "t.[得意先C] <> '000002'",
        "t.[請求K] = '1' AND ISNULL(t.[備考2], '') = ''",
        "t.[請求K] = '2' AND t.[備考2] LIKE '売上%'",
    ] {
        assert_eq!(JISHA_SQL.matches(cond).count(), 1, "{cond}");
    }
}

#[test]
fn the_month_decides_the_range_and_the_key() {
    let q = |m: &str| JishaQuery {
        month: m.to_string(),
    };
    let range = q("2026-11").range().unwrap();
    assert_eq!(range, ("2026-11-01".to_string(), "2026-11-30".to_string()));
    assert_eq!(q("2026-11").key(), "jisha/2026-11.ndjson.gz");
    assert!(q("2026-13").range().is_none());
    assert_eq!(
        jisha_response(&q("2026-11"), 3),
        r#"{"month":"2026-11","rows":3}"#
    );
    assert_eq!(route("POST", "/api/uriage/jisha"), Route::Jisha);
    assert_eq!(route("GET", "/api/uriage/jisha"), Route::MethodNotAllowed);
}
