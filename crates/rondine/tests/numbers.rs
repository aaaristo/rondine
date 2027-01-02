//! Decimal numbers stay the same when a document is written and read.

/// Cosmos DB answers with 17 digits, the other databases with the shortest text. `serde_json` alone reads some of both
/// as the number next to it.
#[test]
fn decimal_numbers_are_read_exactly() {
    for i in 0..3000 {
        let x = f64::from(i) / 7.0;
        for text in [serde_json::to_string(&x).unwrap(), format!("{x:.16e}")] {
            assert_eq!(serde_json::from_str::<f64>(&text).unwrap(), x, "{text}");
            assert_eq!(serde_json::from_str::<serde_json::Value>(&text).unwrap().as_f64(), Some(x), "{text}");
        }
    }
}
