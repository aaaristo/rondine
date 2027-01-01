//! Both apps in one process: an order goes through shop and billing.

use rondine::prelude::*;
use rondine_local::LocalRuntime;
use serde_json::json;
use shop::OrderView;

fn runtimes() -> (LocalRuntime, LocalRuntime) {
    let billing = LocalRuntime::builder(billing::app()).in_memory().var("CURRENCY", "CHF").build().unwrap();
    let shop = LocalRuntime::builder(shop::app()).in_memory().called_app("billing", billing.clone()).build().unwrap();
    (shop, billing)
}

#[tokio::test]
async fn an_order_gets_its_invoice_from_billing() {
    let (shop, billing) = runtimes();
    let res = shop.call(RawRequest::post("/orders").json(&json!({ "item": "chair", "price_cents": 12900 }))).await;
    assert_eq!(res.status, StatusCode::CREATED, "{}", res.body_text());
    let created: OrderView = res.body_json().unwrap();
    assert_eq!((created.invoice.amount_cents, created.invoice.currency.as_str()), (12900, "CHF"));

    // through both again, and the invoice is in billing's own table
    let res = shop.call(RawRequest::get(&format!("/orders/{}", created.order.id))).await;
    assert_eq!(res.body_json::<OrderView>().unwrap().invoice.amount_cents, 12900);
    let invoice = billing.ctx().table::<billing::Invoice>().get(&billing::Invoice::key(&created.order.id)).await.unwrap().unwrap();
    assert_eq!(invoice.amount_cents, 12900);
}

#[tokio::test]
async fn a_repeated_call_gets_the_first_invoice() {
    let (_, billing) = runtimes();
    let bill = |cents: i64| RawRequest::post("/invoices").json(&json!({ "order_id": "01JGFJJZ000000000000000000", "amount_cents": cents }));
    assert_eq!(billing.call(bill(500)).await.status, StatusCode::CREATED);
    let second: billing::Invoice = billing.call(bill(700)).await.body_json().unwrap();
    assert_eq!(second.amount_cents, 500);
}
