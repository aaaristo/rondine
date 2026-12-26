//! The whole app, in-process, with the local adapter in memory and a manual clock.

use rondine::prelude::*;
use rondine_local::LocalRuntime;
use orders::api::OrderView;
use serde_json::json;

fn runtime() -> LocalRuntime {
    LocalRuntime::builder(orders::app())
        .manual_clock(Timestamp::from_millis(1_798_156_800_000)) // 2026-12-25T00:00:00Z
        .var("SUPPORT_EMAIL", "help@example.com")
        .secret("WEBHOOK_TOKEN", "s3cret")
        .build()
        .expect("valid app")
}

async fn create_customer(rt: &LocalRuntime, id: &str) {
    let res = rt
        .call(RawRequest::post("/customers").json(&json!({"id": id, "email": format!("{id}@example.com"), "name": id})))
        .await;
    assert_eq!(res.status, StatusCode::CREATED, "{}", res.body_text());
}

async fn create_order(rt: &LocalRuntime, cid: &str) -> OrderView {
    let res = rt
        .call(RawRequest::post(&format!("/customers/{cid}/orders")).json(&json!({
            "items": [{"sku": "widget", "quantity": 2, "unit_price_cents": 1250}]
        })))
        .await;
    assert_eq!(res.status, StatusCode::CREATED, "{}", res.body_text());
    res.body_json().unwrap()
}

#[tokio::test]
async fn order_to_invoice() {
    let rt = runtime();
    create_customer(&rt, "c1").await;
    let order = create_order(&rt, "c1").await;
    assert_eq!(order.total_cents, 2500);
    let customer = rt.ctx().table::<orders::model::Customer>().get(&orders::model::Customer::key(&orders::model::CustomerId("c1".into()))).await.unwrap().unwrap();
    assert_eq!(customer.order_count, 1, "create_order counts orders with a patch");
    assert_eq!(order.status, orders::model::OrderStatus::Pending);

    let res = rt.call(RawRequest::post(&format!("/customers/c1/orders/{}/pay", order.id))).await;
    assert_eq!(res.status, StatusCode::OK, "{}", res.body_text());

    // change feed -> queue -> blob -> document update
    let report = rt.drain().await.unwrap();
    assert!(report.changes >= 2 && report.messages == 1, "{report:?}");

    let res = rt.call(RawRequest::get(&format!("/customers/c1/orders/{}", order.id))).await;
    let view: OrderView = res.body_json().unwrap();
    assert!(view.has_invoice);

    let res = rt.call(RawRequest::get(&format!("/customers/c1/orders/{}/invoice", order.id))).await;
    assert_eq!(res.status, StatusCode::TEMPORARY_REDIRECT);
    let location = res.header_str("location").unwrap();
    assert!(location.contains("/_rondine/blobs/invoices/c1/"), "{location}");

    // the invoice was rendered exactly once even though the order changed twice
    rt.drain().await.unwrap();
    let invoices = rt.ctx().bucket::<orders::model::Invoices>().list("c1/", None).await.unwrap();
    assert_eq!(invoices.items.len(), 1);
}

#[tokio::test]
async fn errors_are_problem_json() {
    let rt = runtime();
    let res = rt.call(RawRequest::post("/customers/nobody/orders").json(&json!({"items": [
        {"sku": "x", "quantity": 1, "unit_price_cents": 1}
    ]})))
    .await;
    assert_eq!(res.status, StatusCode::NOT_FOUND);
    assert_eq!(res.header_str("content-type"), Some("application/problem+json"));

    let res = rt.call(RawRequest::get("/customers/c1/orders/not-a-ulid")).await;
    assert_eq!(res.status, StatusCode::BAD_REQUEST);
    assert!(res.body_text().contains("order_id"), "{}", res.body_text());

    let res = rt.call(RawRequest::delete("/customers")).await;
    assert_eq!(res.status, StatusCode::METHOD_NOT_ALLOWED);

    create_customer(&rt, "c1").await;
    let res = rt
        .call(RawRequest::post("/customers").json(&json!({"id": "c1", "email": "a@b", "name": "again"})))
        .await;
    assert_eq!(res.status, StatusCode::CONFLICT);

    let res = rt.call(RawRequest::post("/customers").with_body("{not json")).await;
    assert_eq!(res.status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn list_orders_pages() {
    let rt = runtime();
    create_customer(&rt, "c1").await;
    for _ in 0..3 {
        create_order(&rt, "c1").await;
        rt.advance(1.seconds());
    }
    let res = rt.call(RawRequest::get("/customers/c1/orders?limit=2")).await;
    let page: Page<OrderView> = res.body_json().unwrap();
    assert_eq!(page.items.len(), 2);
    assert!(page.items[0].created_at > page.items[1].created_at, "newest first");
    let cursor = page.cursor.expect("more pages");
    let res = rt.call(RawRequest::get(&format!("/customers/c1/orders?limit=2&cursor={cursor}"))).await;
    let page: Page<OrderView> = res.body_json().unwrap();
    assert_eq!(page.items.len(), 1);
    assert!(page.cursor.is_none());
}

#[tokio::test]
async fn abandoned_orders_expire() {
    let rt = runtime();
    create_customer(&rt, "c1").await;
    let old = create_order(&rt, "c1").await;
    rt.advance(8.days());
    let fresh = create_order(&rt, "c1").await;

    rt.tick("expire_abandoned").await.unwrap();

    let status = |o: &OrderView| {
        let rt = rt.clone();
        let id = o.id;
        async move {
            let res = rt.call(RawRequest::get(&format!("/customers/c1/orders/{id}"))).await;
            res.body_json::<OrderView>().unwrap().status
        }
    };
    assert_eq!(status(&old).await, orders::model::OrderStatus::Cancelled);
    assert_eq!(status(&fresh).await, orders::model::OrderStatus::Pending);

    // a cancelled order cannot be paid
    let res = rt.call(RawRequest::post(&format!("/customers/c1/orders/{}/pay", old.id))).await;
    assert_eq!(res.status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn webhook_needs_the_secret_and_invoice_uses_config() {
    let rt = runtime();
    create_customer(&rt, "c1").await;
    let order = create_order(&rt, "c1").await;
    let body = json!({"customer_id": "c1", "order_id": order.id});
    let res = rt.call(RawRequest::post("/webhooks/payments").json(&body)).await;
    assert_eq!(res.status, StatusCode::UNAUTHORIZED);
    let res = rt.call(RawRequest::post("/webhooks/payments").header("authorization", "Bearer wrong").json(&body)).await;
    assert_eq!(res.status, StatusCode::UNAUTHORIZED);
    let res = rt.call(RawRequest::post("/webhooks/payments").header("authorization", "Bearer s3cret").json(&body)).await;
    assert_eq!(res.status, StatusCode::OK, "{}", res.body_text());

    rt.drain().await.unwrap();
    let blob = rt
        .ctx()
        .bucket::<orders::model::Invoices>()
        .get(format!("c1/{}.txt", order.id))
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&blob.bytes);
    assert!(text.contains("Thank you for your order."), "default footer: {text}");
    assert!(text.contains("questions: help@example.com"), "required variable: {text}");
}

#[tokio::test]
async fn echo_is_raw_http() {
    let rt = runtime();
    let res = rt.call(RawRequest::post("/echo").header("content-type", "text/plain").with_body("hi")).await;
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(res.body_text(), "hi");
    assert_eq!(res.header_str("content-type"), Some("text/plain"));
}

#[test]
fn manifest_lists_logical_resources() {
    let m = orders::app().manifest();
    assert_eq!(m.app, "orders");
    assert_eq!(m.endpoints.len(), 9);
    assert_eq!(m.vars.len(), 2);
    assert_eq!(m.secrets[0].name, "WEBHOOK_TOKEN");
    assert_eq!(m.tables.iter().map(|t| t.name).collect::<Vec<_>>(), ["customers", "orders"]);
    assert_eq!(m.queues[0].name, "render-invoice");
    assert_eq!(m.schedules[0].cron, "0 3 * * *");
    assert!(orders::app().validate().is_ok());
}

#[tokio::test]
async fn order_events_stream_status_changes() {
    let rt = runtime();
    create_customer(&rt, "c1").await;
    let order = create_order(&rt, "c1").await;
    let res = rt.call(RawRequest::get(&format!("/customers/c1/orders/{}/events", order.id))).await;
    assert_eq!(res.status, StatusCode::OK);
    assert_eq!(res.header_str("content-type"), Some("text/event-stream"));
    let mut events = res.body.into_stream();
    let mut next_order = async || {
        let chunk = events.next().await.expect("an event").expect("no error");
        let text = String::from_utf8(chunk.to_vec()).unwrap();
        let data = text.lines().find_map(|l| l.strip_prefix("data: ")).expect("a data line");
        assert!(text.starts_with("event: order\n"), "{text}");
        serde_json::from_str::<OrderView>(data).unwrap()
    };
    assert_eq!(next_order().await.status, orders::model::OrderStatus::Pending);

    let paid = rt.call(RawRequest::post(&format!("/customers/c1/orders/{}/pay", order.id))).await;
    assert_eq!(paid.status, StatusCode::OK);
    let seen = next_order().await;
    assert_eq!((seen.status, seen.has_invoice), (orders::model::OrderStatus::Paid, false));

    rt.drain().await.unwrap(); // the change handler queues the invoice, the consumer renders it
    let seen = next_order().await;
    assert_eq!((seen.status, seen.has_invoice), (orders::model::OrderStatus::Paid, true));

    let missing = rt.call(RawRequest::get(&format!("/customers/c1/orders/{}/events", Ulid::from_parts(0, 0)))).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
}
