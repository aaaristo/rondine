//! Orders. The invoices are in the billing app, which has its own tables; this app can only call it.

use rondine::prelude::*;

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "orders", partition_key = id, replicate = none)]
pub struct Order {
    pub id: Ulid,
    pub item: String,
    pub price_cents: i64,
    pub created_at: Timestamp,
}

/// What this app knows of billing's answers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Invoice {
    pub amount_cents: i64,
    pub currency: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OrderView {
    #[serde(flatten)]
    pub order: Order,
    pub invoice: Invoice,
}

#[derive(Debug, Deserialize)]
pub struct NewOrder {
    pub item: String,
    pub price_cents: i64,
}

#[derive(Serialize)]
struct NewInvoice {
    order_id: Ulid,
    amount_cents: i64,
}

#[endpoint(POST "/orders")]
pub async fn create_order(ctx: Ctx, Json(req): Json<NewOrder>) -> ApiResult<Created<OrderView>> {
    if req.price_cents <= 0 {
        return Err(ApiError::bad_request("the price must be positive"));
    }
    let order = Order { id: ctx.ulid(), item: req.item, price_cents: req.price_cents, created_at: ctx.now() };
    ctx.table::<Order>().insert(&order).await?;
    let bill = NewInvoice { order_id: order.id, amount_cents: order.price_cents };
    let invoice = ctx.app("billing").post("/invoices").json(&bill).await?.error_for_status()?.json()?;
    Ok(Created(OrderView { order, invoice }))
}

#[endpoint(GET "/orders/{id}")]
pub async fn get_order(ctx: Ctx, Path(id): Path<Ulid>) -> ApiResult<Json<OrderView>> {
    let order = ctx.table::<Order>().get(&Order::key(&id)).await?.or_not_found()?.into_inner();
    let invoice = ctx.app("billing").get(&format!("/invoices/{id}")).await?.error_for_status()?.json()?;
    Ok(Json(OrderView { order, invoice }))
}

pub fn app() -> App {
    App::new("shop").endpoints(endpoints![create_order, get_order]).tables(tables![Order]).calls("billing")
}
