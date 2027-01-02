//! Invoices. Other apps call it; in the cloud it is off the internet (see `examples/shop-deploy`).

use rondine::prelude::*;

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "invoices", partition_key = order_id, replicate = none)]
pub struct Invoice {
    /// One invoice for each order.
    pub order_id: Ulid,
    pub amount_cents: i64,
    pub currency: String,
    pub created_at: Timestamp,
}

#[derive(Debug, Deserialize)]
pub struct NewInvoice {
    pub order_id: Ulid,
    pub amount_cents: i64,
}

/// A call can arrive twice, so the second one gets the invoice of the first.
#[endpoint(POST "/invoices")]
pub async fn create_invoice(ctx: Ctx, Json(req): Json<NewInvoice>) -> ApiResult<Created<Invoice>> {
    if req.amount_cents <= 0 {
        return Err(ApiError::bad_request("the amount must be positive"));
    }
    let invoice = Invoice { order_id: req.order_id, amount_cents: req.amount_cents, currency: ctx.var("CURRENCY").unwrap_or_default(), created_at: ctx.now() };
    match ctx.table::<Invoice>().insert(&invoice).await {
        Ok(_) => Ok(Created(invoice)),
        Err(e) if e.kind() == rondine::ErrorKind::Conflict => {
            let first = ctx.table::<Invoice>().get(&Invoice::key(&req.order_id)).await?.or_not_found()?;
            Ok(Created(first.into_inner()))
        }
        Err(e) => Err(e.into()),
    }
}

#[endpoint(GET "/invoices/{order_id}")]
pub async fn get_invoice(ctx: Ctx, Path(order_id): Path<Ulid>) -> ApiResult<Json<Invoice>> {
    let invoice = ctx.table::<Invoice>().get(&Invoice::key(&order_id)).await?.or_not_found()?;
    Ok(Json(invoice.into_inner()))
}

pub fn app() -> App {
    App::new("billing").endpoints(endpoints![create_invoice, get_invoice]).tables(tables![Invoice]).var_or("CURRENCY", "EUR")
}
