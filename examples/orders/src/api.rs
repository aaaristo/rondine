use crate::model::*;
use rondine::prelude::*;

#[derive(Debug, Deserialize)]
pub struct NewCustomer {
    pub id: String,
    pub email: String,
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateOrder {
    pub items: Vec<LineItem>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct OrderView {
    pub id: Ulid,
    pub customer_id: CustomerId,
    pub status: OrderStatus,
    pub total_cents: i64,
    pub created_at: Timestamp,
    pub has_invoice: bool,
}

impl From<Order> for OrderView {
    fn from(o: Order) -> Self {
        OrderView {
            id: o.order_id,
            customer_id: o.customer_id,
            status: o.status,
            total_cents: o.total_cents,
            created_at: o.created_at,
            has_invoice: o.invoice.is_some(),
        }
    }
}

#[endpoint(POST "/customers")]
pub async fn create_customer(ctx: Ctx, Json(req): Json<NewCustomer>) -> ApiResult<Created<Customer>> {
    if !req.email.contains('@') {
        return Err(ApiError::bad_request("email must contain @"));
    }
    let customer = Customer { id: CustomerId(req.id), email: req.email, name: req.name, order_count: 0 };
    ctx.table::<Customer>().insert(&customer).await?;
    Ok(Created(customer))
}

#[endpoint(POST "/customers/{customer_id}/orders")]
pub async fn create_order(
    ctx: Ctx,
    Path(cid): Path<CustomerId>,
    Json(req): Json<CreateOrder>,
) -> ApiResult<Created<OrderView>> {
    if req.items.is_empty() {
        return Err(ApiError::bad_request("an order needs at least one item"));
    }
    // counts the order and checks the customer exists (NotFound otherwise) in one atomic call
    ctx.table::<Customer>().patch(&Customer::key(&cid)).add(field!(Customer::order_count), 1).await?;
    let order = Order::new(&ctx, cid, req.items);
    ctx.table::<Order>().insert(&order).await?;
    Ok(Created(order.into()))
}

#[endpoint(GET "/customers/{customer_id}/orders")]
pub async fn list_orders(
    ctx: Ctx,
    Path(cid): Path<CustomerId>,
    Query(p): Query<PageParams>,
) -> ApiResult<Json<Page<OrderView>>> {
    let page = ctx.table::<Order>().query(Order::partition(&cid)).desc().page(p).await?;
    Ok(Json(page.map(|d| d.into_inner().into())))
}

#[endpoint(GET "/customers/{customer_id}/orders/{order_id}")]
pub async fn get_order(ctx: Ctx, Path((cid, oid)): Path<(CustomerId, Ulid)>) -> ApiResult<Json<OrderView>> {
    let o = ctx.table::<Order>().get(&Order::key(&cid, &oid)).await?.or_not_found()?;
    Ok(Json(o.into_inner().into()))
}

/// How often the order feed looks for changes.
pub const ORDER_FEED_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// Live order status as Server-Sent Events: the current state first, then every change, until
/// the order is shipped or cancelled. A reconnecting client gets the current state again, so
/// it never misses the latest one.
#[endpoint(GET "/customers/{customer_id}/orders/{order_id}/events")]
pub async fn order_events(ctx: Ctx, Path((cid, oid)): Path<(CustomerId, Ulid)>) -> ApiResult<Sse<impl Stream<Item = Result<Event>>>> {
    let key = Order::key(&cid, &oid);
    let first = ctx.table::<Order>().get(&key).await?.or_not_found()?.into_inner();
    let feed = rondine::stream::unfold((Some(first), None::<(OrderStatus, bool)>), move |(mut next, last)| {
        let (ctx, key) = (ctx.clone(), key.clone());
        async move {
            loop {
                let order = match next.take() {
                    Some(o) => o,
                    None => {
                        if matches!(last, Some((OrderStatus::Shipped | OrderStatus::Cancelled, _))) {
                            return None;
                        }
                        ctx.sleep(ORDER_FEED_POLL).await;
                        match ctx.table::<Order>().get(&key).await {
                            Ok(Some(o)) => o.into_inner(),
                            Ok(None) => return None,
                            Err(e) => return Some((Err(e), (None, None))),
                        }
                    }
                };
                let state = (order.status, order.invoice.is_some());
                if last.as_ref() == Some(&state) {
                    continue;
                }
                let event = Event::json(&OrderView::from(order)).map(|e| e.event("order"));
                return Some((event, (None, Some(state))));
            }
        }
    });
    Ok(Sse::new(feed))
}

#[endpoint(POST "/customers/{customer_id}/orders/{order_id}/pay")]
pub async fn pay_order(ctx: Ctx, Path((cid, oid)): Path<(CustomerId, Ulid)>) -> ApiResult<Json<OrderView>> {
    let o = ctx.table::<Order>().update(&Order::key(&cid, &oid), |o| o.mark_paid()).await?;
    Ok(Json(o.into_inner().into()))
}

/// Large files never pass through the function: the client gets a short-lived URL.
#[endpoint(GET "/customers/{customer_id}/orders/{order_id}/invoice")]
pub async fn invoice(ctx: Ctx, Path((cid, oid)): Path<(CustomerId, Ulid)>) -> ApiResult<Redirect> {
    let o = ctx.table::<Order>().get(&Order::key(&cid, &oid)).await?.or_not_found()?;
    let r = o.invoice.as_ref().or_not_found()?;
    Ok(Redirect::temporary(ctx.bucket::<Invoices>().presign_get(r, 5.minutes()).await?))
}

#[derive(Debug, Deserialize)]
pub struct PaymentEvent {
    pub customer_id: CustomerId,
    pub order_id: Ulid,
}

/// Called by the payment provider. It authenticates with a shared secret that lives in the
/// target's secret store, never in code or configuration.
#[endpoint(POST "/webhooks/payments")]
pub async fn payment_webhook(ctx: Ctx, headers: HeaderMap, Json(ev): Json<PaymentEvent>) -> ApiResult<Json<OrderView>> {
    let expected = format!("Bearer {}", ctx.secret("WEBHOOK_TOKEN").await?);
    let given = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or_default();
    if given != expected {
        return Err(ApiError::unauthorized("invalid webhook token"));
    }
    let o = ctx.table::<Order>().update(&Order::key(&ev.customer_id, &ev.order_id), |o| o.mark_paid()).await?;
    Ok(Json(o.into_inner().into()))
}

/// Any HTTP endpoint, still using only rondine types.
#[endpoint(POST "/echo")]
pub async fn echo(req: RawRequest) -> RawResponse {
    let ct = req.header_str("content-type").unwrap_or("application/octet-stream").to_owned();
    RawResponse::new(StatusCode::OK).with_header("content-type", &ct).with_body(req.body)
}
