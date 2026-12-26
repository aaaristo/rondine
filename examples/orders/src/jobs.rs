use crate::model::*;
use rondine::prelude::*;

/// Runs for writes made in this region only, so a replicated order
/// does not render its invoice once per cloud.
#[on_change(Order)]
pub async fn order_changed(ctx: Ctx, ev: Change<Order>) -> Result<()> {
    if let Change::Upsert(o) = ev {
        if o.status == OrderStatus::Paid && o.invoice.is_none() {
            ctx.send(RenderInvoice::for_order(&o)).await?;
        }
    }
    Ok(())
}

/// Delivery is at least once, so this is idempotent.
#[on_message]
pub async fn render_invoice(ctx: Ctx, msg: RenderInvoice) -> Result<()> {
    let key = Order::key(&msg.customer_id, &msg.order_id);
    let order = ctx.table::<Order>().get(&key).await?.or_not_found()?;
    if order.invoice.is_some() {
        return Ok(());
    }
    let r = ctx
        .bucket::<Invoices>()
        .put(format!("{}/{}.txt", msg.customer_id.0, msg.order_id), render(&ctx, &order))
        .content_type("text/plain; charset=utf-8")
        .await?;
    ctx.table::<Order>().update(&key, |o| o.invoice = Some(r.clone())).await?;
    Ok(())
}

/// Cancels orders left unpaid for a week. Runs once globally, on the leader target.
#[schedule(cron = "0 3 * * *", run = once_globally)]
pub async fn expire_abandoned(ctx: Ctx, tick: Tick) -> Result<()> {
    let orders = ctx.table::<Order>();
    let mut stale = orders
        .query(Order::by_status(&OrderStatus::Pending))
        .sort_key(SortKey::lt(&(tick.scheduled_at - 7.days())))
        .stream();
    while let Some(o) = stale.try_next().await? {
        orders.update(&o.key(), |o| o.status = OrderStatus::Cancelled).await?;
    }
    Ok(())
}

fn render(ctx: &Ctx, o: &Order) -> String {
    let mut s = format!("INVOICE {}\ncustomer: {}\ndate: {}\n\n", o.order_id, o.customer_id.0, o.created_at);
    for i in &o.items {
        s += &format!("{:<20} {:>4} x {:>10.2}\n", i.sku, i.quantity, i.unit_price_cents as f64 / 100.0);
    }
    s += &format!("\ntotal: {:.2}\n", o.total_cents as f64 / 100.0);
    s += &format!("\n{}\nquestions: {}\n", ctx.var("INVOICE_FOOTER").unwrap_or_default(), ctx.var("SUPPORT_EMAIL").unwrap_or_default());
    s
}
