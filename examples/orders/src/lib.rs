//! Example rondine app. Everything it declares is logical; nothing here says
//! where it runs. `orders-local` runs it locally; cloud wrappers will be generated.

pub mod api;
pub mod jobs;
pub mod model;

use rondine::prelude::*;
use model::{Customer, Invoices, Order};

pub fn app() -> App {
    App::new("orders")
        .endpoints(endpoints![
            api::create_customer,
            api::create_order,
            api::list_orders,
            api::get_order,
            api::order_events,
            api::pay_order,
            api::invoice,
            api::payment_webhook,
            api::echo,
        ])
        .var_or("INVOICE_FOOTER", "Thank you for your order.")
        .var("SUPPORT_EMAIL")
        .secret("WEBHOOK_TOKEN")
        .tables(tables![Customer, Order])
        .bucket::<Invoices>()
        .on_change(jobs::order_changed)
        .on_message(jobs::render_invoice)
        .schedule(jobs::expire_abandoned)
}
