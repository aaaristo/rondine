use rondine::prelude::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, KeyPart)]
#[serde(transparent)]
pub struct CustomerId(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, KeyPart)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    Pending,
    Paid,
    Shipped,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineItem {
    pub sku: String,
    pub quantity: u32,
    pub unit_price_cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "customers", partition_key = id, replicate = lww)]
pub struct Customer {
    pub id: CustomerId,
    pub email: String,
    pub name: String,
    /// Orders placed, counted with an atomic patch.
    #[serde(default)]
    pub order_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(
    table = "orders",
    partition_key = customer_id,
    sort_key = order_id,
    index(name = by_status, partition_key = status, sort_key = created_at),
    replicate = lww,
)]
pub struct Order {
    pub customer_id: CustomerId,
    pub order_id: Ulid,
    pub status: OrderStatus,
    pub items: Vec<LineItem>,
    pub total_cents: i64,
    pub created_at: Timestamp,
    pub invoice: Option<BlobRef>,
}

impl Order {
    pub fn new(ctx: &Ctx, customer_id: CustomerId, items: Vec<LineItem>) -> Self {
        let total_cents = items.iter().map(|i| i.unit_price_cents * i64::from(i.quantity)).sum();
        Order {
            customer_id,
            order_id: ctx.ulid(),
            status: OrderStatus::Pending,
            items,
            total_cents,
            created_at: ctx.now(),
            invoice: None,
        }
    }

    /// Paying twice is fine; paying a cancelled or shipped order is not.
    pub fn mark_paid(&mut self) -> Result<()> {
        match self.status {
            OrderStatus::Pending | OrderStatus::Paid => {
                self.status = OrderStatus::Paid;
                Ok(())
            }
            other => Err(Error::conflict(format!("an order that is {other:?} cannot be paid"))),
        }
    }
}

#[derive(Bucket)]
#[bucket(name = "invoices", replicate = true)]
pub struct Invoices;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "render-invoice", max_attempts = 5)]
pub struct RenderInvoice {
    pub customer_id: CustomerId,
    pub order_id: Ulid,
}

impl RenderInvoice {
    pub fn for_order(o: &Order) -> Self {
        RenderInvoice { customer_id: o.customer_id.clone(), order_id: o.order_id }
    }
}
