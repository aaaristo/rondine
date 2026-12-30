//! Several kinds of documents in one table, from `#[derive(Entity)]` on an enum.
use rondine::prelude::*;
use rondine::entity::Entity;
use rondine::key::SortKey;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize, Entity)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
#[entity(table = "shop", partition_key = customer, sort_key = id, ttl = until, index(name = by_state, partition_key = state, sort_key = id))]
enum Shop {
    Profile { customer: String, full_name: String },
    #[serde(rename = "o")]
    Order { customer: String, id: u32, state: String },
    CartItem { customer: String, id: u32, item_count: i64, until: Option<Timestamp> },
}

#[test]
fn keys_indexes_and_names() {
    let c = "ada".to_owned();
    let order = Shop::Order { customer: c.clone(), id: 7, state: "paid".into() };
    let profile = Shop::Profile { customer: c.clone(), full_name: "Ada".into() };
    let until = Some(Timestamp::from_millis(5));
    let cart = Shop::CartItem { customer: c.clone(), id: 7, item_count: 1, until };

    assert_eq!((order.sort_key(), profile.sort_key(), cart.sort_key()), ("o#0000000007".into(), "profile#".into(), "cartItem#0000000007".into()));
    assert_eq!((order.key(), profile.key(), cart.key()), (Shop::order_key(&c, &7), Shop::profile_key(&c), Shop::cart_item_key(&c, &7)));
    assert_eq!(Shop::cart_item_keys(), SortKey::BeginsWith("cartItem#".into()));
    // the key starts with what serde calls the kind
    for (doc, tag) in [(&order, "o"), (&profile, "profile"), (&cart, "cartItem")] {
        assert_eq!(serde_json::to_value(doc).unwrap()["type"], tag);
        assert!(doc.sort_key().starts_with(&format!("{tag}#")));
    }
    assert_eq!((order.index_keys().len(), profile.index_keys().len()), (1, 0));
    assert_eq!((cart.expires_at(), order.expires_at()), (until, None));
    assert_eq!(field!(Shop::CartItem.item_count).name(), "itemCount");
    assert_eq!(field!(Shop, Profile.full_name).name(), "fullName");
    let d = Shop::descriptor();
    assert_eq!((d.partition_key, d.sort_key, d.ttl, d.indexes.len()), ("customer", Some("id"), Some("until"), 1));
}
