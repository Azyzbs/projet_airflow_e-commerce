from __future__ import annotations

import argparse
import os

import pandas as pd


def build_dataset(data_dir: str) -> pd.DataFrame:
    def path(name: str) -> str:
        return os.path.join(data_dir, name)

    orders = pd.read_csv(
        path("olist_orders_dataset.csv"),
        usecols=["order_id", "customer_id", "order_purchase_timestamp"],
    )
    items = pd.read_csv(
        path("olist_order_items_dataset.csv"),
        usecols=["order_id", "order_item_id", "product_id", "price", "freight_value"],
    )
    products = pd.read_csv(
        path("olist_products_dataset.csv"),
        usecols=["product_id", "product_category_name"],
    )
    customers = pd.read_csv(
        path("olist_customers_dataset.csv"),
        usecols=[
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
        ],
    )
    translation = pd.read_csv(path("product_category_name_translation.csv"))

    grouped = (
        items.groupby(["order_id", "product_id"])
        .agg(
            quantite=("order_item_id", "count"),
            prix=("price", "mean"),
            freight=("freight_value", "sum"),
        )
        .reset_index()
    )

    grouped = grouped.merge(products, on="product_id", how="left")
    grouped = grouped.merge(translation, on="product_category_name", how="left")
    grouped["produit"] = (
        grouped["product_category_name_english"]
        .fillna(grouped["product_category_name"])
        .fillna("unknown")
    )

    grouped = grouped.merge(orders, on="order_id", how="left")
    grouped = grouped.merge(customers, on="customer_id", how="left")

    grouped["montant"] = grouped["prix"] * grouped["quantite"] + grouped["freight"]

    result = pd.DataFrame(
        {
            "order_id": grouped["order_id"],
            "date": grouped["order_purchase_timestamp"],
            "produit": grouped["produit"],
            "quantite": grouped["quantite"],
            "prix": grouped["prix"].round(2),
            "montant": grouped["montant"].round(2),
            "region": grouped["customer_city"].fillna("unknown")
            + ", "
            + grouped["customer_state"].fillna("NA"),
            "client": grouped["customer_unique_id"],
        }
    )

    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--output", default="data/dataset.csv")
    args = parser.parse_args()

    df = build_dataset(args.data_dir)
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    df.to_csv(args.output, index=False)

    print(f"Wrote {len(df):,} rows to {args.output}")
    print("Columns:", ", ".join(df.columns))
    print(df.head(5).to_string(index=False))


if __name__ == "__main__":
    main()
