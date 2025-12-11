#!/usr/bin/env bash
set -e

echo "running bronze steps..."
python -m src.bronze_customers
python -m src.bronze_orders
python -m src.bronze_order_items
python -m src.bronze_payments

echo "running silver..."
python -m src.silver_core

echo "running gold..."
python -m src.gold_kpis

echo "done."
