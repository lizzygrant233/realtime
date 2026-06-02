#!/usr/bin/env bash
set -euo pipefail

cd /home/lizzy/flink-ecommerce-realtime-warehouse
chmod +x scripts/vmware/*.sh

for file in scripts/vmware/*.sh; do
  bash -n "$file"
done

ls -l scripts/vmware
ls -l docs/starrocks-end-to-end-runbook.md infra/mysql/business_seed.sql
