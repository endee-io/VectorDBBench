#!/bin/bash

NUM_PER_BATCH=1000 DATASET_LOCAL_DIR="/home/admin/vectordataset" \
vectordbbench redis \
  --host __DB_HOST__ \
  --port 6379 \
  --password __REDIS_PASSWORD__ \
  --no-ssl \
  --cmd \
  --collection-name r1m_bfloat16 \
  --m 16 \
  --ef-construction 128 \
  --ef-runtime 128 \
  --vector-type BFLOAT16 \
  --case-type Performance768D1M \
  --k 30 \
  --num-concurrency 16 \
  --concurrency-duration 30 \
  --concurrency-timeout 3600 \
  --task-label 1m_redis_bfloat16_load \
  --db-label redis_bfloat16 \
  --drop-old \
  --load \
  --search-serial \
  --search-concurrent


# ============================================
# ============== SEARCH ONLY ===============
# ============================================

# NUM_PER_BATCH=1000 DATASET_LOCAL_DIR="/home/admin/vectordataset" \
# vectordbbench redis \
#   --host __DB_HOST__ \
#   --port 6379 \
#   --password __REDIS_PASSWORD__ \
#   --no-ssl \
#   --cmd \
#   --collection-name r1m_bfloat16 \
#   --m 16 \
#   --ef-construction 128 \
#   --ef-runtime 128 \
#   --vector-type BFLOAT16 \
#   --case-type Performance768D1M \
#   --k 30 \
#   --num-concurrency 16 \
#   --concurrency-duration 30 \
#   --concurrency-timeout 3600 \
#   --task-label 1m_redis_bfloat16_search \
#   --db-label redis_bfloat16 \
#   --skip-drop-old \
#   --skip-load \
#   --search-serial \
#   --search-concurrent
