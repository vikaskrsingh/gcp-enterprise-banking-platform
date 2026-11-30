"""
Unit Tests for Environment-Aware Platform Configuration
Verifies that parameters (buckets, datasets, Cloud SQL tiers, cluster sizes)
dynamically adjust based on 'dev', 'staging', and 'prod'.
"""

import pytest
from config.platform_config import PlatformConfig


def test_dev_environment_defaults():
    cfg = PlatformConfig(project_id="test-bank-project", environment="dev")
    assert cfg.environment == "dev"
    assert cfg.raw_dataset == "bank_raw_dev"
    assert cfg.dwh_dataset == "bank_dwh_dev"
    assert cfg.marts_dataset == "bank_marts_dev"
    assert cfg.db_tier == "db-f1-micro"
    assert cfg.db_deletion_protection is False
    assert cfg.dataproc_num_workers == 2
    assert cfg.dataproc_use_spot is True
    assert "test-bank-project-lake-bronze-dev" in cfg.bronze_bucket


def test_staging_environment_defaults():
    cfg = PlatformConfig(project_id="test-bank-project", environment="staging")
    assert cfg.environment == "staging"
    assert cfg.raw_dataset == "bank_raw_staging"
    assert cfg.dwh_dataset == "bank_dwh_staging"
    assert cfg.marts_dataset == "bank_marts_staging"
    assert cfg.db_tier == "db-custom-2-7680"
    assert cfg.db_deletion_protection is False
    assert cfg.dataproc_num_workers == 3
    assert cfg.dataproc_use_spot is True
    assert "test-bank-project-lake-bronze-staging" in cfg.bronze_bucket


def test_prod_environment_defaults():
    cfg = PlatformConfig(project_id="test-bank-project", environment="prod")
    assert cfg.environment == "prod"
    assert cfg.raw_dataset == "bank_raw_prod"
    assert cfg.dwh_dataset == "bank_dwh_prod"
    assert cfg.marts_dataset == "bank_marts_prod"
    assert cfg.db_tier == "db-custom-4-15360"
    assert cfg.db_deletion_protection is True
    assert cfg.dataproc_num_workers == 6
    assert cfg.dataproc_use_spot is False
    assert "test-bank-project-lake-bronze-prod" in cfg.bronze_bucket


def test_for_environment_helper():
    cfg_dev = PlatformConfig(project_id="bank-corp", environment="dev")
    cfg_prod = cfg_dev.for_environment("prod")
    assert cfg_prod.environment == "prod"
    assert cfg_prod.raw_dataset == "bank_raw_prod"
    assert cfg_prod.db_tier == "db-custom-4-15360"
