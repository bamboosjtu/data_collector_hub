"""Compatibility imports for existing DataHub extensions."""

from src.datahub.adapters.producer.http_sync import ExternalSyncClient as ExternalSyncClient
from src.datahub.contracts.collector import ConnectorClient as ConnectorClient
from src.datahub.control.job_ids import new_producer_job_id as new_producer_job_id
from src.datahub.control.polling import (
    _aggregate_parent_jobs as _aggregate_parent_jobs,
)
from src.datahub.control.polling import (
    _extract_producer_result as _extract_producer_result,
)
from src.datahub.control.polling import (
    poll_downloader_jobs as poll_downloader_jobs,
)
