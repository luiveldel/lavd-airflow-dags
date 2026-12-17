import os
import logging
from typing import Any

from airflow.decorators import task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

logger = logging.getLogger(__name__)


def upload_to_s3(
    *,
    task_id: str,
    bucket: str,
    local_path: str,
    remote_prefix: str,
    aws_conn_id: str = AwsBaseHook.default_conn_name,
) -> Any:
    """
    Uploads all files from a local directory to an S3 bucket, preserving
    the relative directory structure under remote_prefix.
    """

    @task(task_id=task_id)
    def _upload_to_s3(
        *,
        bucket: str,
        local_path: str,
        remote_prefix: str,
        conn_id: str,
    ) -> None:
        if not os.path.isdir(local_path):
            raise FileNotFoundError(f"Local path does not exist: {local_path}")

        s3_hook = S3Hook(aws_conn_id=conn_id, verify=None)
        uploaded_count = 0

        for root, _, files in os.walk(local_path):
            for filename in files:
                local_file = os.path.join(root, filename)
                # Calculate relative path from local_path to preserve structure in S3
                relative_path = os.path.relpath(local_file, local_path)
                remote_key = os.path.join(remote_prefix, relative_path).replace(
                    os.sep, "/"
                )

                logger.info(
                    f"Uploading local file {local_file} to s3://{bucket}/{remote_key}"
                )
                s3_hook.load_file(
                    filename=local_file,
                    key=remote_key,
                    bucket_name=bucket,
                    replace=True,
                )
                uploaded_count += 1

        if uploaded_count == 0:
            raise RuntimeError(f"No files found to upload in {local_path}")

        logger.info(f"Uploaded {uploaded_count} file(s) from {local_path} to s3://{bucket}/{remote_prefix}")

    return _upload_to_s3(
        bucket=bucket,
        local_path=local_path,
        remote_prefix=remote_prefix,
        conn_id=aws_conn_id,
    )
