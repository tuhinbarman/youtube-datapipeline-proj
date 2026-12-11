
"""
S3 Bronze Layer - Local File Ingestion

Features:
- Recursive local directory scanning
- S3 uploads with preserved directory structure
- Multipart uploads for large files
- Automatic retries for transient failures
- Concurrent multipart transfers
- Rotating application logs
- Dry-run support
- Per-file error handling
- Ingestion summary
"""

import os
import sys
import argparse
import logging
import mimetypes

from pathlib import Path
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

import boto3

from botocore.config import Config
from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    NoCredentialsError
)

from dotenv import load_dotenv
from boto3.s3.transfer import TransferConfig


# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

LOG_DIR = Path("logs")
LOG_FILE = LOG_DIR / "s3_bronze_ingestion.log"

MULTIPART_THRESHOLD = 100 * 1024 * 1024  # 100 MB
MULTIPART_CHUNKSIZE = 16 * 1024 * 1024   # 16 MB

MAX_CONCURRENCY = 5
MAX_ATTEMPTS = 5

BASE_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

EXTENSION_FOLDERS = {
    ".csv": "raw_statistics",
    ".json": "raw_statistics_reference_data",
}


load_dotenv(os.path.join(BASE_DIR, ".env"))


# --------------------------------------------------
# 2. LOGGING CONFIGURATION
# --------------------------------------------------

def setup_logger():

    LOG_DIR.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("s3_bronze_ingestion")
    logger.setLevel(logging.INFO)

    # Avoid duplicate handlers
    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | "
        "%(name)s | %(message)s"
    )

    # Console logging
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)

    # Rotating file logging
    file_handler = RotatingFileHandler(
        LOG_FILE,
        maxBytes=10 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger


logger = setup_logger()


# --------------------------------------------------
# 3. AWS S3 CLIENT
# --------------------------------------------------

def create_s3_client(region):

    try:

        access_key = os.getenv("S3_BRONZE_ACCESS_KEY")
        secret_key = os.getenv("S3_BRONZE_SECRET_KEY")
        print(secret_key,access_key)
        # session_token = os.getenv("AWS_SESSION_TOKEN")

        if not access_key or not secret_key:
            raise NoCredentialsError()

        config = Config(
            retries={
                "mode": "standard",
                "total_max_attempts": MAX_ATTEMPTS
            },
            connect_timeout=10,
            read_timeout=120,
            max_pool_connections=MAX_CONCURRENCY + 2
        )

        session = boto3.Session(
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            # aws_session_token=session_token,
            region_name=region
        )

        s3_client = session.client(
            "s3",
            config=config
        )

        logger.info("AWS S3 client initialized successfully")

        return s3_client

    except NoCredentialsError:
        logger.exception("AWS credentials are missing")
        raise

    except (BotoCoreError, ClientError):
        logger.exception("Failed to initialize S3 client")
        raise


# --------------------------------------------------
# 4. UPLOAD CONFIGURATION
# --------------------------------------------------

def create_transfer_config():

    return TransferConfig(
        multipart_threshold=MULTIPART_THRESHOLD,
        multipart_chunksize=MULTIPART_CHUNKSIZE,
        max_concurrency=MAX_CONCURRENCY,
        use_threads=True
    )


# --------------------------------------------------
# 5. GENERATE S3 OBJECT KEY
# --------------------------------------------------

def extract_region(file_path):

    filename = file_path.name

    # Extract region before underscore or 'videos'
    if "_" in filename:
        return filename.split("_")[0]

    if "videos" in filename.lower():
        return filename.split("videos")[0]

    raise ValueError(
        f"Unable to identify region: {filename}"
    )

def generate_s3_key(
    file_path,
    source_directory,
    prefix,
    run_id
):

    folder = EXTENSION_FOLDERS.get(file_path.suffix.lower())

    if folder is None:
        raise ValueError(
            f"Unsupported file type '{file_path.suffix}': {file_path.name}"
        )

    region = extract_region(file_path)

    return f"youtube/{folder}/{region}/{file_path.name}"


# --------------------------------------------------
# 6. UPLOAD SINGLE FILE
# --------------------------------------------------

def upload_file(
    s3_client,
    file_path,
    source_directory,
    bucket_name,
    prefix,
    run_id,
    transfer_config,
    dry_run=False,
    encryption=None
):

    try:

        s3_key = generate_s3_key(
            file_path,
            source_directory,
            prefix,
            run_id
        )

        file_size = file_path.stat().st_size

        if dry_run:

            logger.info(
                "[DRY RUN] Would upload %s -> s3://%s/%s",
                file_path,
                bucket_name,
                s3_key
            )

            return True

        logger.info(
            "Starting upload: %s | Size: %s bytes",
            file_path,
            file_size
        )

        content_type, _ = mimetypes.guess_type(
            str(file_path)
        )

        extra_args = {
            "Metadata": {
                "source-relative-path":
                    file_path.relative_to(
                        source_directory
                    ).as_posix()
            }
        }

        if content_type:
            extra_args["ContentType"] = content_type

        if encryption:
            extra_args["ServerSideEncryption"] = encryption

        s3_client.upload_file(
            Filename=str(file_path),
            Bucket=bucket_name,
            Key=s3_key,
            ExtraArgs=extra_args,
            Config=transfer_config
        )

        logger.info(
            "UPLOAD SUCCESS | s3://%s/%s",
            bucket_name,
            s3_key
        )

        return True

    except (ClientError, BotoCoreError, OSError):
        logger.exception(
            "UPLOAD FAILED | File: %s",
            file_path
        )

        return False

    except Exception:
        logger.exception(
            "UNEXPECTED ERROR | File: %s",
            file_path
        )

        return False


# --------------------------------------------------
# 7. SCAN LOCAL DIRECTORY
# --------------------------------------------------

def get_files(source_directory):

    files = []

    for path in source_directory.rglob("*"):

        # Do not follow symbolic links
        if path.is_symlink():
            logger.warning(
                "Skipping symbolic link: %s",
                path
            )
            continue

        if path.is_file():
            files.append(path)

    return files


# --------------------------------------------------
# 8. MAIN INGESTION PROCESS
# --------------------------------------------------

def ingest_directory(
    source_directory,
    bucket_name,
    prefix,
    region,
    dry_run=False,
    encryption=None
):

    start_time = datetime.now(timezone.utc)

    run_id = start_time.strftime(
        "%Y%m%dT%H%M%SZ"
    )

    logger.info("=" * 60)
    logger.info("STARTING S3 BRONZE INGESTION")
    logger.info("Source directory: %s", source_directory)
    logger.info("S3 bucket: %s", bucket_name)
    logger.info("S3 prefix: %s", prefix)
    logger.info("Run ID: %s", run_id)
    logger.info("Dry run: %s", dry_run)
    logger.info("=" * 60)

    s3_client = create_s3_client(region)

    transfer_config = create_transfer_config()

    files = get_files(source_directory)

    total_files = len(files)
    successful_uploads = 0
    failed_uploads = 0

    total_bytes = sum(
        file.stat().st_size for file in files
    )

    logger.info("Total files discovered: %s", total_files)
    logger.info("Total data size: %s bytes", total_bytes)

    for index, file_path in enumerate(files, start=1):

        logger.info(
            "Processing file %s/%s",
            index,
            total_files
        )

        success = upload_file(
            s3_client=s3_client,
            file_path=file_path,
            source_directory=source_directory,
            bucket_name=bucket_name,
            prefix=prefix,
            run_id=run_id,
            transfer_config=transfer_config,
            dry_run=dry_run,
            encryption=encryption
        )

        if success:
            successful_uploads += 1
        else:
            failed_uploads += 1

    end_time = datetime.now(timezone.utc)

    duration = (end_time - start_time).total_seconds()

    logger.info("=" * 60)
    logger.info("INGESTION SUMMARY")
    logger.info("Run ID: %s", run_id)
    logger.info("Total files: %s", total_files)
    logger.info("Successful: %s", successful_uploads)
    logger.info("Failed: %s", failed_uploads)
    logger.info("Total size: %s bytes", total_bytes)
    logger.info("Duration: %.2f seconds", duration)
    logger.info("=" * 60)

    if failed_uploads:
        logger.error(
            "INGESTION COMPLETED WITH ERRORS"
        )
        return False

    logger.info("INGESTION COMPLETED SUCCESSFULLY")

    return True


# --------------------------------------------------
# 9. COMMAND LINE ARGUMENTS
# --------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Upload local files to S3 Bronze layer"
    )

    parser.add_argument(
        "--source",
        required=True,
        help="Local source directory"
    )

    parser.add_argument(
        "--bucket",
        required=True,
        help="S3 bucket name"
    )

    parser.add_argument(
        "--prefix",
        default="bronze",
        help="S3 Bronze layer prefix"
    )

    parser.add_argument(
        "--region",
        default=os.getenv("AWS_DEFAULT_REGION"),
        help="AWS region"
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview uploads without uploading"
    )

    parser.add_argument(
        "--encryption",
        choices=["AES256", "aws:kms"],
        default=None,
        help="Optional S3 server-side encryption"
    )

    args = parser.parse_args()

    source_directory = Path(args.source).expanduser().resolve()
    

    if not source_directory.exists():
        logger.error(
            "Source directory does not exist: %s",
            source_directory
        )
        return 1

    if not source_directory.is_dir():
        logger.error(
            "Source path is not a directory: %s",
            source_directory
        )
        return 1

    if not args.region:
        logger.error(
            "AWS region is required. Set AWS_DEFAULT_REGION "
            "or pass --region."
        )
        return 1

    try:

        success = ingest_directory(
            source_directory=source_directory,
            bucket_name=args.bucket,
            prefix=args.prefix,
            region=args.region,
            dry_run=args.dry_run,
            encryption=args.encryption
        )

        return 0 if success else 1

    except (ClientError, BotoCoreError, NoCredentialsError):
        logger.exception("INGESTION FAILED")
        return 1

    except Exception:
        logger.exception("UNEXPECTED INGESTION FAILURE")
        return 1


if __name__ == "__main__":
    sys.exit(main())
