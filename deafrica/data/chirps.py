import calendar
import json
import os
import sys
import tempfile
import time
from datetime import datetime, timezone
from typing import Optional, Tuple

import click
import pystac
import requests
import rasterio
from odc.apps.dc_tools._docs import odc_uuid
from odc.aws import s3_dump, s3_head_object
from pystac.utils import datetime_to_str
from rasterio.io import MemoryFile
from rasterio.windows import Window, from_bounds
from rio_cogeo import cog_translate
from rio_cogeo.profiles import cog_profiles
from rio_stac import create_stac_item

from deafrica.click_options import google_chat_url as google_chat_url_option
from deafrica.utils import send_google_chat_notification

from deafrica.logs import setup_logging

MONTHLY_URL_TEMPLATE = (
    "https://data.chc.ucsb.edu/products/CHIRPS/v2.0/africa_monthly/tifs/{in_file}"
)
DAILY_URL_TEMPLATE = "https://data.chc.ucsb.edu/products/CHIRPS/v2.0/africa_daily/tifs/p05/{year}/{in_file}"
MONTHLY_V3_URL_TEMPLATE = (
    "https://data.chc.ucsb.edu/products/CHIRPS/v3.0/monthly/africa/tifs/{in_file}"
)
DAILY_V3_URL_TEMPLATE = (
    "https://data.chc.ucsb.edu/products/CHIRPS/v3.0/daily/final/rnl/{year}/{in_file}"
)
# Match the provider's monthly Africa subset (west, south, east, north).
CHIRPS_AFRICA_BOUNDS = (-20.0, -40.0, 55.0, 40.0)
CHIRPS_USER_AGENT = "Mozilla/5.0"
# One GET per attempt. These pauses sit between retries of that same GET.
DOWNLOAD_RETRY_PAUSES_SECONDS = (15, 30, 60)

# Set log level to info
log = setup_logging()

log.info("Starting CHIRPS downloader")


def check_values(
    year: str, month: str, day: Optional[str] = None
) -> Tuple[str, str, Optional[str]]:
    # Assert that the year should be 4 characters long
    assert len(year) == 4, "Year should be 4 characters long"

    # Ensure the month is zero padded
    if len(month) == 1:
        month = f"0{month}"

    # As is the day, if it is provided
    if day is not None and len(day) == 1:
        day = f"0{day}"

    return year, month, day


def source_dataset_path(path: str) -> str:
    """GDAL path for a local CHIRPS file. Gzip is inflated locally."""
    if path.endswith(".gz"):
        return f"/vsigzip/{path}"
    return path


def crop_chirps_africa(path: str) -> MemoryFile:
    """Copy an Africa window on the source grid without resampling rainfall."""
    output = MemoryFile()
    try:
        with rasterio.open(path) as source:
            if source.crs != rasterio.crs.CRS.from_epsg(4326) or source.count != 1:
                raise ValueError("Expected a single-band EPSG:4326 CHIRPS raster")
            if source.transform.b or source.transform.d:
                raise ValueError("Expected a north-up CHIRPS raster")
            window = from_bounds(*CHIRPS_AFRICA_BOUNDS, transform=source.transform)
            # Source spacing is stored as float32, so nominal pixel boundaries
            # can be a few millionths of a degree away from integer offsets.
            window = Window(
                *(
                    round(value)
                    for value in (
                        window.col_off,
                        window.row_off,
                        window.width,
                        window.height,
                    )
                )
            )
            if (
                window.col_off < 0
                or window.row_off < 0
                or window.col_off + window.width > source.width
                or window.row_off + window.height > source.height
            ):
                raise ValueError("CHIRPS source does not cover the Africa subset")
            profile = source.profile.copy()
            profile.update(
                driver="GTiff",
                width=int(window.width),
                height=int(window.height),
                transform=source.window_transform(window),
                nodata=-9999,
            )
            with output.open(**profile) as destination:
                destination.write(source.read(window=window))
        return output
    except Exception:
        output.close()
        raise


def download_chirps_source(href: str) -> Optional[str]:
    """Download one CHIRPS file with a single GET per attempt.

    Returns a local temp path, or None when the server replies 404.
    Retries a 429 or 5xx response. Does not send Range requests.
    """
    headers = {"User-Agent": CHIRPS_USER_AGENT}
    attempts = len(DOWNLOAD_RETRY_PAUSES_SECONDS) + 1
    status_code = None

    for attempt in range(attempts):
        if attempt:
            pause = DOWNLOAD_RETRY_PAUSES_SECONDS[attempt - 1]
            log.warning(f"{href} returned {status_code}, retrying in {pause}s")
            time.sleep(pause)

        try:
            response = requests.get(
                href,
                headers=headers,
                timeout=120,
                stream=True,
                allow_redirects=True,
            )
        except requests.exceptions.RequestException as exc:
            log.error(f"Failed to download {href}: {exc}")
            if attempt == attempts - 1:
                sys.exit(1)
            status_code = "error"
            continue

        status_code = response.status_code
        if status_code == 404:
            response.close()
            log.info(f"Download {href} -> 404")
            return None
        if status_code == 429 or status_code >= 500:
            response.close()
            log.info(f"Download {href} -> {status_code}")
            if attempt == attempts - 1:
                log.error(f"{href} returned {status_code} after retries")
                sys.exit(1)
            continue

        local_path = None
        try:
            response.raise_for_status()
            suffix = ".tif.gz" if href.endswith(".tif.gz") else ".tif"
            with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as handle:
                local_path = handle.name
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        handle.write(chunk)
        except Exception:
            if local_path is not None and os.path.exists(local_path):
                os.remove(local_path)
            raise
        finally:
            response.close()

        log.info(f"Download {href} -> {status_code}")
        return local_path

    log.error(f"Failed to download {href}")
    sys.exit(1)


def download_and_cog_chirps(
    year: str,
    month: str,
    s3_dst: str,
    day: str = None,
    overwrite: bool = False,
    test_local_file: str = None,  # For offline testing
    google_chat_url: str = None,
    version: str = "2.0",
):
    # Cleaning and sanity checks
    if version not in ("2.0", "3.0"):
        raise ValueError("Supported CHIRPS versions are 2.0 and 3.0")
    year, month, day = check_values(year, month, day)
    datetime(int(year), int(month), int(day) if day is not None else 1)
    if version == "3.0" and int(year) < 1981:
        raise ValueError("CHIRPS v3 starts in 1981")
    s3_dst = s3_dst.rstrip("/")

    # Set up file strings. The remote file is chosen later with one GET.
    is_daily = day is not None
    monthly_url = MONTHLY_V3_URL_TEMPLATE if version == "3.0" else MONTHLY_URL_TEMPLATE
    daily_url = DAILY_V3_URL_TEMPLATE if version == "3.0" else DAILY_URL_TEMPLATE
    source_prefix = f"chirps-v{version}"
    if version == "3.0" and is_daily:
        source_prefix += ".rnl"
    if is_daily:
        # Set up a daily process
        plain_file = f"{source_prefix}.{year}.{month}.{day}.tif"
        in_file = plain_file if version == "3.0" else f"{plain_file}.gz"
        in_href = daily_url.format(year=year, in_file=in_file)

        file_base = f"{s3_dst}/{year}/{month}/{source_prefix}_{year}.{month}.{day}"
        out_data = f"{file_base}.tif"
        out_stac = f"{file_base}.stac-item.json"

        start_datetime = f"{year}-{month}-{day}T00:00:00Z"
        end_datetime = f"{year}-{month}-{day}T23:59:59Z"
        product_name = (
            "rainfall_chirps_daily_rnl_v3"
            if version == "3.0"
            else "rainfall_chirps_daily"
        )
    else:
        # Set up a monthly process
        plain_file = f"{source_prefix}.{year}.{month}.tif"
        in_file = plain_file if version == "3.0" else f"{plain_file}.gz"
        in_href = monthly_url.format(in_file=in_file)

        file_base = f"{s3_dst}/{source_prefix}_{year}.{month}"
        out_data = f"{file_base}.tif"
        out_stac = f"{file_base}.stac-item.json"

        _, end = calendar.monthrange(int(year), int(month))
        start_datetime = f"{year}-{month}-01T00:00:00Z"
        end_datetime = f"{year}-{month}-{end}T23:59:59Z"
        product_name = (
            "rainfall_chirps_monthly_v3"
            if version == "3.0"
            else "rainfall_chirps_monthly"
        )

        # Set to 15 for the STAC metadata
        day = 15

    downloaded_path = None
    africa_source = None
    try:
        if test_local_file is not None:
            in_data = source_dataset_path(test_local_file)
            log.info(f"TEST MODE: Using local test file {test_local_file}")
        else:
            if (
                not overwrite
                and s3_head_object(out_stac) is not None
                and s3_head_object(out_data) is not None
            ):
                log.info(f"Working on {in_file}")
                log.warning(f"File {out_stac} already exists. Skipping.")
                return

            downloaded_path = download_chirps_source(in_href)
            if downloaded_path is None and version == "2.0":
                log.warning("Couldn't find the gzipped file, trying the .tif")
                in_file = plain_file
                if is_daily:
                    in_href = daily_url.format(year=year, in_file=in_file)
                else:
                    in_href = monthly_url.format(in_file=in_file)
                downloaded_path = download_chirps_source(in_href)
            if downloaded_path is None:
                log.error(f"Source not available: {in_href}")
                sys.exit(1)
            in_data = source_dataset_path(downloaded_path)

        log.info(f"Working on {in_file}")
        if version == "3.0" and is_daily:
            africa_source = crop_chirps_africa(in_data)
            in_data = africa_source.name

        # COG and STAC
        with MemoryFile() as mem_dst:
            cog_translate(
                in_data,
                mem_dst.name,
                cog_profiles.get("deflate"),
                in_memory=True,
                nodata=-9999,
            )
            # Creating the STAC document with appropriate date range
            _, end = calendar.monthrange(int(year), int(month))
            item = create_stac_item(
                mem_dst,
                id=str(odc_uuid("chirps", version, [in_file])),
                with_proj=True,
                input_datetime=datetime(
                    int(year), int(month), int(day), tzinfo=timezone.utc
                ),
                properties={
                    "odc:processing_datetime": datetime_to_str(
                        datetime.now(timezone.utc)
                    ),
                    "odc:product": product_name,
                    "start_datetime": start_datetime,
                    "end_datetime": end_datetime,
                },
            )
            item.set_self_href(out_stac)
            if version == "3.0":
                item.properties.update(
                    {
                        "chirps:version": version,
                        "chirps:maturity": "final",
                    }
                )
                if is_daily:
                    item.properties["chirps:disaggregation"] = "rnl"
            # Manually redo the asset
            del item.assets["asset"]
            item.assets["rainfall"] = pystac.Asset(
                href=out_data,
                title=f"CHIRPS-v{version}"
                + (" rnl" if version == "3.0" and is_daily else ""),
                media_type=pystac.MediaType.COG,
                roles=["data"],
            )
            # Let's add a link to the source
            item.add_links(
                [
                    pystac.Link(
                        target=in_href,
                        title="Source file",
                        rel=pystac.RelType.DERIVED_FROM,
                        media_type=(
                            "application/gzip"
                            if in_href.endswith(".gz")
                            else pystac.MediaType.GEOTIFF
                        ),
                    )
                ]
            )

            # Dump the data to S3
            mem_dst.seek(0)
            log.info(f"Writing DATA to: {out_data}")
            s3_dump(mem_dst, out_data, ACL="bucket-owner-full-control")
            # Write STAC to S3
            log.info(f"Writing STAC to: {out_stac}")
            s3_dump(
                json.dumps(item.to_dict(), indent=2),
                out_stac,
                ContentType="application/json",
                ACL="bucket-owner-full-control",
            )
            # All done!
            log.info(f"Completed work on {in_file}")

    except Exception as e:
        message = f"Failed to handle {in_file} with error {e}"
        title = f"Chirps Rainfall {'Daily' if is_daily else 'Monthly'}"

        if google_chat_url is not None:
            send_google_chat_notification(google_chat_url, title, message)
        log.exception(message)

        exit(1)
    finally:
        if africa_source is not None:
            africa_source.close()
        if downloaded_path is not None and os.path.exists(downloaded_path):
            os.remove(downloaded_path)


@click.command("download-chirps-daily")
@click.option("--year", default="2020")
@click.option("--month", default="01")
@click.option("--day", default="01")
@click.option(
    "--s3_dst",
    default=None,
    help="Output S3 prefix; defaults to the matching development product.",
)
@click.option(
    "--chirps-version",
    "version",
    type=click.Choice(["2.0", "3.0"]),
    default="2.0",
    show_default=True,
)
@click.option("--overwrite", is_flag=True, default=False)
@google_chat_url_option
def cli_daily(
    year, month, day, s3_dst, overwrite, version, google_chat_url: str = None
):
    """Download CHIRPS daily rainfall, convert to COG and write to S3.

    Defaults to v2. Use --chirps-version 3.0 for final ERA5-disaggregated
    daily v3 data (rnl), available from 1981. V3 daily files are cropped
    to the provider's monthly Africa extent without resampling.
    """

    year, month, day = check_values(year, month, day)
    if s3_dst is None:
        product = (
            "rainfall_chirps_daily_rnl_v3"
            if version == "3.0"
            else "rainfall_chirps_daily"
        )
        s3_dst = f"s3://deafrica-data-dev-af/{product}/"

    download_and_cog_chirps(
        year=year,
        month=month,
        day=day,
        s3_dst=s3_dst,
        overwrite=overwrite,
        google_chat_url=google_chat_url,
        version=version,
    )


@click.command("download-chirps")
@click.option("--year", default="2020")
@click.option("--month", default="01")
@click.option(
    "--s3_dst",
    default=None,
    help="Output S3 prefix; defaults to the matching development product.",
)
@click.option(
    "--chirps-version",
    "version",
    type=click.Choice(["2.0", "3.0"]),
    default="2.0",
    show_default=True,
)
@click.option("--overwrite", is_flag=True, default=False)
@google_chat_url_option
def cli_monthly(year, month, s3_dst, overwrite, version, google_chat_url: str = None):
    """Download CHIRPS monthly Africa rainfall, convert to COG and write to S3.

    Defaults to v2. Use --chirps-version 3.0 for the final v3 Africa files,
    available from 1981. Supply --year, --month and optionally --s3_dst.
    """

    year, month, _ = check_values(year, month, None)
    if s3_dst is None:
        product = (
            "rainfall_chirps_monthly_v3"
            if version == "3.0"
            else "rainfall_chirps_monthly"
        )
        s3_dst = f"s3://deafrica-data-dev-af/{product}/"

    download_and_cog_chirps(
        year=year,
        month=month,
        s3_dst=s3_dst,
        overwrite=overwrite,
        google_chat_url=google_chat_url,
        version=version,
    )
