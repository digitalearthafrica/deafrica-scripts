import os
import json
import shutil

import boto3
import moto
import pytest
import numpy as np
import pystac
import rasterio
from botocore.exceptions import ClientError
from click.testing import CliRunner
from rasterio.io import MemoryFile
from rasterio.transform import from_origin
from rasterio.windows import Window

from deafrica.data.chirps import (
    check_values,
    cli_daily,
    cli_monthly,
    crop_chirps_africa,
    download_and_cog_chirps,
    download_chirps_source,
)
from deafrica.tests.conftest import TEST_DATA_DIR

TEST_BUCKET_NAME = "test-bucket"
TEST_REGION = "ap-southeast-2"

YEAR = "2018"
MONTH = "09"
DAY = "09"


def get_test_file(is_daily: bool, use_gz: bool = True) -> str:
    """Return full path to local test file."""
    chirps_dir = TEST_DATA_DIR / "chirps"
    if is_daily:
        if use_gz:
            return str(chirps_dir / "chirps-v2.0.2018.09.09.tif.gz")
        else:
            return str(chirps_dir / "chirps-v2.0.2018.08.08.tif")
    else:
        if use_gz:
            return str(chirps_dir / "chirps-v2.0.2018.09.tif.gz")
        else:
            return str(chirps_dir / "chirps-v2.0.2018.08.tif")


@moto.mock_s3
def test_one_month():
    s3_client, s3_dst = bucket_create()
    local_file = get_test_file(is_daily=False, use_gz=True)

    download_and_cog_chirps(
        YEAR, MONTH, s3_dst, overwrite=True, test_local_file=local_file
    )
    check_s3_paths(s3_client, f"chirps-v2.0_{YEAR}.{MONTH}")


@moto.mock_s3
def test_one_day():
    s3_client, s3_dst = bucket_create()
    local_file = get_test_file(is_daily=True, use_gz=True)

    download_and_cog_chirps(
        YEAR, MONTH, s3_dst, day=DAY, overwrite=True, test_local_file=local_file
    )
    check_s3_paths(s3_client, f"{YEAR}/{MONTH}/chirps-v2.0_{YEAR}.{MONTH}.{DAY}")


@moto.mock_s3
def test_one_month_non_gz():
    s3_client, s3_dst = bucket_create()
    local_file = get_test_file(is_daily=False, use_gz=False)

    download_and_cog_chirps(
        YEAR, MONTH, s3_dst, overwrite=True, test_local_file=local_file
    )
    check_s3_paths(s3_client, f"chirps-v2.0_{YEAR}.{MONTH}")


@moto.mock_s3
def test_one_day_non_gz():
    s3_client, s3_dst = bucket_create()
    local_file = get_test_file(is_daily=True, use_gz=False)

    download_and_cog_chirps(
        YEAR, MONTH, s3_dst, day=DAY, overwrite=True, test_local_file=local_file
    )
    check_s3_paths(s3_client, f"{YEAR}/{MONTH}/chirps-v2.0_{YEAR}.{MONTH}.{DAY}")


def bucket_create():
    try:
        s3_client = boto3.client("s3", region_name=TEST_REGION)
        s3_client.create_bucket(
            Bucket=TEST_BUCKET_NAME,
            CreateBucketConfiguration={"LocationConstraint": TEST_REGION},
        )
    except ClientError:
        pass
    return s3_client, f"s3://{TEST_BUCKET_NAME}"


def test_check_values_month_without_day():
    assert check_values("2026", "10") == ("2026", "10", None)
    assert check_values("2026", "9", "5") == ("2026", "09", "05")


def _assert_single_get(httpserver):
    assert len(httpserver.log) >= 1
    for request, _response in httpserver.log:
        assert request.method == "GET"
        assert request.headers.get("Range") is None
        assert request.headers.get("User-Agent") == "Mozilla/5.0"


def test_download_chirps_source_one_get(httpserver):
    httpserver.expect_oneshot_request("/chirps.tif.gz").respond_with_data(b"rainfall")

    local_path = download_chirps_source(httpserver.url_for("/chirps.tif.gz"))
    try:
        with open(local_path, "rb") as handle:
            assert handle.read() == b"rainfall"
        assert local_path.endswith(".tif.gz")
    finally:
        os.remove(local_path)

    assert len(httpserver.log) == 1
    _assert_single_get(httpserver)


def test_download_chirps_source_404(httpserver):
    httpserver.expect_oneshot_request("/missing.tif.gz").respond_with_data(
        b"", status=404
    )

    assert download_chirps_source(httpserver.url_for("/missing.tif.gz")) is None
    assert len(httpserver.log) == 1
    _assert_single_get(httpserver)


def test_download_chirps_source_retries_429(httpserver, monkeypatch):
    monkeypatch.setattr("deafrica.data.chirps.time.sleep", lambda _seconds: None)
    httpserver.expect_oneshot_request("/chirps.tif.gz").respond_with_data(
        b"", status=429
    )
    httpserver.expect_oneshot_request("/chirps.tif.gz").respond_with_data(b"rainfall")

    local_path = download_chirps_source(httpserver.url_for("/chirps.tif.gz"))
    try:
        with open(local_path, "rb") as handle:
            assert handle.read() == b"rainfall"
    finally:
        os.remove(local_path)

    assert len(httpserver.log) == 2
    _assert_single_get(httpserver)


def check_s3_paths(s3_client, path):
    out_data = f"{path}.tif"
    out_stac = f"{path}.stac-item.json"
    assert s3_client.head_object(Bucket=TEST_BUCKET_NAME, Key=out_data)
    assert s3_client.head_object(Bucket=TEST_BUCKET_NAME, Key=out_stac)


@pytest.fixture
def v3_monthly_source(tmp_path):
    values = np.arange(256, dtype="float32").reshape(16, 16)
    values[0, 0] = -9999
    values[0, 1] = 0
    path = tmp_path / "monthly.tif"
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=16,
        height=16,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(-20, 40, 0.05, 0.05),
    ) as destination:
        destination.write(values, 1)
    return path


@pytest.fixture
def v3_daily_source(tmp_path):
    # Include a two-pixel border so the test detects a wrong crop offset.
    values = np.tile(np.arange(1504, dtype="float32") % 101, (1604, 1))
    values[10, 10] = -9999
    values[11, 11] = 0
    values[12, 12] = 7.125
    path = tmp_path / "daily.tif"
    spacing = float(np.float32(0.05))
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=1504,
        height=1604,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(-20.1, 40.1, spacing, spacing),
        compress="deflate",
    ) as destination:
        destination.write(values, 1)
    return path


def read_stac(s3_client, key):
    item = json.loads(
        s3_client.get_object(Bucket=TEST_BUCKET_NAME, Key=key)["Body"].read()
    )
    pystac.Item.from_dict(item)
    return item


@moto.mock_s3
def test_v3_monthly_pixels_dates_and_metadata(v3_monthly_source):
    client, destination = bucket_create()
    download_and_cog_chirps(
        "2024", "2", destination, version="3.0", test_local_file=str(v3_monthly_source)
    )
    stem = "chirps-v3.0_2024.02"
    item = read_stac(client, f"{stem}.stac-item.json")
    properties = item["properties"]
    assert properties["odc:product"] == "rainfall_chirps_monthly_v3"
    assert properties["chirps:version"] == "3.0"
    assert properties["chirps:maturity"] == "final"
    assert properties["start_datetime"] == "2024-02-01T00:00:00Z"
    assert properties["end_datetime"] == "2024-02-29T23:59:59Z"
    source = next(link for link in item["links"] if link["rel"] == "derived_from")
    assert source["href"].endswith("/monthly/africa/tifs/chirps-v3.0.2024.02.tif")
    assert source["type"] == pystac.MediaType.GEOTIFF
    body = client.get_object(Bucket=TEST_BUCKET_NAME, Key=f"{stem}.tif")["Body"].read()
    with rasterio.open(v3_monthly_source) as original, MemoryFile(body) as mem:
        with mem.open() as result:
            np.testing.assert_array_equal(result.read(1), original.read(1))
            assert result.nodata == -9999
            assert result.read(1, masked=True).mask[0, 0]
            assert not result.read(1, masked=True).mask[0, 1]
            assert result.transform == original.transform


@moto.mock_s3
def test_v3_daily_crop_preserves_pixels_and_leap_day(v3_daily_source):
    client, destination = bucket_create()
    download_and_cog_chirps(
        "2024",
        "02",
        destination,
        day="29",
        version="3.0",
        test_local_file=str(v3_daily_source),
    )
    stem = "2024/02/chirps-v3.0.rnl_2024.02.29"
    item = read_stac(client, f"{stem}.stac-item.json")
    assert item["properties"]["odc:product"] == "rainfall_chirps_daily_rnl_v3"
    assert item["properties"]["chirps:disaggregation"] == "rnl"
    assert item["properties"]["datetime"] == "2024-02-29T00:00:00Z"
    assert item["properties"]["end_datetime"] == "2024-02-29T23:59:59Z"
    assert item["assets"]["rainfall"]["href"].endswith(f"{stem}.tif")
    body = client.get_object(Bucket=TEST_BUCKET_NAME, Key=f"{stem}.tif")["Body"].read()
    with rasterio.open(v3_daily_source) as original, MemoryFile(body) as mem:
        with mem.open() as result:
            window = Window(2, 2, 1500, 1600)
            np.testing.assert_array_equal(
                result.read(1), original.read(1, window=window)
            )
            assert (result.width, result.height) == (1500, 1600)
            assert result.transform == original.window_transform(window)
            assert result.nodata == -9999
            assert result.read(1, masked=True).mask[8, 8]
            assert not result.read(1, masked=True).mask[9, 9]


@moto.mock_s3
def test_v3_rerun_skips_complete_pair_and_repairs_missing_data(
    v3_monthly_source, monkeypatch, tmp_path
):
    client, destination = bucket_create()
    calls = []

    def download(href):
        calls.append(href)
        path = tmp_path / "download.tif"
        shutil.copyfile(v3_monthly_source, path)
        return str(path)

    monkeypatch.setattr("deafrica.data.chirps.download_chirps_source", download)
    kwargs = dict(year="2024", month="02", s3_dst=destination, version="3.0")
    download_and_cog_chirps(**kwargs)
    first = read_stac(client, "chirps-v3.0_2024.02.stac-item.json")
    download_and_cog_chirps(**kwargs)
    assert len(calls) == 1
    client.delete_object(Bucket=TEST_BUCKET_NAME, Key="chirps-v3.0_2024.02.tif")
    download_and_cog_chirps(**kwargs)
    assert len(calls) == 2
    repaired = read_stac(client, "chirps-v3.0_2024.02.stac-item.json")
    assert repaired["id"] == first["id"]
    check_s3_paths(client, "chirps-v3.0_2024.02")
    objects = client.list_objects_v2(Bucket=TEST_BUCKET_NAME)["Contents"]
    assert len(objects) == 2


@moto.mock_s3
def test_v3_missing_source_does_not_probe_gzip(monkeypatch):
    _, destination = bucket_create()
    calls = []
    monkeypatch.setattr(
        "deafrica.data.chirps.download_chirps_source", lambda href: calls.append(href)
    )
    with pytest.raises(SystemExit):
        download_and_cog_chirps("2024", "02", destination, version="3.0")
    assert calls == [
        "https://data.chc.ucsb.edu/products/CHIRPS/v3.0/monthly/africa/tifs/chirps-v3.0.2024.02.tif"
    ]


@pytest.mark.parametrize(
    "year,month,day,version",
    [
        ("2024", "02", "30", "3.0"),
        ("1980", "01", None, "3.0"),
        ("2024", "02", None, "4.0"),
    ],
)
def test_invalid_v3_request_fails_before_io(year, month, day, version):
    with pytest.raises(ValueError):
        download_and_cog_chirps(year, month, "s3://unused", day=day, version=version)


def test_crop_rejects_source_without_africa_coverage(v3_monthly_source):
    with pytest.raises(ValueError, match="does not cover"):
        crop_chirps_africa(str(v3_monthly_source))


@pytest.mark.parametrize(
    "command,product,day",
    [
        (cli_monthly, "rainfall_chirps_monthly_v3", None),
        (cli_daily, "rainfall_chirps_daily_rnl_v3", "29"),
    ],
)
def test_v3_cli_chooses_matching_development_destination(
    monkeypatch, command, product, day
):
    calls = []
    monkeypatch.setattr(
        "deafrica.data.chirps.download_and_cog_chirps",
        lambda **kwargs: calls.append(kwargs),
    )
    args = ["--chirps-version", "3.0", "--year", "2024", "--month", "02"]
    if day:
        args += ["--day", day]
    result = CliRunner().invoke(command, args)
    assert result.exit_code == 0, result.output
    assert calls[0]["version"] == "3.0"
    assert calls[0]["s3_dst"] == f"s3://deafrica-data-dev-af/{product}/"
