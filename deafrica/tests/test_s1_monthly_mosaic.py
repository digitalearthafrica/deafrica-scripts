import json
import shutil
from datetime import datetime, timezone
from unittest.mock import Mock

import numpy as np
import pytest
import rasterio
from botocore.exceptions import ClientError
from click.testing import CliRunner
from rasterio.transform import from_origin

from deafrica.data.cdse_pipelines import s1_monthly_mosaic as mm


@pytest.mark.parametrize(
    "now, expected",
    [
        (
            datetime(2026, 12, 1, tzinfo=timezone.utc),
            [("2026", f"{m:02}") for m in range(6, 12)],
        ),
        (
            datetime(2027, 1, 31, tzinfo=timezone.utc),
            [("2026", f"{m:02}") for m in range(7, 13)],
        ),
        (
            datetime(2026, 3, 1, tzinfo=timezone.utc),
            [("2025", f"{m:02}") for m in range(9, 13)]
            + [("2026", "01"), ("2026", "02")],
        ),
    ],
)
def test_six_completed_months_exclude_current_month(now, expected):
    assert mm.months_to_sync(None, 6, now) == expected


@pytest.fixture
def sync_mocks(monkeypatch):
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 1, tzinfo=timezone.utc)

    monkeypatch.setattr(mm, "datetime", FrozenDatetime)
    mocks = {}
    for name in [
        "load_africa_extent",
        "cdse_client",
        "dst_client",
        "list_month_tiles",
        "african_tiles",
        "process_tile",
    ]:
        mocks[name] = Mock()
        monkeypatch.setattr(mm, name, mocks[name])
    mocks["list_month_tiles"].return_value = []
    mocks["african_tiles"].return_value = [("tile", "39NUD")]
    mocks["process_tile"].return_value = {"tile": "tile", "status": "synced"}
    return mocks


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["--date", "2026-10", "--months-back", "6"],
        ["--months-back", "0"],
        ["--months-back", "-1"],
        ["--date", "2026-13"],
        ["--date", "2026-00"],
        ["--date", "0000-01"],
        ["--date", "October"],
    ],
)
def test_invalid_selection_fails_before_external_access(sync_mocks, args):
    result = CliRunner().invoke(mm.cli, args)
    assert result.exit_code == 2, result.output
    sync_mocks["cdse_client"].assert_not_called()
    sync_mocks["load_africa_extent"].assert_not_called()


def test_unpublished_months_are_rechecked_each_run(sync_mocks):
    runner = CliRunner()
    first = runner.invoke(mm.cli, ["--months-back", "6"])
    assert first.exit_code == 0, first.output
    reports = json.loads(first.output)["months"]
    assert [r["month"] for r in reports] == [f"2026-{m:02}" for m in range(6, 12)]
    assert all(r["status"] == "not_available" for r in reports)
    sync_mocks["process_tile"].assert_not_called()

    # October appears on the next weekly check, after being absent before.
    sync_mocks["list_month_tiles"].side_effect = lambda src, bucket, year, month: (
        ["tile"] if month == "10" else []
    )
    second = runner.invoke(mm.cli, ["--months-back", "6"])
    assert second.exit_code == 0, second.output
    october = json.loads(second.output)["months"][4]
    assert october["month"] == "2026-10"
    assert october["summary"] == {"synced": 1}
    assert sync_mocks["list_month_tiles"].call_count == 12


def test_listing_failure_is_reported_and_later_months_are_checked(sync_mocks):
    sync_mocks["list_month_tiles"].side_effect = [
        ClientError({"Error": {"Code": "AccessDenied"}}, "ListObjectsV2"),
        ["tile"],
    ]
    result = CliRunner().invoke(mm.cli, ["--months-back", "2"])
    assert result.exit_code == 1
    reports = json.loads(result.output)["months"]
    assert reports[0]["status"] == "error"
    assert "AccessDenied" in reports[0]["error"]
    assert reports[1]["summary"] == {"synced": 1}


@pytest.mark.parametrize("status", ["error", "missing_source"])
def test_tile_failure_does_not_prevent_later_months(sync_mocks, status):
    sync_mocks["list_month_tiles"].return_value = ["tile"]
    sync_mocks["process_tile"].side_effect = [
        {"tile": "tile", "status": status},
        {"tile": "tile", "status": "synced"},
    ]
    result = CliRunner().invoke(mm.cli, ["--months-back", "2"])
    assert result.exit_code == 1
    assert json.loads(result.output)["months"][1]["summary"] == {"synced": 1}


@pytest.mark.parametrize("date", ["2024-01", "2024-01-15"])
def test_explicit_date_preserves_old_month_backfills(sync_mocks, date):
    sync_mocks["list_month_tiles"].return_value = ["tile"]
    result = CliRunner().invoke(mm.cli, ["--date", date])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["month"] == "2024-01"
    assert sync_mocks["list_month_tiles"].call_args.args[-2:] == ("2024", "01")


def test_explicit_unpublished_month_still_fails(sync_mocks):
    result = CliRunner().invoke(mm.cli, ["--date", "2026-10"])
    assert result.exit_code == 1
    assert json.loads(result.output)["status"] == "not_available"


def test_backfill_dry_run_does_not_access_destination_or_copy_tiles(sync_mocks):
    sync_mocks["list_month_tiles"].return_value = ["tile"]
    result = CliRunner().invoke(mm.cli, ["--months-back", "6", "--dry-run"])
    assert result.exit_code == 0, result.output
    assert len(json.loads(result.output)["months"]) == 6
    sync_mocks["dst_client"].assert_not_called()
    sync_mocks["process_tile"].assert_not_called()


@pytest.mark.parametrize("code", ["404", "NoSuchKey", "NotFound"])
def test_head_recognises_missing_objects(code):
    s3 = Mock()
    s3.head_object.side_effect = ClientError({"Error": {"Code": code}}, "HeadObject")
    assert mm._head(s3, "bucket", "key") is None


@pytest.mark.parametrize("code", ["403", "AccessDenied", "500", "SlowDown"])
def test_head_preserves_access_and_service_errors(code):
    s3 = Mock()
    s3.head_object.side_effect = ClientError({"Error": {"Code": code}}, "HeadObject")
    with pytest.raises(ClientError):
        mm._head(s3, "bucket", "key")


def test_partial_tile_retry_and_late_tile_are_synced_without_reupload(
    tmp_path, monkeypatch
):
    tif = tmp_path / "tile.tif"
    with rasterio.open(
        tif,
        "w",
        driver="GTiff",
        height=2,
        width=2,
        count=1,
        dtype="uint8",
        crs="EPSG:32639",
        transform=from_origin(300000, 100000, 20, 20),
    ) as ds:
        ds.write(np.zeros((1, 2, 2), dtype="uint8"))
    data = tif.read_bytes()
    destination = {}
    source_ready = False
    source, target = Mock(), Mock()

    def missing():
        return ClientError({"Error": {"Code": "404"}}, "HeadObject")

    def source_head(Bucket, Key):
        if Key.endswith("VH.tif") and not source_ready:
            raise missing()
        return {"ContentLength": len(data)}

    def target_head(Bucket, Key):
        if Key not in destination:
            raise missing()
        return {"ContentLength": len(destination[Key])}

    def upload(path, bucket, key, **kwargs):
        destination[key] = data

    def put(Bucket, Key, Body, **kwargs):
        destination[Key] = Body

    source.head_object.side_effect = source_head
    source.download_file.side_effect = lambda bucket, key, path: shutil.copyfile(
        tif, path
    )
    target.head_object.side_effect = target_head
    target.upload_file.side_effect = upload
    target.put_object.side_effect = put
    monkeypatch.setattr(mm, "fetch_userdata", lambda *args: {})
    monkeypatch.setattr(
        mm, "african_tiles", lambda names, geom: [(n, "39NUD") for n in names]
    )
    listing = Mock(return_value=["first-tile"])
    monkeypatch.setattr(mm, "list_month_tiles", listing)

    def run():
        return mm.sync_month(
            source,
            target,
            "2026",
            "10",
            "eodata",
            "destination",
            None,
            None,
            None,
            1,
            False,
            False,
        )

    assert run()["summary"] == {"missing_source": 1}
    assert not any(k.endswith("metadata.json") for k in destination)
    assert target.upload_file.call_count == 1  # VV only

    source_ready = True
    assert run()["summary"] == {"synced": 1}
    assert target.upload_file.call_count == 2  # VV retained; only VH uploaded
    assert len([k for k in destination if k.endswith("metadata.json")]) == 1

    listing.return_value = ["first-tile", "late-tile"]
    assert run()["summary"] == {"exists": 1, "synced": 1}
    assert target.upload_file.call_count == 4  # Only the new tile's two assets
    source.download_file.reset_mock()
    assert run()["summary"] == {"exists": 2}
    source.download_file.assert_not_called()


def test_destination_access_error_is_a_tile_failure():
    source, target = Mock(), Mock()
    target.head_object.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied"}}, "HeadObject"
    )
    result = mm.process_tile(
        source, target, "tile", "39NUD", "2026", "10", "eodata", "destination", False
    )
    assert result["status"] == "error"
    source.download_file.assert_not_called()
    target.put_object.assert_not_called()
