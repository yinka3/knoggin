from datetime import timezone
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError

from common.schema.settings import RootConfig
from common.utils import time_utils
from common.utils.time_utils import local_time, machine_zone, user_zone, zone_name


@pytest.fixture(autouse=True)
def _fresh_machine_zone():
    machine_zone.cache_clear()
    yield
    machine_zone.cache_clear()


@pytest.mark.unit
@pytest.mark.no_network
def test_timezone_setting_takes_an_iana_name_and_blank_means_unset():
    assert RootConfig.model_validate({"timezone": " America/New_York "}).timezone == "America/New_York"
    assert RootConfig.model_validate({"timezone": ""}).timezone is None
    assert RootConfig().timezone is None
    with pytest.raises(ValidationError, match="unknown timezone"):
        RootConfig.model_validate({"timezone": "Mars/Olympus_Mons"})


@pytest.mark.unit
@pytest.mark.no_network
def test_user_zone_is_utc_without_configuration(monkeypatch):
    from common.conf.manager import ConfigManager

    def not_loaded():
        raise RuntimeError("not initialized")

    monkeypatch.setattr(ConfigManager, "get", classmethod(lambda cls: not_loaded()))
    assert user_zone() is timezone.utc


@pytest.mark.unit
@pytest.mark.no_network
def test_user_zone_prefers_the_setting_then_this_machine(monkeypatch):
    from types import SimpleNamespace

    from common.conf.manager import ConfigManager

    config = SimpleNamespace(timezone="Asia/Tokyo")
    monkeypatch.setattr(
        ConfigManager, "get", classmethod(lambda cls: SimpleNamespace(config=config))
    )
    assert user_zone() == ZoneInfo("Asia/Tokyo")

    config.timezone = None
    monkeypatch.setenv("TZ", ":Europe/Paris")
    assert user_zone() == ZoneInfo("Europe/Paris")


@pytest.mark.unit
@pytest.mark.no_network
def test_machine_zone_reads_tz_then_localtime_then_falls_back_to_utc(monkeypatch):
    monkeypatch.setenv("TZ", "Not/AZone")
    monkeypatch.setattr(
        time_utils.os.path, "realpath", lambda path: "/usr/share/zoneinfo/America/Chicago"
    )
    assert machine_zone() == ZoneInfo("America/Chicago")

    machine_zone.cache_clear()
    monkeypatch.delenv("TZ")
    monkeypatch.setattr(time_utils.os.path, "realpath", lambda path: "/usr/share/zoneinfo/Bad/Zone")
    assert machine_zone() is timezone.utc

    machine_zone.cache_clear()
    monkeypatch.setattr(time_utils.os.path, "realpath", lambda path: "/etc/localtime")
    assert machine_zone() is timezone.utc


@pytest.mark.unit
@pytest.mark.no_network
def test_zone_names_and_local_times():
    assert zone_name(ZoneInfo("America/New_York")) == "America/New_York"
    assert zone_name(timezone.utc) == "UTC"
    # 02:30 UTC on May 23, 2023 is 22:30 on May 22 in New York (daylight time).
    sent = local_time(1684809000000, ZoneInfo("America/New_York"))
    assert sent.strftime("%Y-%m-%d %H:%M") == "2023-05-22 22:30"
