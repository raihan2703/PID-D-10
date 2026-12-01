import pytest
from src.alerts.baseline import BaselineProfile, BaselineRepository


@pytest.fixture
def baseline_repo(tmp_path):
    db_file = tmp_path / "test_mysql_baseline.db"
    repo = BaselineRepository(f"sqlite:///{db_file}")
    repo.seed_default_data(num_floors=10, default_limit_kw=450.0)
    return repo


def test_contract_limit_default(baseline_repo):
    limit = baseline_repo.get_contract_limit_kw()
    assert limit == 450.0


def test_baseline_seeding_and_lookup(baseline_repo):
    # Weekday daytime (hour 10) for FLOOR-01: mean = 35 + 1.5*1 = 36.5, std = 4.0
    profile_day = baseline_repo.get_baseline("FLOOR-01", hour=10, is_weekend=False)
    assert profile_day.location_id == "FLOOR-01"
    assert profile_day.hour == 10
    assert not profile_day.is_weekend
    assert profile_day.mean_power_kw == 36.5
    assert profile_day.stddev_power_kw == 4.0

    # Weekday nighttime (hour 2) for FLOOR-01: mean = 8 + 0.5*1 = 8.5, std = 2.0
    profile_night = baseline_repo.get_baseline("FLOOR-01", hour=2, is_weekend=False)
    assert profile_night.mean_power_kw == 8.5
    assert profile_night.stddev_power_kw == 2.0


def test_load_all_baselines_cache(baseline_repo):
    all_profiles = baseline_repo.load_all_baselines()
    # 10 floors * 24 hours * 2 (weekday + weekend) = 480 profiles
    assert len(all_profiles) == 480
    assert ("FLOOR-05", 14, False) in all_profiles
