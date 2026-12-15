"""The freshness SLO must exceed what the pipeline adds before a record can be read."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from featureforge.spec.model import FeatureSpec

SPECS = Path(__file__).resolve().parents[2] / "feature_repo" / "specs"
PLAY_COUNT = SPECS / "user_play_count_1h.yaml"


def _raw(slo: str) -> dict:
    raw = yaml.safe_load(PLAY_COUNT.read_text(encoding="utf-8"))
    raw["freshness_slo"] = slo
    return raw


def test_a_slo_below_the_watermark_delay_is_rejected() -> None:
    with pytest.raises(ValidationError, match="freshness_slo"):
        FeatureSpec.model_validate(_raw("5m"))


def test_a_slo_equal_to_watermark_delay_plus_slide_is_rejected() -> None:
    with pytest.raises(ValidationError, match="watermark_delay"):
        FeatureSpec.model_validate(_raw("11m"))


def test_a_slo_just_above_watermark_delay_plus_slide_is_accepted() -> None:
    spec = FeatureSpec.model_validate(_raw("12m"))

    assert spec.freshness_slo > spec.lateness.watermark_delay + spec.window.slide


@pytest.mark.parametrize("path", sorted(SPECS.glob("*.yaml")), ids=lambda p: p.name)
def test_every_shipped_spec_can_report_ok(path: Path) -> None:
    spec = FeatureSpec.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))

    assert spec.freshness_slo > spec.lateness.watermark_delay + spec.window.slide
