"""Every analytics GET response must be able to report a failed analysis: the
models forbid extra fields, so one without error_code would answer with a 500."""

import importlib
import pkgutil

import pytest

import app.models.land_change as land_change
from app.models.common.analysis import (
    AnalysisErrorCode,
    AnalysisStatus,
    AnalyticsOut,
)


def _response_data_models():
    for module_info in pkgutil.iter_modules(land_change.__path__):
        module = importlib.import_module(f"{land_change.__name__}.{module_info.name}")
        for model in vars(module).values():
            if (
                isinstance(model, type)
                and model.__module__ == module.__name__
                and {"result", "message", "status"}
                <= set(getattr(model, "model_fields", {}))
            ):
                yield model


@pytest.mark.parametrize("model", _response_data_models(), ids=lambda m: m.__name__)
def test_model_can_report_a_failed_analysis(model):
    failed = AnalyticsOut(
        status=AnalysisStatus.failed,
        error_code=AnalysisErrorCode.area_too_small,
        message="Geometry is too small.",
    )

    data = model(**failed.model_dump())

    assert data.error_code == AnalysisErrorCode.area_too_small
    assert data.result is None
