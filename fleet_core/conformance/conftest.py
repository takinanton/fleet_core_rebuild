""

from __future__ import annotations

import pytest

def pytest_addoption(parser):
    parser.addoption(
        "--venue", action="store", default="fake",
        help="binding to run the conformance suite against: "
             "fake (default, pure-python reference) | hl | pacifica | "
             "extended | nado")

@pytest.fixture(scope="session")
def venue_name(request):
    return request.config.getoption("--venue")

@pytest.fixture(scope="session")
def bound_ctx(venue_name):
    from fleet_core.conformance.bindings import (
        BindingUnavailable,
        get_binding,
    )
    try:
        binding = get_binding(venue_name)
        ctx = binding.build_context()
    except BindingUnavailable as e:
        pytest.skip("venue binding %r unavailable here: %s" % (venue_name, e))
        return
    yield ctx
    ctx.close()

@pytest.fixture
def fresh_ctx(bound_ctx):
    ""
    bound_ctx.reset()
    return bound_ctx

@pytest.fixture(scope="session")
def dry_bound_ctx(venue_name):
    ""
    from fleet_core.conformance.bindings import (
        BindingUnavailable,
        get_binding,
    )
    try:
        binding = get_binding(venue_name)
        ctx = binding.build_context(dry_run=True)
    except BindingUnavailable as e:
        pytest.skip("venue binding %r unavailable here: %s" % (venue_name, e))
        return
    except TypeError as e:
        pytest.skip("binding %r lacks a dry_run mode: %s" % (venue_name, e))
        return
    yield ctx
    ctx.close()

@pytest.fixture
def fresh_dry_ctx(dry_bound_ctx):
    dry_bound_ctx.reset()
    return dry_bound_ctx
