""

from __future__ import annotations

import pytest

from fleet_core.conformance.checks import (
    CONFORMANCE_CHECKS,
    CONSTRUCTION_CHECKS,
    DRY_WRITE_CHECKS,
    P3_TRANSITIONS,
    SkipCheck,
)

@pytest.mark.parametrize(
    "name,fn", CONSTRUCTION_CHECKS, ids=[n for n, _ in CONSTRUCTION_CHECKS])
def test_construction(name, fn):
    fn()

@pytest.mark.parametrize(
    "name,fn", CONFORMANCE_CHECKS, ids=[n for n, _ in CONFORMANCE_CHECKS])
def test_conformance(fresh_ctx, name, fn):
    try:
        fn(fresh_ctx)
    except SkipCheck as e:
        pytest.skip(str(e))

def test_raw_adapter_constructs_offline(venue_name):
    from fleet_core.conformance.bindings import (
        BindingUnavailable,
        get_binding,
    )
    binding = get_binding(venue_name)
    smoke = getattr(binding, "smoke_construct", None)
    if smoke is None:
        pytest.skip("binding %s has no smoke_construct" % venue_name)
    try:
        proof = smoke()
    except BindingUnavailable as e:
        pytest.skip(str(e))
    assert proof

@pytest.mark.parametrize("transition", P3_TRANSITIONS)
def test_crash_at_transition_recovers(transition):
    pytest.skip(
        "P3 placeholder: kill -9 at %r must leave no naked position and no "
        "phantom/missing trades.db row after restart reconcile — lands with "
        "the fleet_core entry state machine (P3)" % transition)

@pytest.mark.parametrize(
    "name,fn", DRY_WRITE_CHECKS, ids=[n for n, _ in DRY_WRITE_CHECKS])
def test_dry_write_isolation(fresh_dry_ctx, name, fn):
    try:
        fn(fresh_dry_ctx)
    except SkipCheck as e:
        pytest.skip(str(e))

@pytest.mark.parametrize("transition", P3_TRANSITIONS)
def test_crash_at_transition_journal_consistent(transition):
    pytest.skip(
        "P3 placeholder: journal/exchange consistency after crash at %r "
        "(pending-row present or absent exactly per transition) — lands "
        "with the fleet_core entry state machine (P3)" % transition)
