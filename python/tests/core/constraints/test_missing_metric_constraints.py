"""Regression tests for ``ConstraintsBuilder.add_constraint`` missing-metric handling (#1609).

``add_constraint`` used to silently drop a constraint whose metric does not
resolve on the target column (``logger.warning`` + ``return self``) even when
``ignore_missing`` was left at its default ``False``, while the sibling
missing-column case raised ``ValueError`` under the same guard. When every
constraint in the set was dropped, ``Constraints.validate()`` returned a
vacuous ``True`` and ``report()`` an empty list.
"""

import pandas as pd
import pytest
from whylogs.core.constraints import ConstraintsBuilder
from whylogs.core.constraints.factories import (
    condition_meets,
    condition_count_below,
    frequent_strings_in_reference_set,
    n_most_common_items_in_set,
)
from whylogs.core.dataset_profile import DatasetProfile


@pytest.fixture
def profile_view():
    profile = DatasetProfile()
    profile.track(pandas=pd.DataFrame({"frac": [0.1, 0.2, 0.3, 0.4], "val": [1, 2, 3, 4]}))
    return profile.view()


@pytest.mark.parametrize(
    "constraint_factory",
    [
        # frequent_items is not attached to Fractional columns by StandardResolver
        lambda: frequent_strings_in_reference_set("frac", {"a", "b"}),
        lambda: n_most_common_items_in_set("frac", 1, {"a"}),
        # condition_count only exists if the schema configures condition counts
        lambda: condition_meets("val", "always_true"),
        lambda: condition_count_below("frac", "always_true", 1),
    ],
)
def test_add_constraint_missing_metric_raises(profile_view, constraint_factory):
    """A constraint whose metric does not resolve must raise, mirroring the
    missing-column branch, instead of being silently dropped."""
    builder = ConstraintsBuilder(dataset_profile_view=profile_view)
    with pytest.raises(ValueError):
        builder.add_constraint(constraint_factory(), ignore_missing=False)


def test_add_constraint_missing_metric_ignore_missing_true_still_added(profile_view):
    """With ``ignore_missing=True`` the constraint is still added and then
    fails visibly in validate()/report() (documented opt-out, unchanged)."""
    builder = ConstraintsBuilder(dataset_profile_view=profile_view)
    builder.add_constraint(frequent_strings_in_reference_set("frac", {"a", "b"}), ignore_missing=True)
    constraints = builder.build()
    assert not constraints.validate()
    report = constraints.report()
    assert len(report) == 1
    assert report[0][1] == 0  # passed count


def test_add_constraint_missing_column_still_raises(profile_view):
    """The pre-existing missing-column ValueError is untouched."""
    builder = ConstraintsBuilder(dataset_profile_view=profile_view)
    with pytest.raises(ValueError):
        builder.add_constraint(frequent_strings_in_reference_set("nonexistent", {"a"}), ignore_missing=False)


def test_valid_constraints_still_validate(profile_view):
    """Sanity check that resolvable constraints are unaffected."""
    builder = ConstraintsBuilder(dataset_profile_view=profile_view)
    builder.add_constraint(n_most_common_items_in_set("val", 1, {1}))
    constraints = builder.build()
    assert len(constraints.report()) == 1
