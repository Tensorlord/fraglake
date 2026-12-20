"""
Guard test for silver/__init__.py's __all__ list.

Regression coverage: __all__ previously listed names that did not
resolve on the silver package ('resolve_weapon_name',
'transform_damage_events_complete') plus a duplicate entry
('transform_item_class' appeared twice), which made `from silver import *`
raise AttributeError. This test asserts every __all__ name resolves, that
there are no duplicate entries, and that a star-import succeeds, so a future
edit to __all__ or the underlying imports can't silently reintroduce the
same class of bug.

This is a pure package-metadata check: it does not require a Spark session
or any bronze/silver data, so it collects and runs in every environment.
"""

import collections

import silver


def test_all_is_nonempty():
    assert isinstance(silver.__all__, list)
    assert len(silver.__all__) > 0


def test_all_entries_resolve():
    missing = [name for name in silver.__all__ if not hasattr(silver, name)]
    assert missing == [], f"__all__ entries that do not resolve: {missing}"


def test_all_has_no_duplicates():
    counts = collections.Counter(silver.__all__)
    duplicates = sorted(name for name, count in counts.items() if count > 1)
    assert duplicates == [], f"__all__ has duplicate entries: {duplicates}"


def test_star_import_does_not_raise():
    # exec so this doesn't pollute the test module's own namespace/imports.
    exec("from silver import *", {})
