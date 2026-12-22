from pipelines.subscription_emails import subscriptions
from pipelines.test.unit.subscription_emails.conftest import make_subscription

AOI_TYPES = ["admin", "custom"]


def test_email_subscriptions_keeps_the_datasets_on_covered_aoi_types():
    admin = make_subscription("a@x.org", "d1", "BRA.16", dataset="viirs")
    custom = make_subscription("a@x.org", "d2", "8f0c", "custom", dataset="viirs")
    other_dataset = make_subscription("a@x.org", "d3", "BRA.16")
    other_type = make_subscription("a@x.org", "d4", "x", "concession", "viirs")

    handled, skipped = subscriptions.email_subscriptions(
        [admin, custom, other_dataset, other_type], "viirs", AOI_TYPES
    )

    assert handled == [admin, custom]
    assert skipped == [other_dataset, other_type]


def test_email_subscriptions_leaves_revision_suffix_out_of_admin_aoi_ids():
    handled, _ = subscriptions.email_subscriptions(
        [
            make_subscription("a@x.org", "d1", "BRA.22.10_2"),
            make_subscription("a@x.org", "d2", "BRA"),
            make_subscription("a@x.org", "d4", "BRA.16.137.1_1"),
            # Not an admin AOI, so kept as is.
            make_subscription("a@x.org", "d3", "my_area_2", aoi_type="custom"),
        ],
        "integrated_alerts",
        AOI_TYPES,
    )

    assert [(s.aoi_type, s.aoi_id) for s in handled] == [
        ("admin", "BRA.22.10"),
        ("admin", "BRA"),
        ("admin", "BRA.16.137.1"),
        ("custom", "my_area_2"),
    ]


def test_aoi_ids_are_grouped_by_their_type():
    subscribed = [
        make_subscription("a@x.org", "d1", "BRA.16"),
        make_subscription("b@x.org", "d2", "BRA.16"),
        make_subscription("a@x.org", "d3", "8f0c-saved", aoi_type="custom"),
    ]

    assert subscriptions.group_aoi_ids_by_type(subscribed) == {
        "admin": ["BRA.16"],
        "custom": ["8f0c-saved"],
    }


def test_aoi_types_are_grouped_by_subscriber():
    subscribed = [
        make_subscription("a@x.org", "d1", "BRA.16"),
        make_subscription("a@x.org", "d2", "8f0c-saved", aoi_type="custom"),
        make_subscription("a@x.org", "d3", "PER.17"),
        make_subscription("b@x.org", "d4", "PER.17"),
    ]

    assert subscriptions.group_aoi_types_by_email(subscribed) == {
        "a@x.org": ["admin", "custom"],
        "b@x.org": ["admin"],
    }
