from pipelines.zeno_api import Subscription


def make_subscription(
    email, dashboard_id, aoi_id, aoi_type="admin", dataset="integrated_alerts"
):
    return Subscription(
        subscription_id=f"sub-{dashboard_id}",
        dashboard_id=dashboard_id,
        user_id=f"user-{email}",
        user_email=email,
        aoi_type=aoi_type,
        aoi_id=aoi_id,
        dataset=dataset,
    )
