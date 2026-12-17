from __future__ import annotations

from quality.expectations import ExpectationSuite


def service_requests_suite() -> ExpectationSuite:
    return (
        ExpectationSuite("gold_service_requests_suite")
        .expect_column_values_to_not_be_null("request_id")
        .expect_column_values_to_be_unique("request_id")
        .expect_column_values_to_not_be_null("customer_id")
        .expect_column_values_to_not_be_null("issue_type")
        .expect_column_values_to_be_in_set(
            "status",
            {"created", "dispatched", "arrived", "in_progress", "completed", "cancelled"},
        )
        .expect_column_values_to_be_in_set("priority", {"low", "normal", "high", "urgent"})
        .expect_column_values_to_be_between("response_time_sec", min_value=0, allow_null=True)
        .expect_column_values_to_be_between("estimated_cost", min_value=0, allow_null=True)
        .expect_column_values_to_be_between("longitude", min_value=-180, max_value=180)
        .expect_column_values_to_be_between("latitude", min_value=-90, max_value=90)
    )


def drivers_suite() -> ExpectationSuite:
    return (
        ExpectationSuite("gold_drivers_suite")
        .expect_column_values_to_not_be_null("driver_id")
        .expect_column_values_to_be_unique("driver_id")
        .expect_column_values_to_not_be_null("name")
        .expect_column_values_to_be_in_set("status", {"available", "busy", "offline"})
        .expect_column_values_to_be_between("rating", min_value=1.0, max_value=5.0)
    )


def parts_suite() -> ExpectationSuite:
    return (
        ExpectationSuite("gold_parts_suite")
        .expect_column_values_to_not_be_null("part_id")
        .expect_column_values_to_be_unique("part_id")
        .expect_column_values_to_not_be_null("sku")
        .expect_column_values_to_be_unique("sku")
        .expect_column_values_to_be_between("unit_price", min_value=0.0, allow_null=False)
        .expect_column_values_to_be_between("stock_qty", min_value=0, allow_null=False)
    )


def search_events_suite() -> ExpectationSuite:
    return (
        ExpectationSuite("gold_search_events_suite")
        .expect_column_values_to_not_be_null("event_id")
        .expect_column_values_to_be_unique("event_id")
        .expect_column_values_to_not_be_null("session_id")
        .expect_column_values_to_not_be_null("query_text")
        .expect_column_values_to_be_between("result_count", min_value=0, allow_null=False)
        .expect_column_values_to_be_between("latency_ms", min_value=0.0, allow_null=False)
    )


SUITES_BY_ENTITY = {
    "service_requests": service_requests_suite,
    "drivers": drivers_suite,
    "parts": parts_suite,
    "search_events": search_events_suite,
}
