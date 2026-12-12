{{ config(severity='warn') }}

/*
    Orders handed to the carrier BEFORE the payment approval was recorded.

    Severity: warn. Companion to assert_delivery_milestones_in_order, which
    keeps error severity for the physically impossible orderings only.

    First real run: 1,359 of 99,441 orders (1.37%), median gap 17 hours, p95 about 4 days.
    That is the signature of asynchronous event recording, not corruption: a
    Brazilian boleto settles in one to three business days, so a seller can ship
    before the approval row is written. It is also why seller_handover_days is
    allowed to go negative in _olist__intermediate.yml.

    The count is what is being monitored. If it grows well beyond about 1.4% of
    orders, or the typical gap stretches from hours to weeks, the timestamps are
    no longer just recorded late and someone needs to look.
*/

select
    order_id,
    order_approved_at,
    order_handed_to_carrier_at,
    round(timestamp_diff(order_approved_at, order_handed_to_carrier_at, hour) / 24.0, 3)
        as approval_after_handover_days

from {{ ref('int_order_delivery') }}
where order_handed_to_carrier_at < order_approved_at
