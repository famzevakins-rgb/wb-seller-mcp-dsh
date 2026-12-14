---
name: wb-seller
description: Use this skill for any task touching the operator's own Wildberries seller cabinet — editing product cards, changing prices or discounts, FBS stock levels, replying to reviews, sales/finance statistics, or cost and margin calculations. Trigger on "вб кабинет", "личный кабинет wildberries", "поставь цену", "измени остаток", "ответь на отзывы", "сколько заработали", "посчитай маржу". Tools are named mcp__wbseller__*. Skip buyer-side catalogue questions — that is the ru-marketplace plugin.
---

# Wildberries seller cabinet

Read and guarded write access to the operator's own cabinet through the public
Seller API. Tools are `mcp__wbseller__*`. Unofficial project, not affiliated
with Wildberries; the operator is responsible for all writes made with their
token.

## Start here

`wb_account` — продавец, склады, число неотвеченных отзывов. Без него не
угадывай `warehouse_id` и не считай, что кабинет пустой.

## The write contract

Every mutating tool takes `apply` and defaults to a **dry run**. The contract:

1. Call with `apply` omitted or `false`. Show the operator the diff: old → new,
   delta, payload.
2. Only after an explicit "да/применяй" call the same tool with `apply: true`.
3. Never batch a write over more SKUs than the operator has seen.
4. `wb_prices_set` refuses a change larger than 50 % unless `allow_big_change`
   is also true. Do not set that flag on your own initiative — ask.

Writes are audited in `%USERPROFILE%\.wb-seller\state.db` (no token material).

## Units and money

- Prices in this API are **whole rubles**: `price_rub: 1300` means 1 300 ₽, not
  13.00 ₽ and not 1 300 000 копеек.
- `price_rub` is the price before the seller discount; `final_price_rub` is what
  the discount leaves. Quote the field the operator asked about and say which.
- A missing price is `null`, never 0.
- Margin from `wb_economics` excludes logistics, storage and acquiring; the
  finance report shows the real payouts. Say this when the number is used for a
  pricing decision.

## Stocks

`wb_stocks_get` / `wb_stocks_set` work per FBS warehouse and address items by
**barcode** (`sku`). You may pass `nm_id` and the server resolves the barcode,
but a barcode is what actually gets written. FBO stock is not available here.

## Reviews

- `wb_feedbacks_list` reads the queue; `wb_feedback_reply` answers one review and
  requires ≥ 5 characters.
- Automatic replies: configure once with `wb_autoreply_rules_set` (templates per
  rating, stop words, `max_per_run`, `mode: dry_run|apply`), preview with
  `wb_autoreply_run`, and schedule with `wb_autoreply_schedule`.
- Start autonomous replies in `dry_run`; switch to `apply` only when the operator
  has read a sample of at least ten would-be replies.
- Never reply to a review containing a refund, court or regulator threat — the
  built-in `skip_keywords` covers the common wording, and anything that looks
  like a dispute goes to the operator.

## Statistics

`wb_stats_orders` and `wb_stats_sales` take `date_from` (sales/orders are
rubles). `wb_finance_report` needs the first day of a closed week and returns
payouts, commission, logistics, storage, penalties and acquiring.

## Known pitfalls

- The token carries per-category rights; a `401/403` means that category is not
  enabled for it, not that the cabinet is empty.
- Rate limits are enforced by WB; the server paces calls and retries `429`, but a
  burst of card edits still needs spacing.
- `wb_cards_list` pages by cursor (`cursor_updated_at` + `cursor_nm_id` from the
  previous response).
- The scheduled autoreply worker runs only while DSH runs.
- Buyer-side data (public prices, reviews of competitors) belongs to the
  `ru-marketplace` plugin; do not mix the two sources in one number.
