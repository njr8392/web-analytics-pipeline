SELECT event_name, COUNT(*) AS events
FROM {{ ref('stg_events') }}
GROUP BY 1
ORDER BY 2 DESC

/* Check different event types 

Result
event_name	events
1	page_view	477520
2	user_engagement	401428
3	scroll	183220
4	view_item	150458
5	session_start	131836
6	first_visit	96816
7	view_promotion	69430
8	add_to_cart	35347
9	select_item	18409
10	begin_checkout	18177
11	view_search_results	9476
12	add_shipping_info	8278
13	add_payment_info	5933
14	select_promotion	3490
15	purchase	2434
16	click	466
17	view_item_list	7   */
