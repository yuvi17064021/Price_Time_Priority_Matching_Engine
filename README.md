# Limit Order Book (Price-Time Priority)

Implement a single-instrument limit order book with **price-time priority**, the matching engine at the core of an exchange or an internal simulator. At each price, the order that arrived first fills first.

## Problem Statement

You receive a list of order messages, in arrival order. Each message is a limit order or a cancel:

- A **limit order** carries an `order_id`, a `side` (buy or sell), an integer `price` in ticks, and a positive integer `qty`. The `order_id` values of limit orders are unique.
- A **cancel** carries the `order_id` to remove: it removes the order's remaining quantity from the book. Cancelling an unknown, fully filled, or already-cancelled order is a no-op.

Each message is a `Message` struct, declared in the scaffold. The tests build the stream with it, so keep it as it is:

```cpp
struct Message {
    std::string kind;        // "limit" or "cancel"
    long long order_id = 0;
    char side = 0;           // 'B' or 'S'; unused on a cancel
    long long price = 0;
    long long qty = 0;
};
```

A limit order is `{"limit", 1, 'S', 101, 5}` and a cancel is `{"cancel", 1}`.

### Matching Rules

1. An incoming buy crosses while its price is `>=` the best (lowest) ask price; an incoming sell crosses while its price is `<=` the best (highest) bid price.
2. While the incoming order has remaining quantity and the book crosses, it fills against resting orders at the best opposite price first, and within a price level in FIFO order of arrival (time priority).
3. Each fill trades `min(incoming remaining, resting remaining)` and executes at the **resting order's price**, not the incoming order's.
4. A resting order partially filled keeps its queue position for the remainder. When the incoming order stops crossing (or the opposite side empties), any remaining quantity rests on the book at its limit price, joining the back of that price level's queue.

### Function Signature

Implement `process_orders(orders)` returning the fills in execution order, each fill holding `buy_order_id`, `sell_order_id`, `price`, and `qty`, regardless of which side was the incoming order:

```cpp
std::vector<std::tuple<long long, long long, long long, long long>> process_orders(
    const std::vector<Message>& orders);
```

Each fill is `{buy_order_id, sell_order_id, price, qty}`.

## Examples

```cpp
process_orders({{"limit", 1, 'S', 101, 5}, {"limit", 2, 'S', 100, 3}, {"limit", 3, 'B', 101, 6}});
// {{3, 2, 100, 3}, {3, 1, 101, 3}}
// The buy for 6 lifts the best ask (100) first, then the 101 ask; each fill
// prices at the resting order's price.

process_orders({{"limit", 1, 'B', 100, 4}, {"limit", 2, 'B', 100, 2}, {"limit", 3, 'S', 100, 5}});
// {{1, 3, 100, 4}, {2, 3, 100, 1}}
// The sell for 5 hits the 100 bid level in time priority: order 1 fully,
// then order 2 partially; order 2 keeps 1 lot resting at 100.
```

## Constraints

- Up to 6 × 10⁵ messages.
- Prices are positive integers; multiple orders may rest at the same price.
- The hidden performance test builds a book with tens of thousands of live resting orders while a steady stream of marketable orders sweeps it. The book is seeded with 12,000 live price levels. Rescanning all resting orders (or all price levels) to find the best price on every event will not finish in time: keep price levels in a structure with cheap best-price access, and FIFO queues within each level.
- Orders never self-match-protect: an order may trade with any resting order, whatever its id.

## Solution (C++)

```cpp
#include <queue>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

using namespace std;
// One message of the stream. kind is "limit" or "cancel"; a cancel carries
// only order_id. Keep this struct as it is: the tests build the stream with it.

struct Message {
    string kind;
    long long order_id = 0;
    char side = 0;
    long long price = 0;
    long long qty = 0;
};

vector<tuple<long long, long long, long long, long long>> process_orders(
    const vector<Message>& orders) {
    using Entry = tuple<long long, long long, long long>;
    // price, seq, id seq if -ve for bid
    priority_queue<Entry> bid;
    priority_queue<Entry, vector<Entry>, greater<Entry>> ask;
    unordered_map<long long, long long> rem_qty;
    vector<tuple<long long, long long, long long, long long>> fills;

    for(long long seq=0;seq<orders.size();seq++){
        auto m = orders[seq];
        if(m.kind=="cancel"){
            rem_qty.erase(m.order_id);
            continue;
        }
        rem_qty[m.order_id]=m.qty;
        if(m.side=='B')
            bid.push({m.price, -seq, m.order_id});
        else
            ask.push({m.price, seq, m.order_id});
        // Matching
        while(!bid.empty() && !ask.empty()){
            // Pop those orders which are cancelled from bid and ask
            while(!bid.empty() && rem_qty.find(get<2>(bid.top()))==rem_qty.end())
                bid.pop();
            while(!ask.empty() && rem_qty.find(get<2>(ask.top()))==rem_qty.end())
                ask.pop();
            // Empty bid or ask then there is no matching possible so pop
            if(bid.empty() || ask.empty())
                break;
            // Start Matching
            auto [bid_price, b_seq, bid_id] = bid.top();
            auto [ask_price, a_seq, ask_id] = ask.top();
            // No matcing possible if ask price > bid price
            if(ask_price>bid_price)
                break;
            // If matching possible the find qty and price of matching
            long long match_qty=min(rem_qty[bid_id], rem_qty[ask_id]);
            long long match_price= (m.side=='B') ? ask_price : bid_price;
            // Update remaining qty and erase and pop if qty = 0
            rem_qty[bid_id]-=match_qty;
            rem_qty[ask_id]-=match_qty;
            if(rem_qty[bid_id]==0){
                rem_qty.erase(bid_id);
                bid.pop();
            }
            if(rem_qty[ask_id]==0){
                rem_qty.erase(ask_id);
                ask.pop();
            }
            // fill
            fills.push_back(make_tuple(bid_id, ask_id, match_price, match_qty));
        }

    }
    return fills;
}
```
