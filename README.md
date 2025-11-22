# actix-sample

The system models a simplified cloud platform that periodically releases virtual‑machine capacity 
while users compete for that capacity by placing bids. The task is to build a small HTTP service 
that records those bids and allocates **integer** virtual‑machine hours ("VM‑hours") whenever new 
supply appears.

* `volume` – whole‑number VM‑hours requested.
* `price`  – whole‑number maximum price *per* VM‑hour.
* `username` – unique identifier of the bidder.

A separate endpoint, called by the **cloud provider**, deposits additional VM‑hours into the system.
When supply arrives, the service must allocate it to outstanding bids according to the rules below.

## Allocation Rules

1. **Highest price wins** – allocate to bids in descending `price` order.
2. **FIFO inside price level** – if two bids have the same price, the one that arrived first is filled first.
3. **Partial fills** – if current supply cannot fully satisfy the next bid, allocate as much as possible and keep the remainder in the order book.
4. **Unused supply** – any capacity left after all bids have been examined remains available for future bids.

### Example

Sequence of events:

* **t1:** User 1 bids 100 h @ 3
* **t2:** User 2 bids 150 h @ 2
* **t3:** User 3 bids 50 h @ 4
* **t4:** Provider adds 250 h supply

Allocation at **t4**:

* 50 h → User 3
* 100 h → User 1
* 100 h → User 2 (bid still open for 50 h)

---

## 3. HTTP Interface

* **POST `/buy`**

  * Body: `{"username":"u1","volume":100,"price":3}`
  * Registers a bid.
  * Always responds with **200 OK** (response body ignored).

* **POST `/sell`**

  * Body: `{"volume":250}`
  * Adds supply.
  * Always responds with **200 OK** (body ignored).

* **GET `/allocation?username=u1`**

  * Returns the integer VM‑hours already allocated to the given user, e.g. `150`.
  * Responds with **200 OK** or an appropriate `4xx` on error.
