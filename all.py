# SPA Lab Programs

Install: `pip install confluent-kafka` (Kafka must be running on `localhost:9092`).

## 1(a) Hello World producer

```python
# 1(a) Producer: Hello World to demo.topic (no key)
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})

for i in range(1, 11):
    producer.produce("demo.topic", value=f"Hello World {i}")
    print(f"Sent: Hello World {i}")

producer.flush()
```

## 1(b) Hello World consumer

```python
# 1(b) Consumer: read demo.topic and print
from confluent_kafka import Consumer

consumer = Consumer({"bootstrap.servers": "localhost:9092",
                     "group.id": "demo-group",
                     "auto.offset.reset": "earliest",
                     "allow.auto.create.topics": True})
consumer.subscribe(["demo.topic"])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        print(f"Received: {msg.value().decode()}  (partition={msg.partition()}, offset={msg.offset()})")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
```

## 2. Asynchronous producer with callback

```python
# 2. Asynchronous producer with delivery callback
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})

def callback(err, msg):
    if err:
        print("Delivery failed:", err)
    else:
        print(f"[CALLBACK] Delivered '{msg.value().decode()}' partition={msg.partition()} offset={msg.offset()}")

for i in range(1, 11):
    producer.produce("async-topic", value=f"Message {i}", callback=callback)  # returns immediately
    print(f"Sent Message {i} (not yet confirmed)")

producer.flush()  # waits and runs the callbacks
```

## 3. IoT sensor producer

```python
# 3. IoT sensor producer: JSON serialization + temperature alert
import json, random, time
from confluent_kafka import Producer

THRESHOLD = 40
producer = Producer({"bootstrap.servers": "localhost:9092"})

try:
    while True:
        data = {"sensor_id": f"sensor-{random.randint(1, 3)}",
                "temperature": round(random.uniform(25, 50), 2),
                "humidity": round(random.uniform(30, 90), 2)}
        producer.produce("iot-sensor-data", key=data["sensor_id"], value=json.dumps(data))
        producer.poll(0)
        print("Sent:", data)
        if data["temperature"] > THRESHOLD:
            print("  ALERT! High temperature:", data["temperature"])
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
```

## 4. IoT sensor consumer

```python
# 4. IoT sensor consumer: JSON deserialization + temperature alert
import json
from confluent_kafka import Consumer

THRESHOLD = 40
consumer = Consumer({"bootstrap.servers": "localhost:9092",
                     "group.id": "iot-group",
                     "auto.offset.reset": "earliest",
                     "allow.auto.create.topics": True})
consumer.subscribe(["iot-sensor-data"])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        data = json.loads(msg.value())
        print("Received:", data)
        if data["temperature"] > THRESHOLD:
            print(f"  ALERT! {data['sensor_id']} temperature {data['temperature']}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
```

## 5. Reliable payment producer

```python
# 5. Reliable payment producer: acks, retries, batching
import json, random
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092",
                     "acks": "all",               # wait for all replicas
                     "retries": 5,                # resend on failure
                     "retry.backoff.ms": 500,
                     "enable.idempotence": True,  # no duplicates on retry
                     "linger.ms": 100,            # wait to form a batch
                     "batch.size": 16384})        # max batch bytes

def callback(err, msg):
    if err:
        print("FAILED:", err)
    else:
        print(f"ACK: {msg.value().decode()} partition={msg.partition()} offset={msg.offset()}")

for i in range(1, 11):
    txn = {"txn_id": i, "amount": random.randint(100, 5000), "status": "SUCCESS"}
    producer.produce("payments", key=str(i), value=json.dumps(txn), callback=callback)

producer.flush()
```

## 6. Transactional producer

```python
# 6. Transactional producer: debit and credit succeed or fail together
#    python prog6_transactional_producer.py          -> commit
#    python prog6_transactional_producer.py fail     -> abort
import sys
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092",
                     "transactional.id": "card-txn"})
producer.init_transactions()
producer.begin_transaction()
try:
    producer.produce("debit-events", value="DEBIT 500 from customer")
    print("Debit sent")
    if "fail" in sys.argv:
        raise Exception("failure before credit")
    producer.produce("credit-events", value="CREDIT 500 to merchant")
    print("Credit sent")
    producer.commit_transaction()
    print("Transaction COMMITTED")
except Exception as e:
    producer.abort_transaction()
    print("Transaction ABORTED:", e)
```

## 7. Manual commit consumer (at-least-once)

```python
# 7. At-least-once consumer with manual offset commit
#    python prog7_manual_commit_consumer.py crash   -> stops before commit
#    python prog7_manual_commit_consumer.py         -> same order comes again
import sys
from confluent_kafka import Consumer, Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})
for i in range(1, 6):
    producer.produce("orders", value=f"Order {i}")
producer.flush()

consumer = Consumer({"bootstrap.servers": "localhost:9092",
                     "group.id": "order-group",
                     "auto.offset.reset": "earliest",
                     "enable.auto.commit": False})
consumer.subscribe(["orders"])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        print("Processing:", msg.value().decode())
        if "crash" in sys.argv:
            print("CRASH before commit!")
            break
        consumer.commit(message=msg, asynchronous=False)
        print("  Committed offset", msg.offset())
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
```

## 8. Streams word count

```python
# 8. Streams word count: type sentences, see running counts
#    Stateless: lower + split.   Stateful: count per word.
#    text-input -> process -> word-count-output
from confluent_kafka import Producer, Consumer

producer = Producer({"bootstrap.servers": "localhost:9092"})
consumer = Consumer({"bootstrap.servers": "localhost:9092",
                     "group.id": "wordcount-group",
                     "auto.offset.reset": "earliest",
                     "allow.auto.create.topics": True})
consumer.subscribe(["text-input"])
counts = {}

try:
    while True:
        text = input("Enter sentence (empty to quit): ")
        if not text:
            break
        producer.produce("text-input", value=text)
        producer.flush()

        msg = None
        while msg is None or msg.error():
            msg = consumer.poll(1.0)

        # drain everything waiting on the input topic
        while msg is not None:
            if not msg.error():
                for word in msg.value().decode().lower().split():   # stateless
                    counts[word] = counts.get(word, 0) + 1          # stateful
                    producer.produce("word-count-output", key=word, value=str(counts[word]))
            msg = consumer.poll(0.5)
        producer.flush()
        print("Word counts:", counts)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
```

## 9. Streams stock statistics

```python
# 9. Streams stock statistics: min, max, average per stock
#    stock-prices -> process -> stock-stats
import json, random, time
from confluent_kafka import Producer, Consumer

producer = Producer({"bootstrap.servers": "localhost:9092"})
consumer = Consumer({"bootstrap.servers": "localhost:9092",
                     "group.id": "stock-group",
                     "allow.auto.create.topics": True})
consumer.subscribe(["stock-prices"])
stats = {}

try:
    while True:
        # source: random price
        tick = {"symbol": random.choice(["TCS", "INFY", "WIPRO"]),
                "price": random.randint(100, 200)}
        producer.produce("stock-prices", key=tick["symbol"], value=json.dumps(tick))
        producer.flush()

        # stream processing
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error():
            data = json.loads(msg.value())
            symbol, price = data["symbol"], data["price"]
            s = stats.setdefault(symbol, {"min": price, "max": price, "sum": 0, "count": 0})
            s["min"] = min(s["min"], price)
            s["max"] = max(s["max"], price)
            s["sum"] += price
            s["count"] += 1
            result = f"{symbol}: price={price} min={s['min']} max={s['max']} avg={s['sum'] / s['count']:.2f}"
            producer.produce("stock-stats", key=symbol, value=result)
            print(result)
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    consumer.close()
```

## 10. Streams high-temperature alert

```python
# 10. Streams high-temperature alert
#     iot-sensor-data -> filter -> high-temp-alerts
import json, random, time
from confluent_kafka import Producer, Consumer

THRESHOLD = 40
producer = Producer({"bootstrap.servers": "localhost:9092"})
consumer = Consumer({"bootstrap.servers": "localhost:9092",
                     "group.id": "alert-group",
                     "allow.auto.create.topics": True})
consumer.subscribe(["iot-sensor-data"])

try:
    while True:
        # source: random sensor reading
        reading = {"sensor_id": f"sensor-{random.randint(1, 3)}",
                   "temperature": random.randint(25, 50)}
        producer.produce("iot-sensor-data", value=json.dumps(reading))
        producer.flush()

        # stream processing
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error():
            data = json.loads(msg.value())
            if data["temperature"] > THRESHOLD:
                alert = f"HIGH TEMPERATURE: {data['sensor_id']} = {data['temperature']}"
                producer.produce("high-temp-alerts", value=alert)
                print("ALERT ->", alert)
            else:
                print("Normal:", data)
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    consumer.close()
```
