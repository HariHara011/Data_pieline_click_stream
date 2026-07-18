import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

# Configuration
KAFKA_BROKER = "localhost:29092"
TOPIC_NAME = "user_events"

# Synthetic Data Pools
USER_IDS = [f"user_{i}" for i in range(100, 200)]
EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase", "logout"]
PAGES = ["/home", "/product_details", "/cart", "/checkout", "/confirmation", "/search"]
IP_POOL = [f"192.168.1.{random.randint(1, 254)}" for _ in range(50)]

def generate_event():
    """Generates a random clickstream event dictionary."""
    user_id = random.choice(USER_IDS)
    event_type = random.choice(EVENT_TYPES)
    
    # Context-aware pages (e.g. confirmation only makes sense on purchase/checkout)
    if event_type == "purchase":
        page = "/confirmation"
    elif event_type == "add_to_cart":
        page = "/cart"
    else:
        page = random.choice(PAGES)
        
    return {
        "user_id": user_id,
        "event_type": event_type,
        "page": page,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "ip_address": random.choice(IP_POOL)
    }

def main():
    print(f"Connecting to Kafka broker at {KAFKA_BROKER}...")
    try:
        # Create Kafka Producer
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("Successfully connected! Starting event generation...")
        print("Press Ctrl+C to stop the simulator.")
        
        while True:
            event = generate_event()
            producer.send(TOPIC_NAME, value=event)
            # Flush immediately to ensure low latency
            producer.flush()
            
            print(f"Sent event: {event}")
            # Sleep between 0.5 and 2 seconds to simulate realistic flow
            time.sleep(random.uniform(0.5, 2.0))
            
    except KeyboardInterrupt:
        print("\nSimulator stopped by user.")
    except Exception as e:
        print(f"\nAn error occurred: {e}")
        print("Please ensure your Docker containers are running using 'docker-compose up -d'.")

if __name__ == "__main__":
    main()
