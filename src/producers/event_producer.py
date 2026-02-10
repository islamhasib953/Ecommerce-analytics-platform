"""
E-Commerce Event Producer
Generates realistic e-commerce events and sends them to Kafka
"""
import json
import random
import time
from datetime import datetime, timedelta
from typing import Dict, Tuple

from faker import Faker
from kafka.errors import KafkaError

from config import KafkaConfig, LoggingConfig, ProcessingConfig
from src.utils import get_kafka_producer, get_logger

logger = get_logger(__name__, LoggingConfig.PRODUCER_LOG)
fake = Faker()


class EcommerceEventProducer:
    """Generates and produces realistic e-commerce events to Kafka"""
    
    # Event weights (probability distribution)
    EVENT_WEIGHTS = {
        'PAGE_VIEW': 0.40,
        'PRODUCT_VIEW': 0.25,
        'SEARCH': 0.15,
        'ADD_TO_CART': 0.10,
        'REMOVE_FROM_CART': 0.03,
        'PURCHASE': 0.07
    }
    
    # Device types
    DEVICES = ['desktop', 'mobile', 'tablet']
    DEVICE_WEIGHTS = [0.45, 0.45, 0.10]
    
    # Browsers
    BROWSERS = ['Chrome', 'Firefox', 'Safari', 'Edge', 'Opera']
    
    # Operating Systems
    OS_LIST = ['Windows', 'macOS', 'iOS', 'Android', 'Linux']
    
    # Countries with weights
    COUNTRIES = {
        'US': 0.35, 'GB': 0.15, 'CA': 0.10, 'DE': 0.08,
        'FR': 0.07, 'AU': 0.06, 'IT': 0.05, 'ES': 0.05,
        'BR': 0.04, 'IN': 0.03, 'MX': 0.02
    }
    
    # Product categories
    CATEGORIES = [
        'Electronics', 'Clothing', 'Books', 'Home & Garden',
        'Sports', 'Toys', 'Beauty', 'Food', 'Automotive'
    ]
    
    def __init__(self):
        """Initialize the event producer"""
        self.producer = get_kafka_producer()
        self.topic = KafkaConfig.RAW_TOPIC
        self.active_sessions = {}
        self.customer_pool = [f"CUST_{i:06d}" for i in range(1, 100001)]
        self.product_pool = [f"PROD_{i:05d}" for i in range(1, 10001)]
        
        logger.info(f"🚀 Producer initialized - Topic: {self.topic}")
    
    def generate_session(self, customer_id: str) -> Dict:
        """Create a new session for a customer"""
        device_type = random.choices(self.DEVICES, weights=self.DEVICE_WEIGHTS)[0]
        country = random.choices(
            list(self.COUNTRIES.keys()),
            weights=list(self.COUNTRIES.values())
        )[0]
        
        session = {
            'session_id': fake.uuid4(),
            'device_type': device_type,
            'browser': random.choice(self.BROWSERS),
            'os': random.choice(self.OS_LIST),
            'country': country,
            'city': fake.city(),
            'ip_address': fake.ipv4(),
            'utm_source': random.choice(['google', 'facebook', 'instagram', 'email', 'direct']),
            'utm_medium': random.choice(['cpc', 'organic', 'social', 'email', 'referral']),
            'utm_campaign': f'campaign_{random.randint(1, 20):02d}',
            'cart_items': [],
            'cart_value': 0.0,
            'last_activity': datetime.now(),
            'viewed_products': []
        }
        
        self.active_sessions[customer_id] = session
        return session
    
    def select_event_type(self, session: Dict) -> str:
        """Select event type based on realistic user journey"""
        # New session - more likely to browse
        if len(session.get('viewed_products', [])) == 0:
            weights = [0.50, 0.30, 0.15, 0.03, 0.01, 0.01]
        # Has viewed products - more likely to add to cart
        elif len(session.get('cart_items', [])) == 0:
            weights = [0.20, 0.30, 0.10, 0.30, 0.05, 0.05]
        # Has items in cart - more likely to purchase
        else:
            weights = [0.10, 0.15, 0.05, 0.15, 0.10, 0.45]
        
        events = list(self.EVENT_WEIGHTS.keys())
        return random.choices(events, weights=weights)[0]
    
    def generate_event(self) -> Tuple[str, Dict]:
        """Generate a single e-commerce event"""
        # Select customer (80% existing, 20% new)
        if random.random() < 0.8 and self.active_sessions:
            customer_id = random.choice(list(self.active_sessions.keys()))
            session = self.active_sessions[customer_id]
        else:
            customer_id = random.choice(self.customer_pool)
            session = self.generate_session(customer_id)
        
        # Select event type
        event_type = self.select_event_type(session)
        
        # Generate event data
        event = self._create_event_data(event_type, customer_id, session)
        
        # Update session
        session['last_activity'] = datetime.now()
        
        return customer_id, event
    
    def _create_event_data(self, event_type: str, customer_id: str, session: Dict) -> Dict:
        """Create detailed event data based on event type"""
        base_event = {
            'event_id': fake.uuid4(),
            'event_type': event_type,
            'event_timestamp': datetime.now().isoformat(),
            'customer_id': customer_id,
            'session_id': session['session_id'],
            'device_type': session['device_type'],
            'browser': session['browser'],
            'os': session['os'],
            'country': session['country'],
            'city': session['city'],
            'ip_address': session['ip_address'],
            'page_url': fake.url(),
            'referrer_url': fake.url() if random.random() < 0.7 else None,
            'utm_source': session['utm_source'],
            'utm_medium': session['utm_medium'],
            'utm_campaign': session['utm_campaign'],
        }
        
        # Add event-specific data
        if event_type in ['PRODUCT_VIEW', 'ADD_TO_CART', 'PURCHASE']:
            product_id = random.choice(self.product_pool)
            category = random.choice(self.CATEGORIES)
            price = round(random.uniform(9.99, 999.99), 2)
            quantity = random.randint(1, 5) if event_type != 'PRODUCT_VIEW' else 1
            
            base_event.update({
                'product_id': product_id,
                'product_name': f'{fake.word().title()} {category}',
                'category': category,
                'price': price,
                'quantity': quantity,
                'amount': round(price * quantity, 2),
                'currency': 'USD'
            })
            
            if event_type == 'PRODUCT_VIEW':
                session['viewed_products'].append(product_id)
            elif event_type == 'ADD_TO_CART':
                session['cart_items'].append(product_id)
                session['cart_value'] += price * quantity
            elif event_type == 'PURCHASE':
                discount = round(random.uniform(0, 50), 2) if random.random() < 0.3 else 0
                tax = round(base_event['amount'] * 0.08, 2)
                shipping = round(random.uniform(0, 15), 2)
                
                base_event.update({
                    'discount_amount': discount,
                    'tax_amount': tax,
                    'shipping_cost': shipping,
                    'total_amount': round(base_event['amount'] - discount + tax + shipping, 2),
                    'payment_method': random.choice(['credit_card', 'debit_card', 'paypal', 'apple_pay']),
                    'promo_code': f'PROMO{random.randint(10, 99)}' if discount > 0 else None
                })
                
                # Clear cart after purchase
                session['cart_items'] = []
                session['cart_value'] = 0.0
        
        elif event_type == 'SEARCH':
            base_event.update({
                'search_query': fake.word(),
                'search_results_count': random.randint(0, 150),
                'amount': 0,
                'currency': 'USD'
            })
        
        elif event_type == 'PAGE_VIEW':
            base_event.update({
                'page_type': random.choice(['home', 'category', 'product', 'cart', 'checkout']),
                'amount': 0,
                'currency': 'USD'
            })
        
        elif event_type == 'REMOVE_FROM_CART':
            if session['cart_items']:
                product_id = session['cart_items'].pop()
                base_event.update({
                    'product_id': product_id,
                    'amount': 0,
                    'currency': 'USD'
                })
        
        # Add fraud detection score
        base_event['is_fraud'] = random.random() < 0.02
        base_event['fraud_score'] = round(random.uniform(0, 1), 2)
        
        return base_event
    
    def send_event(self, key: str, event: Dict) -> None:
        """Send event to Kafka with delivery confirmation"""
        try:
            # Send and wait for confirmation
            future = self.producer.send(
                self.topic,
                key=key.encode('utf-8'),
                value=event
            )
            
            # Block until message is sent (with timeout)
            record_metadata = future.get(timeout=10)
            
            logger.info(
                f"✅ {event['event_type']:15} | {key:15} | "
                f"${event.get('amount', 0):8.2f} | "
                f"Partition: {record_metadata.partition}, Offset: {record_metadata.offset}"
            )
            
        except KafkaError as e:
            logger.error(f"❌ Kafka error sending event: {e}")
        except Exception as e:
            logger.error(f"❌ Failed to send event: {e}")
    
    def run(self, events_per_second: int = 20, duration: int = None):
        """
        Run the producer continuously
        
        Args:
            events_per_second: Target rate of event generation
            duration: Optional duration in seconds (None = run forever)
        """
        interval = 1.0 / events_per_second
        start_time = time.time()
        event_count = 0
        
        logger.info(f"🚀 Starting producer: {events_per_second} events/sec")
        
        try:
            while True:
                # Check duration limit
                if duration and (time.time() - start_time) >= duration:
                    break
                
                # Generate and send event
                key, event = self.generate_event()
                self.send_event(key, event)
                event_count += 1
                
                # Clean up old sessions (every 100 events)
                if event_count % 100 == 0:
                    self._cleanup_sessions()
                    logger.info(f"📊 Generated {event_count} events | Active sessions: {len(self.active_sessions)}")
                
                # Sleep to maintain rate
                time.sleep(interval)
        
        except KeyboardInterrupt:
            logger.info("⏹️  Producer stopped by user")
        finally:
            self.producer.flush()
            self.producer.close()
            logger.info(f"👋 Producer shutdown. Total events: {event_count}")
    
    def _cleanup_sessions(self):
        """Remove old inactive sessions"""
        cutoff_time = datetime.now() - timedelta(minutes=30)
        self.active_sessions = {
            cid: sess for cid, sess in self.active_sessions.items()
            if sess['last_activity'] > cutoff_time
        }


if __name__ == "__main__":
    producer = EcommerceEventProducer()
    producer.run(events_per_second=20)
