"""Enhanced Event Producer for Enterprise E-commerce Data Pipeline."""
import csv
import json
import random
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional

from faker import Faker
from kafka import KafkaProducer

from config import KafkaConfig, ProcessingConfig
from utils import setup_logger

# Setup logger
logger = setup_logger(__name__)

# Initialize Faker
fake = Faker()


class EnhancedEventProducer:
    """Produces rich e-commerce events with realistic data."""
    
    # Device types distribution
    DEVICE_TYPES = {
        'Mobile': 0.55,
        'Desktop': 0.35,
        'Tablet': 0.10
    }
    
    # Browser distribution
    BROWSERS = ['Chrome', 'Safari', 'Firefox', 'Edge', 'Opera']
    
    # Operating Systems
    OS_LIST = ['Windows', 'MacOS', 'iOS', 'Android', 'Linux']
    
    # UTM Sources
    UTM_SOURCES = ['google', 'facebook', 'instagram', 'email', 'direct', 'referral']
    UTM_MEDIUMS = ['cpc', 'organic', 'social', 'email', 'direct', 'referral']
    
    # Countries with currencies
    COUNTRIES = {
        'United States': ('US', 'USD'),
        'United Kingdom': ('GB', 'GBP'),
        'Canada': ('CA', 'CAD'),
        'Germany': ('DE', 'EUR'),
        'France': ('FR', 'EUR'),
        'Australia': ('AU', 'AUD'),
        'United Arab Emirates': ('AE', 'AED'),
        'Spain': ('ES', 'EUR'),
        'Italy': ('IT', 'EUR'),
        'Netherlands': ('NL', 'EUR')
    }
    
    def __init__(self, use_realistic_data: bool = True):
        """
        Initialize Kafka producer with configuration.
        
        Args:
            use_realistic_data: If True, load products/customers from CSV files
        """
        self.bootstrap_servers = KafkaConfig.BOOTSTRAP_SERVERS
        self.topic = KafkaConfig.RAW_TOPIC
        self.event_types = ProcessingConfig.VALID_EVENT_TYPES
        self.invalid_event_types = ProcessingConfig.INVALID_EVENT_TYPES
        
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            api_version=(0, 10, 1),
            request_timeout_ms=60000,
            max_block_ms=60000,
            acks='all',  # Ensure broker acknowledgment
            retries=3    # Retry on failure
        )
        
        # Load realistic data if available
        self.products = []
        self.customers = []
        if use_realistic_data:
            self._load_data()
        
        # Session tracking for realistic behavior
        self.active_sessions: Dict[str, Dict] = {}
        
        logger.info(f"Enhanced Producer initialized - Server: {self.bootstrap_servers}, Topic: {self.topic}")
        logger.info(f"Loaded {len(self.products)} products and {len(self.customers)} customers")
    
    def _load_data(self):
        """Load products and customers from CSV files."""
        data_dir = Path(__file__).parent.parent.parent / 'data'
        
        # Load products
        products_file = data_dir / 'products.csv'
        if products_file.exists():
            with open(products_file, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                self.products = list(reader)
            logger.info(f"✅ Loaded {len(self.products)} products")
        else:
            logger.warning(f"⚠️ Products file not found: {products_file}")
        
        # Load customers
        customers_file = data_dir / 'customers.csv'
        if customers_file.exists():
            with open(customers_file, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                self.customers = list(reader)
            logger.info(f"✅ Loaded {len(self.customers)} customers")
        else:
            logger.warning(f"⚠️ Customers file not found: {customers_file}")
    
    def _get_customer(self) -> Dict:
        """Get random customer (from loaded data or generate)."""
        if self.customers:
            return random.choice(self.customers)
        else:
            # Fallback: generate customer ID
            customer_id = f"CUST_{random.randint(ProcessingConfig.MIN_CUSTOMER_ID, ProcessingConfig.MAX_CUSTOMER_ID):06d}"
            country = random.choice(list(self.COUNTRIES.keys()))
            return {
                'CUSTOMER_ID': customer_id,
                'COUNTRY': country,
                'PREFERRED_CURRENCY': self.COUNTRIES[country][1]
            }
    
    def _get_product(self) -> Dict:
        """Get random product (from loaded data or generate)."""
        if self.products:
            return random.choice(self.products)
        else:
            # Fallback: generate product ID
            return {
                'PRODUCT_ID': f"PROD_{random.randint(ProcessingConfig.MIN_PRODUCT_ID, ProcessingConfig.MAX_PRODUCT_ID):06d}",
                'BASE_PRICE': round(random.uniform(10, 500), 2),
                'CATEGORY': random.choice(['Electronics', 'Fashion', 'Home & Kitchen'])
            }
    
    def _get_or_create_session(self, customer_id: str) -> Dict:
        """Get existing session or create new one for customer."""
        # 20% chance to start new session even if one exists
        if customer_id in self.active_sessions and random.random() > 0.2:
            session = self.active_sessions[customer_id]
            # Update last activity
            session['last_activity'] = datetime.now()
            return session
        
        # Create new session
        device_type = random.choices(
            population=list(self.DEVICE_TYPES.keys()),
            weights=list(self.DEVICE_TYPES.values()),
            k=1
        )[0]
        
        country = random.choice(list(self.COUNTRIES.keys()))
        
        session = {
            'session_id': str(fake.uuid4()),
            'device_type': device_type,
            'browser': random.choice(self.BROWSERS),
            'os': random.choice(self.OS_LIST),
            'country': country,
            'city': fake.city(),
            'ip_address': fake.ipv4(),
            'utm_source': random.choice(self.UTM_SOURCES),
            'utm_medium': random.choice(self.UTM_MEDIUMS),
            'utm_campaign': f'campaign_{random.randint(1, 20)}',
            'cart_items': [],
            'cart_value': 0.0,
            'last_activity': datetime.now()
        }
        
        self.active_sessions[customer_id] = session
        return session
    
    def _select_event_type(self, session: Dict) -> str:
        """Select event type based on realistic user journey."""
        # User journey probabilities
        if not session.get('viewed_product'):
            # New session - likely PAGE_VIEW or SEARCH
            return random.choices(
                ['PAGE_VIEW', 'SEARCH', 'PRODUCT_VIEW'],
                weights=[0.4, 0.3, 0.3],
                k=1
            )[0]
        
        if session.get('cart_items'):
            # Items in cart - likely CHECKOUT or PURCHASE
            return random.choices(
                ['CHECKOUT_START', 'PURCHASE', 'REMOVE_FROM_CART', 'PRODUCT_VIEW'],
                weights=[0.3, 0.3, 0.2, 0.2],
                k=1
            )[0]
        
        # General browsing
        return random.choice(self.event_types)
    
    def generate_event(self) -> tuple[str, dict]:
        """
        Generate a realistic e-commerce event.
        
        Returns:
            Tuple of (customer_id, event_dict)
        """
        # Get customer
        customer = self._get_customer()
        customer_id = customer['CUSTOMER_ID']
        
        # Get or create session
        session = self._get_or_create_session(customer_id)
        
        # Select event type
        event_type = self._select_event_type(session)
        
        # Get product (for product-related events)
        product = None
        product_id = None
        amount = 0.0
        quantity = 1
        
        if event_type in ['PRODUCT_VIEW', 'ADD_TO_CART', 'PURCHASE', 'ADD_TO_WISHLIST', 'REVIEW_SUBMITTED', 'SHARE_PRODUCT']:
            product = self._get_product()
            product_id = product['PRODUCT_ID']
            base_price = float(product.get('BASE_PRICE', 50))
            
            # Apply discount if present
            discount_pct = float(product.get('DISCOUNT_PERCENTAGE', 0))
            amount = base_price * (1 - discount_pct / 100)
            
            if event_type in ['PURCHASE', 'ADD_TO_CART']:
                quantity = random.randint(1, 5)
                amount *= quantity
            
            session['viewed_product'] = True
        
        # Currency
        currency = customer.get('PREFERRED_CURRENCY', 'USD')
        
        # Handle cart operations
        if event_type == 'ADD_TO_CART' and product_id:
            session['cart_items'].append({'product_id': product_id, 'amount': amount})
            session['cart_value'] = sum(item['amount'] for item in session['cart_items'])
        
        # Calculate totals for purchase/checkout
        discount_amount = 0.0
        tax_amount = 0.0
        shipping_cost = 0.0
        total_amount = amount
        
        if event_type in ['PURCHASE', 'CHECKOUT_START', 'PAYMENT_INITIATED']:
            discount_amount = amount * random.choice([0, 0, 0.05, 0.10, 0.15])
            tax_amount = (amount - discount_amount) * 0.08  # 8% tax
            if amount < 50:
                shipping_cost = 5.99
            total_amount = amount - discount_amount + tax_amount + shipping_cost
        
        # Fraud detection (1% fraudulent)
        is_fraud = random.random() < 0.01
        fraud_score = random.uniform(0.8, 1.0) if is_fraud else random.uniform(0, 0.3)
        
        # Validation (5% invalid)
        is_valid = random.random() > 0.05
        
        # Build event
        event = {
            # Core fields
            'event_id': str(fake.uuid4()),
            'event_timestamp': datetime.utcnow().isoformat(),
            'event_type': event_type if is_valid else random.choice(self.invalid_event_types),
            'session_id': session['session_id'],
            
            # Customer
            'customer_id': customer_id if is_valid else None,
            
            # Product
            'product_id': product_id,
            'quantity': quantity if product_id else 0,
            
            # Financial
            'amount': round(amount, 2),
            'currency': currency,
            'discount_amount': round(discount_amount, 2),
            'tax_amount': round(tax_amount, 2),
            'shipping_cost': round(shipping_cost, 2),
            'total_amount': round(total_amount, 2),
            'promo_id': f'PROMO_{random.randint(1, 50):03d}' if discount_amount > 0 else None,
            
            # User context
            'device_type': session['device_type'],
            'browser': session['browser'],
            'os': session['os'],
            'ip_address': session['ip_address'],
            'user_agent': fake.user_agent(),
            
            # Geographic
            'country': session['country'],
            'city': session['city'],
            'geo_id': f"GEO_{hash(session['country'] + session['city']) % 10000:04d}",
            
            # Page context
            'page_url': fake.url(),
            'referrer_url': fake.url(),
            'utm_source': session['utm_source'],
            'utm_medium': session['utm_medium'],
            'utm_campaign': session['utm_campaign'],
            
            # Search context
            'search_query': fake.word() if event_type == 'SEARCH' else None,
            'search_results_count': random.randint(0, 100) if event_type == 'SEARCH' else None,
            
            # Cart context
            'cart_items_count': len(session['cart_items']),
            'cart_value': round(session['cart_value'], 2),
            
            # Validation & Fraud
            'is_valid': is_valid,
            'is_fraud': is_fraud,
            'fraud_score': round(fraud_score, 2)
        }
        
        return customer_id, event
    
    def send_event(self, key: str, event: dict) -> None:
        """Send event to Kafka topic."""
        try:
            # إرسال الـ message وانتظار التأكيد
            future = self.producer.send(topic=self.topic, key=key, value=event)
            
            # ✅ CRITICAL: انتظر التأكيد من Kafka!
            record_metadata = future.get(timeout=10)
            
            logger.info(
                f"✅ Delivered | {event['event_type']} | Customer: {key} | "
                f"Product: {event.get('product_id', 'N/A')} | Amount: ${event['amount']:.2f} | "
                f"Partition: {record_metadata.partition}, Offset: {record_metadata.offset}"
            )
        except Exception as e:
            logger.error(f"❌ DELIVERY FAILED: {e}")
    
    def run(self, interval: float = 0.5, events_per_batch: int = 10) -> None:
        """
        Run producer in continuous loop.
        
        Args:
            interval: Time interval between batches in seconds
            events_per_batch: Number of events to generate per batch
        """
        logger.info(f"Starting enhanced event producer ({events_per_batch} events per batch)...")
        event_count = 0
        
        try:
            while True:
                # Generate batch of events
                for _ in range(events_per_batch):
                    key, event = self.generate_event()
                    self.send_event(key, event)
                    event_count += 1
                
                # Clean up old sessions (older than 30 minutes)
                cutoff_time = datetime.now() - timedelta(minutes=30)
                self.active_sessions = {
                    cust_id: sess for cust_id, sess in self.active_sessions.items()
                    if sess['last_activity'] > cutoff_time
                }
                
                if event_count % 100 == 0:
                    logger.info(f"📊 Generated {event_count} events | Active sessions: {len(self.active_sessions)}")
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info(f"Producer stopped by user. Total events: {event_count}")
        finally:
            self.producer.close()
            logger.info("Producer closed")


def main():
    """Main entry point."""
    producer = EnhancedEventProducer(use_realistic_data=True)
    producer.run(interval=0.5, events_per_batch=10)  # 20 events/second


if __name__ == "__main__":
    main()
