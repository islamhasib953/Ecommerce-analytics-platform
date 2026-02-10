"""
Data validation utilities
Validates events and ensures data quality
"""
import json
from datetime import datetime
from typing import Dict, Tuple

from config import ProcessingConfig


class EventValidator:
    """Validates e-commerce events"""
    
    @staticmethod
    def validate_event(event: Dict) -> Tuple[bool, str]:
        """
        Validate an event structure and values
        
        Args:
            event: Event dictionary to validate
            
        Returns:
            Tuple of (is_valid, error_message)
        """
        try:
            # Check required fields - use flexible field names
            required_fields = {
                'event_id': 'event_id',
                'event_type': 'event_type',
                'timestamp': ['event_timestamp', 'timestamp'],
                'customer_id': 'customer_id',
                'session_id': 'session_id'
            }
            
            # Validate required fields
            for field_name, field_keys in required_fields.items():
                keys_to_check = [field_keys] if isinstance(field_keys, str) else field_keys
                if not any(key in event for key in keys_to_check):
                    return False, f"Missing required field: {field_name}"
            
            # Validate event type
            if event['event_type'] not in ProcessingConfig.VALID_EVENT_TYPES:
                return False, f"Invalid event type: {event['event_type']}"
            
            # Validate amount (if present)
            if 'amount' in event:
                amount = float(event['amount'])
                if amount < ProcessingConfig.MIN_AMOUNT or amount > ProcessingConfig.MAX_AMOUNT:
                    return False, f"Amount out of range: {amount}"
            
            # Validate timestamp
            timestamp_field = 'event_timestamp' if 'event_timestamp' in event else 'timestamp'
            try:
                datetime.fromisoformat(event[timestamp_field])
            except (ValueError, TypeError):
                return False, f"Invalid timestamp format: {event[timestamp_field]}"
            
            # Validate country if present
            if 'country' in event:
                if event['country'] not in ProcessingConfig.VALID_COUNTRIES:
                    return False, f"Invalid country: {event['country']}"
            
            return True, "Valid"
            
        except Exception as e:
            return False, f"Validation error: {str(e)}"
    
    @staticmethod
    def sanitize_event(event: Dict) -> Dict:
        """
        Clean and sanitize event data
        
        Args:
            event: Event to sanitize
            
        Returns:
            Sanitized event dictionary
        """
        sanitized = event.copy()
        
        # Remove null or empty string values
        sanitized = {k: v for k, v in sanitized.items() if v not in [None, '', 'null']}
        
        # Ensure numeric fields are properly typed
        if 'amount' in sanitized:
            sanitized['amount'] = float(sanitized['amount'])
        
        if 'quantity' in sanitized:
            sanitized['quantity'] = int(sanitized['quantity'])
        
        # Trim string fields
        for key, value in sanitized.items():
            if isinstance(value, str):
                sanitized[key] = value.strip()
        
        return sanitized
    
    @staticmethod
    def enrich_event(event: Dict) -> Dict:
        """
        Enrich event with additional computed fields
        
        Args:
            event: Event to enrich
            
        Returns:
            Enriched event dictionary
        """
        enriched = event.copy()
        
        # Add processing timestamp
        enriched['processed_at'] = datetime.now().isoformat()
        
        # Calculate derived fields
        if 'amount' in enriched and 'discount_amount' in enriched:
            enriched['final_amount'] = float(enriched['amount']) - float(enriched.get('discount_amount', 0))
        
        # Add revenue category
        amount = float(enriched.get('amount', 0))
        if amount < 50:
            enriched['revenue_category'] = 'LOW'
        elif amount < 200:
            enriched['revenue_category'] = 'MEDIUM'
        else:
            enriched['revenue_category'] = 'HIGH'
        
        return enriched
