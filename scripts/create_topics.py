#!/usr/bin/env python
"""
Script to create Kafka topics for the e-commerce data pipeline.
Supports --recreate flag to delete and recreate existing topics.
"""

import argparse
import sys
from pathlib import Path

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

# Add project root to Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from config.settings import KAFKA_CONFIG


def create_topics(recreate=False):
    """Create Kafka topics for the pipeline."""
    
    # Topic configurations
    topics = [
        NewTopic(
            name="raw_events",
            num_partitions=3,
            replication_factor=1,
            topic_configs={
                'retention.ms': '604800000',  # 7 days
                'segment.ms': '86400000',      # 1 day
            }
        ),
        NewTopic(
            name="validated_events",
            num_partitions=3,
            replication_factor=1,
            topic_configs={
                'retention.ms': '604800000',
                'segment.ms': '86400000',
            }
        ),
    ]
    
    admin_client = KafkaAdminClient(
        bootstrap_servers=KAFKA_CONFIG['bootstrap_servers'],
        client_id='topic_creator'
    )
    
    try:
        # Delete topics if recreate flag is set
        if recreate:
            topic_names = [topic.name for topic in topics]
            print(f"🗑️  Deleting existing topics: {topic_names}")
            try:
                admin_client.delete_topics(topics=topic_names)
                print("✅ Topics deleted successfully")
                import time
                time.sleep(3)  # Wait for deletion to complete
            except UnknownTopicOrPartitionError:
                print("⚠️  Some topics didn't exist")
        
        # Create topics
        print(f"📝 Creating topics...")
        admin_client.create_topics(new_topics=topics, validate_only=False)
        print("✅ Topics created successfully!")
        
        # List all topics
        print("\n📋 Current topics:")
        all_topics = admin_client.list_topics()
        for topic in sorted(all_topics):
            if not topic.startswith('_'):  # Skip internal topics
                print(f"   - {topic}")
                
    except TopicAlreadyExistsError as e:
        print(f"⚠️  Topics already exist: {e}")
        print("💡 Use --recreate flag to delete and recreate topics")
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)
    finally:
        admin_client.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Create Kafka topics for e-commerce pipeline')
    parser.add_argument('--recreate', action='store_true', help='Delete and recreate existing topics')
    args = parser.parse_args()
    
    print("🚀 Kafka Topic Manager")
    print("=" * 50)
    create_topics(recreate=args.recreate)
    print("=" * 50)
    print("✨ Done!")
