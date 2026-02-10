#!/usr/bin/env python
"""
Wrapper script to run the enhanced event producer.
This script is located in scripts/ for easier access from terminal.
"""

import sys
from pathlib import Path

# Add project root to Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

# Import and run the actual producer
from src.producers.enhanced_event_producer import main

if __name__ == "__main__":
    print("🚀 Starting Enhanced Event Producer...")
    try:
        main()
    except KeyboardInterrupt:
        print("\n⏹️  Producer stopped by user")
        sys.exit(0)
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)
