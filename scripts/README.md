# Scripts Folder

This folder contains wrapper scripts for easy command-line execution of the data pipeline components.

## Available Scripts

### Pipeline Components

| Script | Purpose | Command |
|--------|---------|---------|
| `run_producer.py` | Start event producer | `python scripts\run_producer.py` |
| `run_processor.py` | Start stream processor | `python scripts\run_processor.py` |
| `run_consumer.py` | Start Snowflake consumer | `python scripts\run_consumer.py` |

### Kafka Management

| Script | Purpose | Command |
|--------|---------|---------|
| `create_topics.py` | Create Kafka topics | `python scripts\create_topics.py` |
| `create_topics.py --recreate` | Recreate topics | `python scripts\create_topics.py --recreate` |

## Why This Folder Exists

These are **wrapper scripts** that:
1. ✅ Make commands shorter and easier to type
2. ✅ Handle Python path configuration automatically
3. ✅ Provide consistent error handling
4. ✅ Add user-friendly status messages

## Actual Implementation

The real code is in:
- **Producers:** `src/producers/`
- **Processors:** `src/processors/`
- **Consumers:** `src/consumers/`

The scripts in this folder just import and run those modules.

## Usage Example

Instead of:
```powershell
# Long version
$env:PYTHONPATH="."
python -m src.producers.enhanced_event_producer
```

Just use:
```powershell
# Short version
python scripts\run_producer.py
```

Much easier! 🚀
