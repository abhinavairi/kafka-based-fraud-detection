Implement Partition create Topics with partitions
    Keybased
    Round Robin

Scaling at consumer side single froup id for consumers

Automated script to send 10000 trnx per min from producers

Streamlit dashboard should display partitions and real time alerts



# Run default (10,000 transactions over 60 seconds)
./scripts/production_load_test.sh

# Run in continuous mode (keeps producing at 10k/min)
./scripts/production_load_test.sh --continuous

# Custom TPS (e.g., 20,000 transactions/min)
./scripts/production_load_test.sh --tps 333 --duration 60

# Round-robin partitioning instead of key-based
./scripts/production_load_test.sh --partitioning round-robin