# Project commands

.PHONY: venv install setup up down logs client stress clean topics

# Create virtual environment
venv:
	python3 -m venv .venv

# Install dependencies
install:
	.venv/bin/pip install -r client/requirements.txt
	.venv/bin/pip install -r worker/requirements.txt

# Full setup: venv + install + start services + create topics
setup: venv install up
	@echo "Waiting for Redpanda to be ready..."
	@sleep 5
	bash scripts/create_topics.sh
	@echo "Setup complete. Run 'make client' to send events."

# Start services
up:
	docker compose up -d --build

# Stop services
down:
	docker compose down

# Show logs
logs:
	docker compose logs -f

# Run client
client:
	.venv/bin/python client/client.py

# Run stress test
stress:
	.venv/bin/python stress_test/load_test.py

# Clean environment
clean:
	docker compose down -v
	rm -rf .venv

# Create Kafka topics manually
topics:
	bash scripts/create_topics.sh
