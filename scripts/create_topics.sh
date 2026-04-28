#!/bin/bash

docker exec redpanda rpk topic create input-topic
docker exec redpanda rpk topic create output-topic
docker exec redpanda rpk topic create dead-letter-topic