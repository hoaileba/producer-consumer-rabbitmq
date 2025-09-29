#!/bin/bash

echo "start consumer with worker id: $1"
echo "set sleep time: $2"

docker rm -f rabbitmq-consumer_$1

docker run --name rabbitmq-consumer_$1 \
    --volume ./consumer.py:/app/consumer.py \
    --network docker_rabbitmq_rabbitmq_network \
    --env PYTHONUNBUFFERED=1 \
    rabbitmq_prd_con:latest \
    python consumer.py --queue demo_queue --worker-id $1 --sleep-time $2 

