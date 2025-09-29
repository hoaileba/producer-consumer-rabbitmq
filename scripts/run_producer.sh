#!/bin/bash

echo "start producer with producer id: $1"
echo "set messages: $2"

docker run --name rabbitmq-producer_$1 \
    --volume ./producer.py:/app/producer.py \
    --network docker_rabbitmq_rabbitmq_network \
    --env PYTHONUNBUFFERED=1 \
    rabbitmq_prd_con:latest \
    python producer.py --queue demo_queue --producer-id $1 --message $2 

docker rm -f rabbitmq-producer_$1