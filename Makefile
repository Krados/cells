.PHONY: docker-images
# docker-images
docker-images:
	docker build -t cellws -f cmd/server/Dockerfile .
	docker build -t cellclient -f cmd/client/Dockerfile .
	docker build -t cellhub -f cmd/hub/Dockerfile .
	docker pull redis:alpine
	docker pull apache/kafka:latest

.PHONY: run-all-container
# run-all-container
run-all-container:
	docker run -itd --name broker --network big_net_1m \
		-p 9094:9094 \
		-e KAFKA_NODE_ID=1 \
		-e KAFKA_PROCESS_ROLES=broker,controller \
		-e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094 \
		-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://broker:9092,EXTERNAL://localhost:9094 \
		-e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
		-e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
		-e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT \
		-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@broker:9093 \
		-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
		-e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
		-e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
		-e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
		apache/kafka:latest
	docker run -itd --name redis --network big_net_1m -p 6379:6379 redis:alpine
	sleep 3
	for i in $$(seq 1 3); do \
    	docker run -itd \
            --network big_net_1m \
			-e SERVER_NAME="cellws$$i" \
			-e KAFKA_BROKER_URL="broker:9092" \
			-e KAFKA_TOPIC="queue-event" \
            --name cellws$$i \
            cellws; \
    done
	docker run -itd --name cellhub --network big_net_1m -p 8080:8080 \
		-e KAFKA_BROKER_URL="broker:9092" \
		-e KAFKA_CONSUMER_GROUP="cellhub-group" \
		-e KAFKA_TOPIC="queue-event" \
		-e REDIS_CELLS_HASH_KEY="cells:count" \
		-e REDIS_EVENT_ID_KEY="cell:eventId" \
		-e REDIS_ADDR="redis:6379" \
		cellhub
	docker run --sysctl net.ipv4.ip_local_port_range="1024 65535" \
	--name nginx \
	-v "/$$PWD/cmd/lb/nginx.conf":/etc/nginx/nginx.conf \
	-v "/$$PWD/cmd/lb/default.conf":/etc/nginx/conf.d/default.conf \
	--network big_net_1m \
	-d -p 8090:80 nginx:alpine

.PHONY: run-simulated-client
# run-simulated-client
run-simulated-client:
	for i in $$(seq 1 3); do \
    	docker run -itd \
            --sysctl net.ipv4.ip_local_port_range="1024 65535" \
            --network big_net_1m \
            -e SERVER_HOST="nginx:80" \
            -e CONN=2000 \
            --name cellclient$$i \
            cellclient; \
        sleep 3; \
    done

.PHONY: remove-all-container
# remove-all-container
remove-all-container:
	docker stop nginx && docker rm nginx
	for i in $$(seq 1 3); do \
    	docker stop cellws$$i && docker rm cellws$$i;\
    done
	docker stop cellhub && docker rm cellhub
	docker stop redis && docker rm redis
	docker stop broker && docker rm broker

.PHONY: remove-simulated-client
# remove-simulated-client
remove-simulated-client:
	for i in $$(seq 1 3); do \
    	docker stop cellclient$$i && docker rm cellclient$$i;\
    done
