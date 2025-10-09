## docker command

docker build --no-cache -t mic/mqtt_kafka:1.0.0 .\
docker build --no-cache -t mic/ext_to_kafka:1.0.0 .\
docker compose up -d
# Run specific compose file
docker compose -f docker-compose.yml up -d \
docker compose -f docker-compose_ext.yml up -d \

docker compose -f docker-compose_ext.yml down \

