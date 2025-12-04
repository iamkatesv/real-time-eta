./gradlew clean :simulator:bootJar :eta-updater:bootJar

docker build -t local/simulator:latest ./simulator     
docker build -t local/eta-updater:latest ./eta-updater

docker buildx build \
--platform linux/amd64 \
--load \
-t local/simulator:latest \
./simulator


docker buildx build \
--platform linux/amd64 \
--load \
-t local/eta-updater:latest \
./eta-updater

docker compose up





http://localhost:9000/