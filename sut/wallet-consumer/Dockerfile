# The jar is built on the host (./mvnw package) so the image build needs no network access.
FROM eclipse-temurin:21-jre-alpine
COPY target/wallet-consumer-0.0.1-SNAPSHOT.jar /app/app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
