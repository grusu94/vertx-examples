FROM openjdk:8-jre-alpine3.9
COPY target/KafkaProducerDemo-0.0.1-fat.jar /KafkaProducerDemo.jar
COPY static static

CMD ["java", "-jar", "/KafkaProducerDemo.jar"]