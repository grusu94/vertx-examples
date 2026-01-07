FROM openjdk:8-jre-alpine3.9
COPY target/KafkaConsumerDemo-0.0.1-fat.jar /KafkaConsumerDemo.jar
COPY static static

CMD ["java", "-jar", "/KafkaConsumerDemo.jar"]