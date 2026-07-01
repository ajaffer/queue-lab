package com.queuelab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the queue-lab benchmark harness.
 *
 * <p>Boots the ingestion/fan-out/delivery pipeline and exposes Actuator health and a Prometheus
 * scrape endpoint at {@code /actuator/prometheus}.
 */
@SpringBootApplication
public class QueueLabApplication {

  public static void main(String[] args) {
    SpringApplication.run(QueueLabApplication.class, args);
  }
}