package com.queuelab;

import org.testcontainers.utility.DockerImageName;

public final class TestImages {
    private TestImages(){};
    public static final DockerImageName REDIS = DockerImageName.parse("redis:7.4.2-alpine");
    public static final DockerImageName KAFKA = DockerImageName.parse("apache/kafka:3.8.0");
    public static final DockerImageName POSTGRES = DockerImageName.parse("postgres:16-alpine");
}
