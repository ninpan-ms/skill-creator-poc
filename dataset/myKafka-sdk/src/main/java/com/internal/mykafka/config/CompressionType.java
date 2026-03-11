package com.internal.mykafka.config;

/**
 * Compression types supported by MyKafka.
 *
 * Note: MyKafka does NOT support GZIP (unlike Apache Kafka).
 * LZ4 is recommended for most use cases.
 */
public enum CompressionType {
    NONE,
    LZ4,
    SNAPPY,
    ZSTD
}
