package com.spring_kafka.spring_kafka.model;

public final class KafkaGroups {

    public static final String TEXT_MESSAGES = "demo-text-consumers";
    public static final String ORDER_EVENTS = "demo-order-consumers";
    public static final String FAN_OUT_A = "demo-fanout-consumers-a";
    public static final String FAN_OUT_B = "demo-fanout-consumers-b";

    private KafkaGroups() {
    }
}
