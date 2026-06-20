package dev.meettak.flowq.core;

public record TaskResult(String id, boolean success, Throwable error) {
}
