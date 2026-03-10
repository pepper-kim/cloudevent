package com.example.application;

import java.time.OffsetDateTime;

public record EventMetadata(String id, String type, String source, OffsetDateTime time) {}
