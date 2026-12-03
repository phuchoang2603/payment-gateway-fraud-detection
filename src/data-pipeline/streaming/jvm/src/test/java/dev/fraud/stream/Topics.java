package dev.fraud.stream;

final class Topics {
  static final String PAYMENTS = "payments.events.v1",
      JOURNAL = "fraud.feature-updates.v3",
      REJECTS = "fraud.feature-rejects.v3";

  private Topics() {}
}
